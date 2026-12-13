#include "pp/solution.hpp"

#include <algorithm>
#include <chrono>
#include <stdexcept>

namespace pp {
namespace {

void record_peak(std::atomic<std::size_t>& peak, std::size_t current) noexcept {
    std::size_t seen = peak.load(std::memory_order_relaxed);
    while (current > seen &&
           !peak.compare_exchange_weak(seen, current, std::memory_order_acq_rel,
                                       std::memory_order_relaxed)) {
    }
}

Task<std::uint64_t> work_task(std::uint64_t index,
                              std::atomic<std::size_t>* active,
                              std::atomic<std::size_t>* peak) {
    if (active && peak) {
        record_peak(*peak, active->fetch_add(1, std::memory_order_acq_rel) + 1);
    }
    const std::uint64_t res = mix64_task(index);
    if (active) {
        active->fetch_sub(1, std::memory_order_release);
    }
    co_return res;
}

std::pair<std::uint64_t, std::size_t> execute_batch(std::uint64_t tasks,
                                                    std::size_t threads,
                                                    bool track_peak) {
    if (threads == 0 || threads > kMaxThreads) {
        throw std::invalid_argument("число потоков должно быть в [1, 256]");
    }
    if (tasks == 0) {
        return {0, 0};
    }

    CoroutineExecutor executor(threads);
    alignas(64) std::atomic<std::size_t> active{0};
    alignas(64) std::atomic<std::size_t> peak{0};

    std::vector<Task<std::uint64_t>> coros;
    coros.reserve(static_cast<std::size_t>(tasks));
    // Создаём все ленивые корутины и ставим в пул пачкой до первого get(), чтобы не сериализовать.
    for (std::uint64_t i = 1; i <= tasks; ++i) {
        coros.push_back(work_task(i, track_peak ? &active : nullptr,
                                  track_peak ? &peak : nullptr));
    }
    auto futures = spawn_batch(executor, coros);

    std::uint64_t sum = 0;
    for (const auto& f : futures) {
        sum += f.get();
    }
    return {sum, peak.load(std::memory_order_acquire)};
}

}  // namespace

CoroutineExecutor::CoroutineExecutor(std::size_t threads) {
    if (threads == 0) {
        throw std::invalid_argument("исполнителю нужен хотя бы один поток");
    }
    workers_.reserve(threads);
    for (std::size_t i = 0; i < threads; ++i) {
        workers_.emplace_back([this] { worker_loop(); });
    }
}

CoroutineExecutor::~CoroutineExecutor() {
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
    }
    cv_.notify_all();
}

void CoroutineExecutor::schedule(std::coroutine_handle<> handle) {
    if (!handle) {
        return;
    }
    bool wake = false;
    {
        std::lock_guard lock(mutex_);
        if (stopping_) {
            return;
        }
        queue_.push_back(handle);
        wake = idle_workers_ > 0;
    }
    if (wake) {
        cv_.notify_one();
    }
}

void CoroutineExecutor::schedule_batch(std::span<const std::coroutine_handle<>> handles) {
    if (handles.empty()) {
        return;
    }
    bool wake = false;
    {
        std::lock_guard lock(mutex_);
        if (stopping_) {
            return;
        }
        for (auto h : handles) {
            if (h) {
                queue_.push_back(h);
            }
        }
        wake = idle_workers_ > 0;
    }
    if (wake) {
        cv_.notify_all();
    }
}

void CoroutineExecutor::worker_loop() {
    for (;;) {
        std::coroutine_handle<> h;
        {
            std::unique_lock lock(mutex_);
            while (!stopping_ && queue_.empty()) {
                ++idle_workers_;
                cv_.wait(lock);
                --idle_workers_;
            }
            if (stopping_ && queue_.empty()) {
                return;
            }
            h = queue_.front();
            queue_.pop_front();
        }
        if (h && !h.done()) {
            h.resume();
        }
    }
}

std::uint64_t mix64_task(std::uint64_t index) {
    std::uint64_t state = index;
    for (int r = 0; r < 64; ++r) {
        state += 0x9E3779B97F4A7C15ULL;
        std::uint64_t z = state;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
        state = z ^ (z >> 31);
    }
    return state;
}

std::uint64_t expected_parallel_sum(std::uint64_t tasks) {
    std::uint64_t sum = 0;
    for (std::uint64_t i = 1; i <= tasks; ++i) {
        sum += mix64_task(i);
    }
    return sum;
}

Task<std::uint64_t> build_chain(std::size_t depth) {
    if (depth == 0) {
        co_return 0;
    }
    co_return (co_await build_chain(depth - 1)) + 1;
}

Task<std::uint64_t> build_error_chain(std::size_t depth, std::string message) {
    if (depth == 0) {
        throw std::runtime_error(message);
    }
    co_return (co_await build_error_chain(depth - 1, std::move(message))) + 1;
}

FutureCheck check_future_promise(std::size_t waiters) {
    if (waiters > 4096) {
        throw std::invalid_argument("число ожидающих не должно превышать 4096");
    }
    constexpr std::uint64_t kExpected = 0x123456789ABCDEF0ULL;

    Promise<std::uint64_t> promise;
    auto future = promise.get_future();

    std::mutex ready_mu;
    std::condition_variable ready_cv;
    std::size_t entered = 0;

    std::vector<std::uint64_t> got(waiters, 0);
    std::vector<std::jthread> threads;
    threads.reserve(waiters);
    for (std::size_t i = 0; i < waiters; ++i) {
        threads.emplace_back([&, i, f = future] {
            {
                std::lock_guard lock(ready_mu);
                if (++entered == waiters) {
                    ready_cv.notify_one();
                }
            }
            got[i] = f.get();
        });
    }

    if (waiters > 0) {
        std::unique_lock lock(ready_mu);
        ready_cv.wait(lock, [&] { return entered == waiters; });
    }

    promise.set_value(kExpected);
    bool second_refused = false;
    try {
        promise.set_value(kExpected + 1);
    } catch (const PromiseAlreadySatisfiedError&) {
        second_refused = true;
    }

    threads.clear();

    std::size_t ok_count = 0;
    for (auto v : got) {
        ok_count += (v == kExpected);
    }
    const bool all_ok = (ok_count == waiters) && (future.get() == kExpected);

    Promise<std::uint64_t> ep;
    auto ef = ep.get_future();
    std::jthread err_thread([p = std::move(ep)]() mutable {
        p.set_exception(std::make_exception_ptr(std::runtime_error("promise error")));
    });

    bool error_ok = false;
    try {
        (void)ef.get();
    } catch (const std::runtime_error& e) {
        error_ok = std::string_view(e.what()) == "promise error";
    }

    return {waiters, waiters, all_ok, second_refused, error_ok};
}

ChainResult measure_chain(std::size_t depth) {
    const auto t0 = std::chrono::steady_clock::now();
    auto task = build_chain(depth);
    const std::uint64_t res = task.sync_wait();
    const double sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    return {res, static_cast<std::uint64_t>(depth), depth, sec};
}

ParallelResult run_parallel_tasks(std::uint64_t tasks, std::size_t threads) {
    const auto t0 = std::chrono::steady_clock::now();
    const auto [sum, peak] = execute_batch(tasks, threads, true);
    const double sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    return {sum, expected_parallel_sum(tasks), tasks, peak, threads, sec};
}

ErrorCheck check_error_chain(std::size_t depth) {
    constexpr const char* kMsg = "error at chain bottom";
    try {
        auto task = build_error_chain(depth, kMsg);
        (void)task.sync_wait();
        return {false, depth, ""};
    } catch (const std::exception& e) {
        return {std::string_view(e.what()) == kMsg, depth, e.what()};
    }
}

BenchResult bench_executor(std::uint64_t tasks, std::size_t threads) {
    const std::uint64_t expected = expected_parallel_sum(tasks);
    bool correct = (execute_batch(tasks, threads, false).first == expected);

    double samples[5];
    for (double& s : samples) {
        const auto t0 = std::chrono::steady_clock::now();
        const auto [sum, _] = execute_batch(tasks, threads, false);
        s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
        if (sum != expected) {
            correct = false;
        }
    }
    std::sort(std::begin(samples), std::end(samples));
    const double median = std::max(samples[2], 1e-9);
    return {tasks, median, static_cast<double>(tasks) / median, correct};
}

}  // namespace pp
