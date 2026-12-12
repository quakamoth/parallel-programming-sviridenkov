#include "pp/solution.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <sstream>

namespace pp {
namespace {

constexpr std::uint64_t kGolden = 0x9E3779B97F4A7C15ULL;
constexpr std::uint64_t kMix1 = 0xBF58476D1CE4E5B9ULL;
constexpr std::uint64_t kMix2 = 0x94D049BB133111EBULL;

std::string json_escape(std::string_view input) {
    std::string out;
    out.reserve(input.size());
    for (unsigned char ch : input) {
        switch (ch) {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\b':
                out += "\\b";
                break;
            case '\f':
                out += "\\f";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if (ch < 0x20) {
                    char buf[7];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", ch);
                    out += buf;
                } else {
                    out += static_cast<char>(ch);
                }
                break;
        }
    }
    return out;
}

std::string format_fixed(double value) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%.6f", value);
    return std::string(buf);
}

struct ConcurrencyTracker {
    alignas(64) std::atomic<std::size_t> active{0};
    alignas(64) std::atomic<std::size_t> peak{0};

    void enter() noexcept {
        const std::size_t current = active.fetch_add(1, std::memory_order_acq_rel) + 1;
        std::size_t observed = peak.load(std::memory_order_relaxed);
        while (current > observed &&
               !peak.compare_exchange_weak(observed, current,
                                           std::memory_order_acq_rel,
                                           std::memory_order_relaxed)) {
        }
    }

    void leave() noexcept {
        active.fetch_sub(1, std::memory_order_release);
    }
};

Task<std::uint64_t> parallel_work_task(std::uint64_t index, ConcurrencyTracker& tracker) {
    tracker.enter();
    const std::uint64_t result = splitmix64_task(index);
    tracker.leave();
    co_return result;
}

std::pair<std::uint64_t, std::size_t> execute_parallel_batch(std::uint64_t tasks,
                                                             std::size_t threads) {
    if (threads == 0 || threads > kMaxThreads) {
        throw std::invalid_argument("threads должно быть от 1 до 256");
    }
    if (tasks == 0) {
        return {0, 0};
    }

    CoroutineExecutor executor(threads);
    ConcurrencyTracker tracker;
    std::vector<Task<std::uint64_t>> coros;
    coros.reserve(static_cast<std::size_t>(tasks));

    // Сначала создаём все ленивые корутины и одной пачкой ставим их в очередь пула,
    // и только затем ждём завершения каждой.
    for (std::uint64_t i = 1; i <= tasks; ++i) {
        coros.push_back(parallel_work_task(i, tracker));
    }
    auto futures = spawn_batch(executor, coros);

    std::uint64_t sum = 0;
    for (const auto& future : futures) {
        sum += future.get();
    }
    return {sum, tracker.peak.load(std::memory_order_acquire)};
}

}  // namespace

CoroutineExecutor::CoroutineExecutor(std::size_t threads) {
    if (threads == 0) {
        throw std::invalid_argument("число потоков исполнителя должно быть > 0");
    }
    workers_.reserve(threads);
    for (std::size_t i = 0; i < threads; ++i) {
        workers_.emplace_back([this]() { worker_loop(); });
    }
    std::unique_lock<std::mutex> lock(mutex_);
    ready_cv_.wait(lock, [this, threads]() { return started_workers_ == threads; });
}

CoroutineExecutor::~CoroutineExecutor() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    cv_.notify_all();
    for (auto& worker : workers_) {
        if (worker.joinable()) {
            worker.join();
        }
    }
}

void CoroutineExecutor::schedule(std::coroutine_handle<> handle) {
    if (!handle) {
        return;
    }
    bool should_notify = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) {
            return;
        }
        queue_.push_back(handle);
        should_notify = idle_workers_ > 0;
    }
    if (should_notify) {
        cv_.notify_one();
    }
}

void CoroutineExecutor::schedule_batch(std::span<const std::coroutine_handle<>> handles) {
    if (handles.empty()) {
        return;
    }
    bool should_notify = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) {
            return;
        }
        for (const auto handle : handles) {
            if (handle) {
                queue_.push_back(handle);
            }
        }
        should_notify = idle_workers_ > 0;
    }
    if (should_notify) {
        cv_.notify_all();
    }
}

void CoroutineExecutor::worker_loop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ++started_workers_;
        ready_cv_.notify_all();
    }
    for (;;) {
        std::coroutine_handle<> task_handle;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            while (!stopping_ && queue_.empty()) {
                ++idle_workers_;
                cv_.wait(lock);
                --idle_workers_;
            }
            if (stopping_ && queue_.empty()) {
                return;
            }
            task_handle = queue_.front();
            queue_.pop_front();
        }
        if (task_handle && !task_handle.done()) {
            task_handle.resume();
        }
    }
}

std::uint64_t splitmix64_task(std::uint64_t index) {
    std::uint64_t state = index;
    for (int round = 0; round < 64; ++round) {
        state += kGolden;
        std::uint64_t z = state;
        z = (z ^ (z >> 30)) * kMix1;
        z = (z ^ (z >> 27)) * kMix2;
        state = z ^ (z >> 31);
    }
    return state;
}

std::uint64_t expected_parallel_sum(std::uint64_t tasks) {
    std::uint64_t sum = 0;
    for (std::uint64_t i = 1; i <= tasks; ++i) {
        sum += splitmix64_task(i);
    }
    return sum;
}

Task<std::uint64_t> build_chain(std::size_t depth) {
    if (depth == 0) {
        co_return 0;
    }
    const std::uint64_t inner = co_await build_chain(depth - 1);
    co_return inner + 1;
}

Task<std::uint64_t> build_error_chain(std::size_t depth, std::string message) {
    if (depth == 0) {
        throw std::runtime_error(message);
    }
    const std::uint64_t inner = co_await build_error_chain(depth - 1, std::move(message));
    co_return inner + 1;
}

std::string FutureReport::json() const {
    std::ostringstream oss;
    oss << "{\"waiters\":" << waiters
        << ",\"expected_waiters\":" << expected_waiters
        << ",\"all_got_value\":" << (all_got_value ? "true" : "false")
        << ",\"second_set_refused\":" << (second_set_refused ? "true" : "false")
        << ",\"error_propagated\":" << (error_propagated ? "true" : "false")
        << "}";
    return oss.str();
}

std::string ChainReport::json() const {
    std::ostringstream oss;
    oss << "{\"result\":" << result
        << ",\"expected\":" << expected
        << ",\"depth\":" << depth
        << ",\"seconds\":" << format_fixed(seconds)
        << "}";
    return oss.str();
}

std::string ParallelReport::json() const {
    std::ostringstream oss;
    oss << "{\"sum\":" << sum
        << ",\"expected\":" << expected
        << ",\"tasks\":" << tasks
        << ",\"peak_concurrency\":" << peak_concurrency
        << ",\"threads\":" << threads
        << ",\"seconds\":" << format_fixed(seconds)
        << "}";
    return oss.str();
}

std::string ErrorReport::json() const {
    std::ostringstream oss;
    oss << "{\"propagated\":" << (propagated ? "true" : "false")
        << ",\"depth\":" << depth
        << ",\"message\":\"" << json_escape(message) << "\""
        << "}";
    return oss.str();
}

std::string BenchReport::json() const {
    std::ostringstream oss;
    oss << "{\"tasks\":" << tasks
        << ",\"seconds\":" << format_fixed(seconds)
        << ",\"tasks_per_sec\":" << format_fixed(tasks_per_sec)
        << ",\"correct\":" << (correct ? "true" : "false")
        << "}";
    return oss.str();
}

FutureReport run_future_scenario(std::size_t waiters) {
    if (waiters > 4096) {
        throw std::invalid_argument("waiters не должен превышать 4096");
    }
    constexpr std::uint64_t kExpectedValue = 0x123456789ABCDEF0ULL;

    Promise<std::uint64_t> promise;
    SharedFuture<std::uint64_t> future = promise.get_future();

    std::mutex ready_mutex;
    std::condition_variable ready_cv;
    std::size_t entered{0};

    std::vector<std::uint64_t> results(waiters, 0);
    std::vector<std::thread> threads;
    threads.reserve(waiters);
    for (std::size_t i = 0; i < waiters; ++i) {
        threads.emplace_back([&, i, f = future]() {
            {
                std::lock_guard<std::mutex> lock(ready_mutex);
                ++entered;
                if (entered == waiters) {
                    ready_cv.notify_one();
                }
            }
            results[i] = f.get();
        });
    }

    if (waiters > 0) {
        std::unique_lock<std::mutex> lock(ready_mutex);
        ready_cv.wait(lock, [&]() { return entered == waiters; });
    }

    promise.set_value(kExpectedValue);

    bool second_refused = false;
    try {
        promise.set_value(kExpectedValue + 1);
    } catch (const PromiseAlreadySatisfiedError&) {
        second_refused = true;
    }

    for (auto& t : threads) {
        t.join();
    }

    bool all_ok = true;
    std::size_t got_count = 0;
    for (std::size_t i = 0; i < waiters; ++i) {
        if (results[i] == kExpectedValue) {
            ++got_count;
        } else {
            all_ok = false;
        }
    }
    // Проверяем также опоздавшего ожидающего, пришедшего уже после set_value.
    if (future.get() != kExpectedValue) {
        all_ok = false;
    }

    Promise<std::uint64_t> err_promise;
    SharedFuture<std::uint64_t> err_future = err_promise.get_future();
    std::thread err_setter([p = std::move(err_promise)]() mutable {
        p.set_exception(std::make_exception_ptr(std::runtime_error("promise error")));
    });

    bool error_propagated = false;
    try {
        (void)err_future.get();
    } catch (const std::runtime_error& exc) {
        error_propagated = std::string_view(exc.what()) == "promise error";
    }
    err_setter.join();

    return FutureReport{
        .waiters = got_count,
        .expected_waiters = waiters,
        .all_got_value = all_ok,
        .second_set_refused = second_refused,
        .error_propagated = error_propagated,
    };
}

ChainReport run_chain_scenario(std::size_t depth) {
    const auto t0 = std::chrono::steady_clock::now();
    Task<std::uint64_t> task = build_chain(depth);
    const std::uint64_t result = task.sync_wait();
    const auto t1 = std::chrono::steady_clock::now();
    const double seconds = std::chrono::duration<double>(t1 - t0).count();
    return ChainReport{
        .result = result,
        .expected = static_cast<std::uint64_t>(depth),
        .depth = depth,
        .seconds = seconds,
    };
}

ParallelReport run_parallel_scenario(std::uint64_t tasks, std::size_t threads) {
    const auto t0 = std::chrono::steady_clock::now();
    const auto [sum, peak] = execute_parallel_batch(tasks, threads);
    const auto t1 = std::chrono::steady_clock::now();
    const double seconds = std::chrono::duration<double>(t1 - t0).count();
    const std::uint64_t expected = expected_parallel_sum(tasks);
    return ParallelReport{
        .sum = sum,
        .expected = expected,
        .tasks = tasks,
        .peak_concurrency = peak,
        .threads = threads,
        .seconds = seconds,
    };
}

ErrorReport run_error_scenario(std::size_t depth) {
    constexpr const char* kErrorMessage = "error at chain bottom";
    bool propagated = false;
    std::string message;
    try {
        Task<std::uint64_t> task = build_error_chain(depth, kErrorMessage);
        (void)task.sync_wait();
    } catch (const std::exception& exc) {
        propagated = true;
        message = exc.what();
    }
    return ErrorReport{
        .propagated = propagated && (message == kErrorMessage),
        .depth = depth,
        .message = std::move(message),
    };
}

BenchReport run_bench_scenario(std::uint64_t tasks, std::size_t threads) {
    if (threads == 0 || threads > kMaxThreads) {
        throw std::invalid_argument("threads должно быть от 1 до 256");
    }
    const std::uint64_t expected = expected_parallel_sum(tasks);

    // Прогрев
    const auto [warm_sum, _] = execute_parallel_batch(tasks, threads);
    bool correct = (warm_sum == expected);

    constexpr int kRuns = 5;
    std::vector<double> samples;
    samples.reserve(kRuns);
    for (int r = 0; r < kRuns; ++r) {
        const auto t0 = std::chrono::steady_clock::now();
        const auto [sum, __] = execute_parallel_batch(tasks, threads);
        const auto t1 = std::chrono::steady_clock::now();
        if (sum != expected) {
            correct = false;
        }
        samples.push_back(std::chrono::duration<double>(t1 - t0).count());
    }
    std::sort(samples.begin(), samples.end());
    const double median = std::max(samples[kRuns / 2], 1e-9);
    const double tps = static_cast<double>(tasks) / median;
    return BenchReport{
        .tasks = tasks,
        .seconds = median,
        .tasks_per_sec = tps,
        .correct = correct,
    };
}

}  // namespace pp
