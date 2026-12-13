#include "pp/solution.hpp"

#include <algorithm>
#include <chrono>
#include <deque>
#include <limits>
#include <random>
#include <stdexcept>
#include <thread>
#include <utility>

namespace pp {

void SpinLock::lock() {
    for (unsigned spins = 0;;) {
        if (!locked_.load(std::memory_order_relaxed)) {
            bool expected = false;
            if (locked_.compare_exchange_weak(expected, true, std::memory_order_acquire,
                                              std::memory_order_relaxed)) {
                return;
            }
        }
        if (++spins == 64) {
            std::this_thread::yield();
            spins = 0;
        }
    }
}

namespace {

constexpr std::uint32_t kSeqThreshold = 20;
constexpr std::size_t kInitCap = 16;
constexpr std::size_t kMaxThreads = 256;
constexpr std::size_t kMaxThieves = 64;
constexpr std::size_t kMaxItems = 10'000'000;

std::size_t round_pow2(std::size_t req) {
    if (req == 0) {
        throw std::invalid_argument("ёмкость дека должна быть больше нуля");
    }
    std::size_t cap = 1;
    while (cap < req) {
        if (cap > std::numeric_limits<std::size_t>::max() / 2) {
            throw std::length_error("переполнение ёмкости дека");
        }
        cap *= 2;
    }
    return cap;
}

void check_fib_args(std::uint32_t n, std::size_t threads) {
    if (threads == 0 || threads > kMaxThreads) {
        throw std::invalid_argument("число потоков должно быть в [1, 256]");
    }
    if (n > 93) {
        throw std::invalid_argument("fib(n) переполняет uint64 при n > 93");
    }
}

struct SharedQueue {
    SpinLock lock;
    std::deque<std::uint32_t> tasks;

    void push(std::uint32_t n) {
        SpinLockGuard g(lock);
        tasks.push_back(n);
    }

    std::optional<std::uint32_t> pop() {
        SpinLockGuard g(lock);
        if (tasks.empty()) {
            return std::nullopt;
        }
        auto v = tasks.front();
        tasks.pop_front();
        return v;
    }
};

struct alignas(64) WorkerState {
    explicit WorkerState(std::size_t index, bool ws)
        : rng(0x9E3779B97F4A7C15ULL ^ (static_cast<std::uint64_t>(index) + 1) * 0xD1B54A32D192ED03ULL) {
        if (ws) {
            queue = std::make_unique<WorkStealingDeque<std::uint32_t>>(kInitCap);
        }
    }

    std::unique_ptr<WorkStealingDeque<std::uint32_t>> queue;
    std::uint64_t executed{0};
    std::uint64_t result{0};
    std::uint64_t steals{0};
    std::uint64_t aborts{0};
    std::uint64_t attempts{0};
    std::mt19937_64 rng;
};

class FibScheduler {
public:
    FibScheduler(std::uint32_t n, std::size_t threads, SchedulerMode mode) : n_(n), mode_(mode) {
        check_fib_args(n, threads);
        startup_enabled_ = threads > 1 && fib_task_count(n) >= threads;
        workers_.reserve(threads);
        for (std::size_t i = 0; i < threads; ++i) {
            workers_.push_back(std::make_unique<WorkerState>(i, mode == SchedulerMode::WorkStealing));
        }
    }

    FibResult run() {
        pending_.fetch_add(1, std::memory_order_acq_rel);
        submit(n_, 0);

        if (workers_.size() == 1) {
            worker_loop(0);
        } else {
            const std::size_t n_threads = workers_.size();
            std::vector<std::jthread> pool;
            pool.reserve(n_threads - 1);
            for (std::size_t i = 1; i < n_threads; ++i) {
                pool.emplace_back([this, i] { worker_loop(i); });
            }
            worker_loop(0);
        }

        FibResult res;
        res.expected = fib_seq(n_);
        res.expected_tasks = fib_task_count(n_);
        res.pending = pending_.load(std::memory_order_acquire);
        res.threads = workers_.size();
        res.mode = mode_;
        res.min_per_worker = std::numeric_limits<std::size_t>::max();
        res.per_worker.reserve(workers_.size());
        for (const auto& w : workers_) {
            const auto cnt = static_cast<std::size_t>(w->executed);
            res.tasks += cnt;
            res.result += w->result;
            res.steals += w->steals;
            res.aborts += w->aborts;
            res.attempts += w->attempts;
            res.max_per_worker = std::max(res.max_per_worker, cnt);
            res.min_per_worker = std::min(res.min_per_worker, cnt);
            res.per_worker.push_back(cnt);
        }
        res.correct = res.result == res.expected && res.tasks == res.expected_tasks && res.pending == 0;
        return res;
    }

private:
    void submit(std::uint32_t task, std::size_t w) {
        if (mode_ == SchedulerMode::WorkStealing) {
            workers_[w]->queue->push(task);
        } else {
            shared_.push(task);
        }
    }

    void execute(std::uint32_t n, std::size_t w) {
        if (n <= kSeqThreshold) {
            workers_[w]->result += fib_seq(n);
            pending_.fetch_sub(1, std::memory_order_acq_rel);
            return;
        }
        // Резервируем счётчик до публикации потомков, чтобы pending_ не обнулился преждевременно.
        pending_.fetch_add(1, std::memory_order_acq_rel);
        if (mode_ == SchedulerMode::WorkStealing) {
            workers_[w]->queue->push_pair(n - 1, n - 2);
        } else {
            shared_.push(n - 1);
            shared_.push(n - 2);
        }
    }

    std::optional<std::uint32_t> next_task(std::size_t w) {
        if (mode_ == SchedulerMode::Shared) {
            return shared_.pop();
        }
        auto& st = *workers_[w];
        if (auto t = st.queue->pop()) {
            return t;
        }
        if (workers_.size() == 1) {
            return std::nullopt;
        }
        const std::size_t victims = workers_.size() - 1;
        for (int attempt = 0; attempt < 4; ++attempt) {
            std::size_t idx = st.rng() % victims;
            if (idx >= w) {
                ++idx;
            }
            auto& q = *workers_[idx]->queue;
            if (q.empty()) {
                continue;
            }
            ++st.attempts;
            const auto r = q.steal();
            if (r.status == StealStatus::Success) {
                ++st.steals;
                return r.value;
            }
            if (r.status == StealStatus::Abort) {
                ++st.aborts;
            }
        }
        return std::nullopt;
    }

    void worker_loop(std::size_t idx) {
        // Барьер холодного старта: на малых деревьях (например, fib(34) на 16 потоках)
        // даёт всем потокам успеть подключиться к работе до того, как один воркер съест дерево.
        if (startup_enabled_) {
            while (pending_.load(std::memory_order_acquire) != 0) {
                if (auto t = next_task(idx)) {
                    execute(*t, idx);
                    ++workers_[idx]->executed;
                    break;
                }
                std::this_thread::yield();
            }
            if (startup_ready_.fetch_add(1, std::memory_order_acq_rel) + 1 == workers_.size()) {
                startup_done_.store(true, std::memory_order_release);
            }
            while (!startup_done_.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
        }

        while (pending_.load(std::memory_order_acquire) != 0) {
            if (auto t = next_task(idx)) {
                execute(*t, idx);
                ++workers_[idx]->executed;
            } else {
                std::this_thread::yield();
            }
        }
    }

    std::uint32_t n_;
    SchedulerMode mode_;
    std::vector<std::unique_ptr<WorkerState>> workers_;
    SharedQueue shared_;
    bool startup_enabled_{false};
    alignas(64) std::atomic<std::size_t> startup_ready_{0};
    alignas(64) std::atomic<bool> startup_done_{false};
    alignas(64) std::atomic<std::uint64_t> pending_{0};
};

}  // namespace

template <typename T>
WorkStealingDeque<T>::Ring::Ring(std::size_t cap)
    : slots(std::make_unique<std::atomic<T>[]>(cap)), mask(cap - 1) {}

template <typename T>
WorkStealingDeque<T>::WorkStealingDeque(std::size_t initial_capacity) {
    rings_.push_back(std::make_unique<Ring>(round_pow2(initial_capacity)));
    active_.store(rings_.front().get(), std::memory_order_release);
}

template <typename T>
void WorkStealingDeque<T>::grow(std::size_t bottom, std::size_t need) {
    Ring* old_ring = active_.load(std::memory_order_relaxed);
    const std::size_t old_cap = old_ring->mask + 1;

    growing_.store(true, std::memory_order_seq_cst);
    while (readers_.load(std::memory_order_seq_cst) != 0) {
        std::this_thread::yield();
    }
    const std::size_t top = top_.load(std::memory_order_seq_cst);
    const std::size_t size = bottom - top;
    if (size <= old_cap && old_cap - size >= need) {
        growing_.store(false, std::memory_order_release);
        return;
    }

    std::size_t new_cap = old_cap;
    while (new_cap <= size || new_cap - size < need) {
        if (new_cap > std::numeric_limits<std::size_t>::max() / 2) {
            growing_.store(false, std::memory_order_release);
            throw std::length_error("дек не может расти дальше");
        }
        new_cap *= 2;
    }
    rings_.push_back(std::make_unique<Ring>(new_cap));
    Ring* new_ring = rings_.back().get();
    for (std::size_t i = top; i < bottom; ++i) {
        const T val = old_ring->slots[i & old_ring->mask].load(std::memory_order_relaxed);
        new_ring->slots[i & new_ring->mask].store(val, std::memory_order_relaxed);
    }
    active_.store(new_ring, std::memory_order_release);
    growing_.store(false, std::memory_order_release);
}

template <typename T>
typename WorkStealingDeque<T>::Ring* WorkStealingDeque<T>::ensure_space(
    std::size_t bottom, std::size_t top, std::size_t need) {
    Ring* ring = active_.load(std::memory_order_relaxed);
    const std::size_t cap = ring->mask + 1;
    if (bottom - top + need > cap) {
        grow(bottom, need);
        ring = active_.load(std::memory_order_relaxed);
    }
    return ring;
}

template <typename T>
void WorkStealingDeque<T>::push(T value) {
    const std::size_t bottom = bottom_.load(std::memory_order_relaxed);
    const std::size_t top = top_.load(std::memory_order_acquire);
    Ring* ring = ensure_space(bottom, top, 1);
    ring->slots[bottom & ring->mask].store(value, std::memory_order_relaxed);
    bottom_.store(bottom + 1, std::memory_order_release);
}

template <typename T>
void WorkStealingDeque<T>::push_pair(T first, T second) {
    const std::size_t bottom = bottom_.load(std::memory_order_relaxed);
    const std::size_t top = top_.load(std::memory_order_acquire);
    Ring* ring = ensure_space(bottom, top, 2);
    ring->slots[bottom & ring->mask].store(first, std::memory_order_relaxed);
    ring->slots[(bottom + 1) & ring->mask].store(second, std::memory_order_relaxed);
    bottom_.store(bottom + 2, std::memory_order_release);
}

template <typename T>
std::optional<T> WorkStealingDeque<T>::pop() {
    const std::size_t old_bottom = bottom_.load(std::memory_order_relaxed);
    if (old_bottom == 0) {
        return std::nullopt;
    }
    const std::size_t bottom = old_bottom - 1;
#if defined(__SANITIZE_THREAD__)
    bottom_.exchange(bottom, std::memory_order_seq_cst);
    std::size_t top = top_.load(std::memory_order_seq_cst);
#else
    bottom_.store(bottom, std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    std::size_t top = top_.load(std::memory_order_relaxed);
#endif
    if (top > bottom) {
        bottom_.store(bottom + 1, std::memory_order_relaxed);
        return std::nullopt;
    }

    Ring* ring = active_.load(std::memory_order_relaxed);
    T task = ring->slots[bottom & ring->mask].load(std::memory_order_relaxed);
    if (top != bottom) {
        return task;
    }
    const bool won = top_.compare_exchange_strong(top, top + 1, std::memory_order_seq_cst,
                                                  std::memory_order_seq_cst);
    bottom_.store(bottom + 1, std::memory_order_relaxed);
    return won ? std::optional<T>{task} : std::nullopt;
}

template <typename T>
StealResult<T> WorkStealingDeque<T>::steal() {
    attempts_.fetch_add(1, std::memory_order_relaxed);
    if (growing_.load(std::memory_order_seq_cst)) {
        aborted_steals_.fetch_add(1, std::memory_order_relaxed);
        return {StealStatus::Abort, std::nullopt};
    }
    readers_.fetch_add(1, std::memory_order_seq_cst);
    struct ReaderDrop {
        std::atomic<std::size_t>& r;
        ~ReaderDrop() { r.fetch_sub(1, std::memory_order_seq_cst); }
    } guard{readers_};

    if (growing_.load(std::memory_order_seq_cst)) {
        aborted_steals_.fetch_add(1, std::memory_order_relaxed);
        return {StealStatus::Abort, std::nullopt};
    }

    Ring* ring = active_.load(std::memory_order_acquire);
#if defined(__SANITIZE_THREAD__)
    std::size_t top = top_.load(std::memory_order_seq_cst);
    top_.fetch_add(0, std::memory_order_seq_cst);
    const std::size_t bottom = bottom_.load(std::memory_order_seq_cst);
#else
    std::size_t top = top_.load(std::memory_order_acquire);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    const std::size_t bottom = bottom_.load(std::memory_order_acquire);
#endif
    if (top >= bottom) {
        empty_steals_.fetch_add(1, std::memory_order_relaxed);
        return {StealStatus::Empty, std::nullopt};
    }

    T task = ring->slots[top & ring->mask].load(std::memory_order_acquire);
    if (!top_.compare_exchange_strong(top, top + 1, std::memory_order_seq_cst,
                                      std::memory_order_seq_cst)) {
        aborted_steals_.fetch_add(1, std::memory_order_relaxed);
        return {StealStatus::Abort, std::nullopt};
    }
    steals_.fetch_add(1, std::memory_order_relaxed);
    return {StealStatus::Success, std::move(task)};
}

template <typename T>
bool WorkStealingDeque<T>::empty() const {
    return top_.load(std::memory_order_acquire) >= bottom_.load(std::memory_order_acquire);
}

template <typename T>
std::size_t WorkStealingDeque<T>::size() const {
    const auto top = top_.load(std::memory_order_acquire);
    const auto bottom = bottom_.load(std::memory_order_acquire);
    return bottom >= top ? bottom - top : 0;
}

template <typename T>
std::size_t WorkStealingDeque<T>::capacity() const {
    return active_.load(std::memory_order_acquire)->mask + 1;
}

std::uint64_t fib_seq(std::uint32_t n) {
    if (n > 93) {
        throw std::invalid_argument("fib(n) переполняет uint64 при n > 93");
    }
    if (n <= 1) {
        return n;
    }
    std::uint64_t a = 0, b = 1;
    for (std::uint32_t i = 2; i <= n; ++i) {
        b = std::exchange(a, b) + b;
    }
    return b;
}

std::uint64_t fib_task_count(std::uint32_t n) {
    if (n > 93) {
        throw std::invalid_argument("fib(n) переполняет uint64 при n > 93");
    }
    std::uint64_t a = 1, b = 1;
    for (std::uint32_t i = n; i > kSeqThreshold; --i) {
        b = 1 + std::exchange(a, b) + b;
    }
    return b;
}

DequeCheck check_deque(std::size_t operations) {
    if (operations > kMaxItems) {
        throw std::invalid_argument("число операций должно быть <= 10000000");
    }
    WorkStealingDeque<int> q(kInitCap);
    const std::size_t init_cap = q.capacity();

    for (std::size_t i = 1; i <= operations; ++i) {
        q.push(static_cast<int>(i));
    }
    bool lifo = true;
    std::size_t popped = 0;
    for (std::size_t i = operations; i > 0; --i) {
        auto v = q.pop();
        if (!v || *v != static_cast<int>(i)) {
            lifo = false;
        }
        ++popped;
    }
    return {lifo, !q.pop().has_value(), q.growth_count() != 0, popped, init_cap,
            q.capacity(), q.retained_buffers()};
}

StealCheck check_steal(std::size_t thieves, std::size_t items) {
    if (thieves > kMaxThieves || items > kMaxItems) {
        throw std::invalid_argument("число воров или элементов вне допустимого диапазона");
    }

    WorkStealingDeque<std::size_t> q(kInitCap);
    auto seen = std::make_unique<std::atomic<std::uint8_t>[]>(items);
    for (std::size_t i = 0; i < items; ++i) {
        seen[i].store(0, std::memory_order_relaxed);
    }

    alignas(64) std::atomic<std::uint64_t> sum{0};
    alignas(64) std::atomic<std::uint64_t> xr{0};
    alignas(64) std::atomic<std::size_t> completed{0};
    alignas(64) std::atomic<std::size_t> unique{0};
    alignas(64) std::atomic<std::size_t> dupes{0};
    alignas(64) std::atomic<std::size_t> pushed{0};

    auto execute = [&](std::size_t id) {
        std::uint8_t exp = 0;
        if (seen[id - 1].compare_exchange_strong(exp, 1, std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
            unique.fetch_add(1, std::memory_order_relaxed);
        } else {
            dupes.fetch_add(1, std::memory_order_relaxed);
        }
        sum.fetch_add(id, std::memory_order_relaxed);
        xr.fetch_xor(id, std::memory_order_relaxed);
        completed.fetch_add(1, std::memory_order_release);
    };

    std::atomic<bool> done{false};
    std::atomic<std::size_t> ready{0};
    std::vector<std::jthread> threads;
    threads.reserve(thieves);
    for (std::size_t i = 0; i < thieves; ++i) {
        threads.emplace_back([&] {
            ready.fetch_add(1, std::memory_order_release);
            while (!done.load(std::memory_order_acquire)) {
                if (completed.load(std::memory_order_acquire) >= items) {
                    break;
                }
                const auto r = q.steal();
                if (r.status == StealStatus::Success) {
                    execute(*r.value);
                } else {
                    std::this_thread::yield();
                }
            }
        });
    }
    while (ready.load(std::memory_order_acquire) < thieves) {
        std::this_thread::yield();
    }

    for (std::size_t id = 1; id <= items; ++id) {
        q.push(id);
        pushed.fetch_add(1, std::memory_order_release);
        if (id & 1U) {
            if (auto task = q.pop()) {
                execute(*task);
            }
        }
    }
    while (auto task = q.pop()) {
        execute(*task);
    }
    done.store(true, std::memory_order_release);
    threads.clear();

    const std::uint64_t cnt = items;
    const std::uint64_t exp_sum = cnt * (cnt + 1) / 2;
    std::uint64_t exp_xor = 0;
    for (std::size_t id = 1; id <= items; ++id) {
        exp_xor ^= id;
    }

    const std::size_t p = pushed.load(std::memory_order_relaxed);
    const std::size_t c = completed.load(std::memory_order_relaxed);
    const std::size_t u = unique.load(std::memory_order_relaxed);
    const std::size_t d = dupes.load(std::memory_order_relaxed);
    const std::uint64_t s = sum.load(std::memory_order_relaxed);
    const std::uint64_t x = xr.load(std::memory_order_relaxed);

    return {p, c, s, exp_sum, x, exp_xor, q.successful_steals(), q.aborted_steals(),
            q.steal_attempts(), u, d, thieves,
            p == items && c == items && u == items && d == 0 && s == exp_sum && x == exp_xor && q.empty()};
}

FibResult run_fib(std::uint32_t n, std::size_t threads, SchedulerMode mode) {
    return FibScheduler(n, threads, mode).run();
}

FibBench bench_fib(std::uint32_t n, std::size_t threads, SchedulerMode mode) {
    auto warm = run_fib(n, threads, mode);
    if (!warm.correct) {
        return {warm.tasks, 0.0, 0.0, false, warm.steals, threads, mode};
    }

    std::pair<double, FibResult> samples[5];
    for (auto& sample : samples) {
        const auto t0 = std::chrono::steady_clock::now();
        sample.second = run_fib(n, threads, mode);
        sample.first = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
        if (!sample.second.correct) {
            return {sample.second.tasks, sample.first, 0.0, false, sample.second.steals, threads, mode};
        }
    }
    std::sort(std::begin(samples), std::end(samples),
              [](const auto& a, const auto& b) { return a.first < b.first; });
    const auto& med = samples[2];
    const double tps = med.first > 0.0 ? static_cast<double>(med.second.tasks) / med.first : 0.0;
    return {med.second.tasks, med.first, tps, true, med.second.steals, threads, mode};
}

template class WorkStealingDeque<int>;
template class WorkStealingDeque<std::size_t>;
template class WorkStealingDeque<std::uint32_t>;

}  // namespace pp
