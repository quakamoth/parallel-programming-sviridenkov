#include "pp/solution.hpp"

#include <algorithm>
#include <chrono>
#include <deque>
#include <iomanip>
#include <iostream>
#include <limits>
#include <random>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <utility>

namespace pp {

void SpinLock::lock() {
    unsigned spins = 0;
    for (;;) {
        if (!locked_.load(std::memory_order_relaxed)) {
            bool expected = false;
            if (locked_.compare_exchange_weak(expected, true,
                                              std::memory_order_acquire,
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

void SpinLock::unlock() noexcept {
    locked_.store(false, std::memory_order_release);
}

namespace {

constexpr std::uint32_t kSequentialThreshold = 20;
constexpr std::size_t kInitialCapacity = 16;
constexpr std::size_t kMaxThreads = 256;
constexpr std::size_t kMaxThieves = 64;
constexpr std::size_t kMaxItems = 10'000'000;
constexpr unsigned kStealAttempts = 4;

std::size_t normalize_capacity(std::size_t requested) {
    if (requested == 0) {
        throw std::invalid_argument("ёмкость очереди должна быть положительной");
    }
    std::size_t capacity = 1;
    while (capacity < requested) {
        if (capacity > std::numeric_limits<std::size_t>::max() / 2) {
            throw std::length_error("слишком большая ёмкость очереди");
        }
        capacity *= 2;
    }
    return capacity;
}

void validate_threads(std::size_t threads) {
    if (threads == 0 || threads > kMaxThreads) {
        throw std::invalid_argument("threads: ожидалось от 1 до 256");
    }
}

void validate_fib(std::uint32_t n, std::size_t threads) {
    validate_threads(threads);
    if (n > 93) {
        throw std::invalid_argument("n: fib(94) и выше не помещаются в uint64");
    }
}

const char* mode_name(SchedulerMode mode) {
    return mode == SchedulerMode::WorkStealing ? "ws" : "shared";
}

void append_number(std::string& out, std::uint64_t value) {
    out += std::to_string(value);
}

void append_double(std::string& out, double value) {
    std::ostringstream stream;
    stream.imbue(std::locale::classic());
    stream << std::setprecision(17) << value;
    out += stream.str();
}

class StartGate {
public:
    void arrive_and_wait() {
        ready_.fetch_add(1, std::memory_order_acq_rel);
        while (!go_.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }

    void open_when(std::size_t participants) {
        while (ready_.load(std::memory_order_acquire) != participants) {
            std::this_thread::yield();
        }
        go_.store(true, std::memory_order_release);
    }

private:
    alignas(64) std::atomic<std::size_t> ready_{0};
    alignas(64) std::atomic<bool> go_{false};
};

class ReaderGuard {
public:
    explicit ReaderGuard(std::atomic<std::size_t>& counter) : counter_(counter) {
        counter_.fetch_add(1, std::memory_order_seq_cst);
    }
    ReaderGuard(const ReaderGuard&) = delete;
    ReaderGuard& operator=(const ReaderGuard&) = delete;
    ~ReaderGuard() { counter_.fetch_sub(1, std::memory_order_seq_cst); }

private:
    std::atomic<std::size_t>& counter_;
};

struct FibonacciTask {
    std::uint32_t n;
};

template <typename T>
class SharedQueue {
public:
    void push(T task) {
        SpinLockGuard guard(lock_);
        tasks_.push_back(std::move(task));
    }

    std::optional<T> pop() {
        SpinLockGuard guard(lock_);
        if (tasks_.empty()) {
            return std::nullopt;
        }
        auto task = std::move(tasks_.front());
        tasks_.pop_front();
        return task;
    }

private:
    SpinLock lock_;
    std::deque<T> tasks_;
};

struct alignas(64) WorkerState {
    explicit WorkerState(std::size_t index, bool work_stealing)
        : random(0x9E3779B97F4A7C15ULL ^
                 (static_cast<std::uint64_t>(index) + 1) *
                     0xD1B54A32D192ED03ULL) {
        if (work_stealing) {
            queue = std::make_unique<WorkStealingDeque<FibonacciTask>>(kInitialCapacity);
        }
    }

    std::unique_ptr<WorkStealingDeque<FibonacciTask>> queue;
    std::uint64_t executed = 0;
    std::uint64_t result = 0;
    std::uint64_t steals = 0;
    std::uint64_t aborts = 0;
    std::uint64_t attempts = 0;
    std::uint64_t empty_steals = 0;
    std::mt19937_64 random;
};

class FibScheduler {
public:
    FibScheduler(std::uint32_t n, std::size_t threads, SchedulerMode mode)
        : n_(n), mode_(mode) {
        validate_fib(n, threads);
        startup_enabled_ = threads > 1 && fibonacci_task_count(n) >= threads;
        workers_.reserve(threads);
        for (std::size_t i = 0; i < threads; ++i) {
            workers_.push_back(
                std::make_unique<WorkerState>(i, mode_ == SchedulerMode::WorkStealing));
        }
    }

    SchedulerReport run() {
        pending_.fetch_add(1, std::memory_order_acq_rel);
        submit(FibonacciTask{n_}, 0);

        if (workers_.size() == 1) {
            worker_loop(0);
        } else {
            StartGate gate;
            std::vector<std::thread> threads;
            threads.reserve(workers_.size() - 1);
            for (std::size_t i = 1; i < workers_.size(); ++i) {
                try {
                    threads.emplace_back([this, i, &gate] {
                        gate.arrive_and_wait();
                        worker_loop(i);
                    });
                } catch (...) {
                    startup_done_.store(true, std::memory_order_release);
                    gate.open_when(threads.size());
                    for (auto& thread : threads) {
                        thread.join();
                    }
                    throw;
                }
            }
            gate.open_when(workers_.size() - 1);
            worker_loop(0);
            for (auto& thread : threads) {
                thread.join();
            }
        }

        SchedulerReport report;
        report.expected = fibonacci_expected(n_);
        report.expected_tasks = fibonacci_task_count(n_);
        report.result = 0;
        report.pending = pending_.load(std::memory_order_acquire);
        report.threads = workers_.size();
        report.mode = mode_;
        report.max_per_worker = 0;
        report.min_per_worker = std::numeric_limits<std::size_t>::max();
        report.per_worker.reserve(workers_.size());

        for (const auto& worker : workers_) {
            const auto count = static_cast<std::size_t>(worker->executed);
            report.tasks += count;
            report.result += worker->result;
            report.steals += worker->steals;
            report.aborts += worker->aborts;
            report.attempts += worker->attempts;
            report.max_per_worker = std::max(report.max_per_worker, count);
            report.min_per_worker = std::min(report.min_per_worker, count);
            report.per_worker.push_back(count);
        }
        report.correct = report.result == report.expected &&
                         report.tasks == report.expected_tasks &&
                         report.pending == 0;
        return report;
    }

private:
    using Task = FibonacciTask;

    void submit(Task task, std::size_t worker) {
        if (mode_ == SchedulerMode::WorkStealing) {
            workers_[worker]->queue->push(std::move(task));
        } else {
            shared_.push(std::move(task));
        }
    }

    void execute(std::uint32_t n, std::size_t worker) {
        if (n <= kSequentialThreshold) {
            workers_[worker]->result += fibonacci_sequential(n);
            pending_.fetch_sub(1, std::memory_order_acq_rel);
            return;
        }
        pending_.fetch_add(1, std::memory_order_acq_rel);
        if (mode_ == SchedulerMode::WorkStealing) {
            workers_[worker]->queue->push_pair(FibonacciTask{n - 1},
                                               FibonacciTask{n - 2});
        } else {
            submit(FibonacciTask{n - 1}, worker);
            submit(FibonacciTask{n - 2}, worker);
        }
    }

    std::optional<Task> next_task(std::size_t worker) {
        auto& state = *workers_[worker];
        if (mode_ == SchedulerMode::WorkStealing) {
            if (auto task = state.queue->pop()) {
                return task;
            }
            if (workers_.size() == 1) {
                return std::nullopt;
            }
            const std::size_t victim_count = workers_.size() - 1;
            for (unsigned attempt = 0; attempt < kStealAttempts; ++attempt) {
                std::size_t offset;
                if ((victim_count & (victim_count - 1)) == 0) {
                    offset = state.random() & (victim_count - 1);
                } else {
                    const auto high = static_cast<std::uint32_t>(state.random() >> 32);
                    offset = (static_cast<std::uint64_t>(high) * victim_count) >> 32;
                }
                auto index = offset;
                if (index >= worker) {
                    ++index;
                }
                auto& queue = *workers_[index]->queue;
                if (queue.empty()) {
                    ++state.empty_steals;
                    continue;
                }
                ++state.attempts;
                auto result = queue.steal();
                if (result.status == StealStatus::Success) {
                    ++state.steals;
                    return std::move(result.value);
                }
                if (result.status == StealStatus::Empty) {
                    ++state.empty_steals;
                } else {
                    ++state.aborts;
                }
            }
            return std::nullopt;
        }
        return shared_.pop();
    }

    void execute_task(const Task& task, std::size_t index) {
        execute(task.n, index);
        ++workers_[index]->executed;
    }

    void startup_round(std::size_t index) {
        while (pending_.load(std::memory_order_acquire) != 0) {
            auto task = next_task(index);
            if (task.has_value()) {
                execute_task(*task, index);
                break;
            }
            std::this_thread::yield();
        }
        if (startup_ready_.fetch_add(1, std::memory_order_acq_rel) + 1 ==
            workers_.size()) {
            startup_done_.store(true, std::memory_order_release);
        }
        while (!startup_done_.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }

    void worker_loop(std::size_t index) {
        if (startup_enabled_) {
            startup_round(index);
        }
        for (;;) {
            if (pending_.load(std::memory_order_acquire) == 0) {
                return;
            }
            auto task = next_task(index);
            if (task.has_value()) {
                execute_task(*task, index);
            } else {
                if (pending_.load(std::memory_order_acquire) == 0) {
                    return;
                }
                std::this_thread::yield();
            }
        }
    }

    std::uint32_t n_;
    SchedulerMode mode_;
    std::vector<std::unique_ptr<WorkerState>> workers_;
    SharedQueue<FibonacciTask> shared_;
    bool startup_enabled_ = false;
    alignas(64) std::atomic<std::size_t> startup_ready_{0};
    alignas(64) std::atomic<bool> startup_done_{false};
    alignas(64) std::atomic<std::uint64_t> pending_{0};
};

}

template <typename T>
WorkStealingDeque<T>::Ring::Ring(std::size_t capacity)
    : slots(std::make_unique<Slot[]>(capacity)), mask(capacity - 1) {}

template <typename T>
WorkStealingDeque<T>::WorkStealingDeque(std::size_t initial_capacity) {
    const auto capacity = normalize_capacity(initial_capacity);
    rings_.push_back(std::make_unique<Ring>(capacity));
    active_.store(rings_.front().get(), std::memory_order_release);
}

template <typename T>
void WorkStealingDeque<T>::grow(std::size_t bottom, std::size_t top,
                               std::size_t additional) {
    Ring* old_ring = active_.load(std::memory_order_relaxed);
    const std::size_t old_capacity = old_ring->mask + 1;

    growing_.store(true, std::memory_order_seq_cst);
    try {
        while (readers_.load(std::memory_order_seq_cst) != 0) {
            std::this_thread::yield();
        }
        top = top_.load(std::memory_order_seq_cst);
        const std::size_t size = bottom - top;
        if (size <= old_capacity && old_capacity - size >= additional) {
            growing_.store(false, std::memory_order_release);
            return;
        }

        std::size_t new_capacity = old_capacity;
        while (new_capacity <= size || new_capacity - size < additional) {
            if (new_capacity > std::numeric_limits<std::size_t>::max() / 2) {
                throw std::length_error("кольцевая очередь не может расти дальше");
            }
            new_capacity *= 2;
        }
        rings_.push_back(std::make_unique<Ring>(new_capacity));
        Ring* new_ring = rings_.back().get();
        for (std::size_t i = top; i < bottom; ++i) {
            auto& slot = new_ring->slots[i & new_ring->mask];
            slot.value.store(old_ring->slots[i & old_ring->mask].value.load(
                                 std::memory_order_relaxed),
                             std::memory_order_relaxed);
        }
        active_.store(new_ring, std::memory_order_release);
    } catch (...) {
        growing_.store(false, std::memory_order_release);
        throw;
    }
    growing_.store(false, std::memory_order_release);
}

template <typename T>
void WorkStealingDeque<T>::push(T value) {
    const std::size_t bottom = bottom_.load(std::memory_order_relaxed);
    const std::size_t top = top_.load(std::memory_order_acquire);
    Ring* ring = active_.load(std::memory_order_relaxed);
    if (bottom - top > ring->mask) {
        grow(bottom, top, 1);
        ring = active_.load(std::memory_order_relaxed);
    }

    auto& slot = ring->slots[bottom & ring->mask];
    slot.value.store(value, std::memory_order_relaxed);
    bottom_.store(bottom + 1, std::memory_order_release);
}

template <typename T>
void WorkStealingDeque<T>::push_pair(T first, T second) {
    const std::size_t bottom = bottom_.load(std::memory_order_relaxed);
    const std::size_t top = top_.load(std::memory_order_acquire);
    Ring* ring = active_.load(std::memory_order_relaxed);
    if (ring->mask == 0 || bottom - top > ring->mask - 1) {
        grow(bottom, top, 2);
        ring = active_.load(std::memory_order_relaxed);
    }

    ring->slots[bottom & ring->mask].value.store(first, std::memory_order_relaxed);
    ring->slots[(bottom + 1) & ring->mask].value.store(second,
                                                      std::memory_order_relaxed);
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
    auto& slot = ring->slots[bottom & ring->mask];
    T task = slot.value.load(std::memory_order_relaxed);
    if (top != bottom) {
        return task;
    }
    const bool won = top_.compare_exchange_strong(
        top, top + 1, std::memory_order_seq_cst, std::memory_order_seq_cst);
    bottom_.store(bottom + 1, std::memory_order_relaxed);
    if (won) {
        return task;
    }
    return std::nullopt;
}

template <typename T>
StealResult<T> WorkStealingDeque<T>::steal() {
    attempts_.fetch_add(1, std::memory_order_relaxed);
    if (growing_.load(std::memory_order_seq_cst)) {
        aborted_steals_.fetch_add(1, std::memory_order_relaxed);
        return {StealStatus::Abort, std::nullopt};
    }
    ReaderGuard ring_reader(readers_);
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

    auto& slot = ring->slots[top & ring->mask];
    T task = slot.value.load(std::memory_order_acquire);
    const bool won = top_.compare_exchange_strong(
        top, top + 1, std::memory_order_seq_cst, std::memory_order_seq_cst);
    if (!won) {
        aborted_steals_.fetch_add(1, std::memory_order_relaxed);
        return {StealStatus::Abort, std::nullopt};
    }
    steals_.fetch_add(1, std::memory_order_relaxed);
    return {StealStatus::Success, std::move(task)};
}

template <typename T>
bool WorkStealingDeque<T>::empty() const {
    const auto top = top_.load(std::memory_order_acquire);
    const auto bottom = bottom_.load(std::memory_order_acquire);
    return top >= bottom;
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

template <typename T>
std::size_t WorkStealingDeque<T>::growth_count() const {
    return rings_.size() - 1;
}

template <typename T>
std::size_t WorkStealingDeque<T>::retained_buffers() const {
    return rings_.size();
}

template <typename T>
std::size_t WorkStealingDeque<T>::successful_steals() const {
    return steals_.load(std::memory_order_relaxed);
}

template <typename T>
std::size_t WorkStealingDeque<T>::empty_steals() const {
    return empty_steals_.load(std::memory_order_relaxed);
}

template <typename T>
std::size_t WorkStealingDeque<T>::aborted_steals() const {
    return aborted_steals_.load(std::memory_order_relaxed);
}

template <typename T>
std::size_t WorkStealingDeque<T>::steal_attempts() const {
    return attempts_.load(std::memory_order_relaxed);
}

std::uint64_t fibonacci_sequential(std::uint32_t n) {
    if (n > 93) {
        throw std::invalid_argument("n: fib(94) и выше не помещаются в uint64");
    }
    if (n <= 1) {
        return n;
    }
    std::uint64_t previous = 0;
    std::uint64_t current = 1;
    for (std::uint32_t i = 2; i <= n; ++i) {
        const std::uint64_t next = previous + current;
        previous = current;
        current = next;
    }
    return current;
}

std::uint64_t fibonacci_expected(std::uint32_t n) {
    if (n > 93) {
        throw std::invalid_argument("n: fib(94) и выше не помещаются в uint64");
    }
    if (n <= 1) {
        return n;
    }
    std::uint64_t previous = 0;
    std::uint64_t current = 1;
    for (std::uint32_t i = 2; i <= n; ++i) {
        const std::uint64_t next = previous + current;
        previous = current;
        current = next;
    }
    return current;
}

std::uint64_t fibonacci_task_count(std::uint32_t n) {
    if (n > 93) {
        throw std::invalid_argument("n: fib(94) и выше не помещаются в uint64");
    }
    std::uint64_t current = 1;
    std::uint64_t previous = 1;
    for (std::uint32_t i = n; i > kSequentialThreshold; --i) {
        const std::uint64_t next = 1 + current + previous;
        previous = current;
        current = next;
    }
    return current;
}

std::string DequeReport::json() const {
    std::string out = "{\"lifo\":";
    out += lifo ? "true" : "false";
    out += ",\"empty_pop_null\":";
    out += empty_pop_null ? "true" : "false";
    out += ",\"grew\":";
    out += grew ? "true" : "false";
    out += ",\"popped\":";
    append_number(out, popped);
    out += ",\"initial_capacity\":";
    append_number(out, initial_capacity);
    out += ",\"final_capacity\":";
    append_number(out, final_capacity);
    out += ",\"retained_buffers\":";
    append_number(out, retained_buffers);
    out += '}';
    return out;
}

std::string StealReport::json() const {
    std::string out = "{\"pushed\":";
    append_number(out, pushed);
    out += ",\"retrieved\":";
    append_number(out, retrieved);
    out += ",\"sum\":";
    append_number(out, sum);
    out += ",\"expected_sum\":";
    append_number(out, expected_sum);
    out += ",\"xor\":";
    append_number(out, xor_value);
    out += ",\"expected_xor\":";
    append_number(out, expected_xor);
    out += ",\"steals\":";
    append_number(out, steals);
    out += ",\"aborts\":";
    append_number(out, aborts);
    out += ",\"attempts\":";
    append_number(out, attempts);
    out += ",\"unique\":";
    append_number(out, unique);
    out += ",\"duplicates\":";
    append_number(out, duplicates);
    out += ",\"thieves\":";
    append_number(out, thieves);
    out += ",\"correct\":";
    out += correct ? "true" : "false";
    out += '}';
    return out;
}

std::string SchedulerReport::json() const {
    std::string out = "{\"result\":";
    append_number(out, result);
    out += ",\"expected\":";
    append_number(out, expected);
    out += ",\"tasks\":";
    append_number(out, tasks);
    out += ",\"expected_tasks\":";
    append_number(out, expected_tasks);
    out += ",\"steals\":";
    append_number(out, steals);
    out += ",\"aborts\":";
    append_number(out, aborts);
    out += ",\"attempts\":";
    append_number(out, attempts);
    out += ",\"pending\":";
    append_number(out, pending);
    out += ",\"max_per_worker\":";
    append_number(out, max_per_worker);
    out += ",\"min_per_worker\":";
    append_number(out, min_per_worker);
    out += ",\"threads\":";
    append_number(out, threads);
    out += ",\"mode\":\"";
    out += mode_name(mode);
    out += "\",\"per_worker\":[";
    for (std::size_t i = 0; i < per_worker.size(); ++i) {
        if (i != 0) {
            out += ',';
        }
        append_number(out, per_worker[i]);
    }
    out += "],\"correct\":";
    out += correct ? "true" : "false";
    out += '}';
    return out;
}

std::string BenchmarkReport::json() const {
    std::string out = "{\"tasks\":";
    append_number(out, tasks);
    out += ",\"seconds\":";
    append_double(out, seconds);
    out += ",\"tasks_per_sec\":";
    append_double(out, tasks_per_sec);
    out += ",\"correct\":";
    out += correct ? "true" : "false";
    out += ",\"steals\":";
    append_number(out, steals);
    out += ",\"threads\":";
    append_number(out, threads);
    out += ",\"mode\":\"";
    out += mode_name(mode);
    out += "\"}";
    return out;
}

DequeReport run_deque(std::size_t operations) {
    if (operations > kMaxItems) {
        throw std::invalid_argument("operations: не более 10000000");
    }
    WorkStealingDeque<int> queue(kInitialCapacity);
    DequeReport report;
    report.initial_capacity = queue.capacity();

    for (std::size_t i = 1; i <= operations; ++i) {
        queue.push(static_cast<int>(i));
    }
    bool lifo = true;
    for (std::size_t i = operations; i > 0; --i) {
        auto task = queue.pop();
        if (!task.has_value() || *task != static_cast<int>(i)) {
            lifo = false;
        }
        ++report.popped;
    }
    report.lifo = lifo;
    report.empty_pop_null = !queue.pop().has_value();
    report.grew = queue.growth_count() != 0;
    report.final_capacity = queue.capacity();
    report.retained_buffers = queue.retained_buffers();
    return report;
}

StealReport run_steal(std::size_t thieves, std::size_t items) {
    if (thieves > kMaxThieves) {
        throw std::invalid_argument("thieves: не более 64");
    }
    if (items > kMaxItems) {
        throw std::invalid_argument("items: не более 10000000");
    }

    WorkStealingDeque<std::size_t> queue(kInitialCapacity);
    auto seen = std::make_unique<std::atomic<std::uint8_t>[]>(items);
    for (std::size_t i = 0; i < items; ++i) {
        seen[i].store(0, std::memory_order_relaxed);
    }
    alignas(64) std::atomic<std::uint64_t> sum{0};
    alignas(64) std::atomic<std::uint64_t> xor_value{0};
    alignas(64) std::atomic<std::size_t> completed{0};
    alignas(64) std::atomic<std::size_t> unique{0};
    alignas(64) std::atomic<std::size_t> duplicates{0};
    alignas(64) std::atomic<std::size_t> pushed{0};

    auto execute = [&](std::size_t id) {
        std::uint8_t expected = 0;
        if (seen[id - 1].compare_exchange_strong(expected, 1,
                                                  std::memory_order_acq_rel,
                                                  std::memory_order_acquire)) {
            unique.fetch_add(1, std::memory_order_relaxed);
        } else {
            duplicates.fetch_add(1, std::memory_order_relaxed);
        }
        sum.fetch_add(id, std::memory_order_relaxed);
        xor_value.fetch_xor(id, std::memory_order_relaxed);
        completed.fetch_add(1, std::memory_order_release);
    };

    alignas(64) std::atomic<bool> done{false};
    StartGate gate;
    std::vector<std::thread> threads;
    threads.reserve(thieves);
    try {
        for (std::size_t i = 0; i < thieves; ++i) {
            threads.emplace_back([&] {
                gate.arrive_and_wait();
                while (!done.load(std::memory_order_acquire)) {
                    if (completed.load(std::memory_order_acquire) >= items) {
                        break;
                    }
                    auto result = queue.steal();
                    if (result.status == StealStatus::Success) {
                        execute(*result.value);
                    } else {
                        std::this_thread::yield();
                    }
                }
            });
        }
    } catch (...) {
        done.store(true, std::memory_order_release);
        gate.open_when(threads.size());
        for (auto& thread : threads) {
            thread.join();
        }
        throw;
    }
    gate.open_when(thieves);

    try {
        for (std::size_t id = 1; id <= items; ++id) {
            queue.push(id);
            pushed.fetch_add(1, std::memory_order_release);
            if ((id & 1U) != 0) {
                if (auto task = queue.pop()) {
                    execute(*task);
                }
            }
        }
        while (auto task = queue.pop()) {
            execute(*task);
        }
    } catch (...) {
        done.store(true, std::memory_order_release);
        for (auto& thread : threads) {
            thread.join();
        }
        throw;
    }
    done.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }

    StealReport report;
    report.pushed = pushed.load(std::memory_order_relaxed);
    report.retrieved = completed.load(std::memory_order_relaxed);
    report.sum = sum.load(std::memory_order_relaxed);
    const auto count = static_cast<std::uint64_t>(items);
    report.expected_sum = count * (count + 1) / 2;
    report.xor_value = xor_value.load(std::memory_order_relaxed);
    for (std::size_t id = 1; id <= items; ++id) {
        report.expected_xor ^= id;
    }
    report.steals = queue.successful_steals();
    report.aborts = queue.aborted_steals();
    report.attempts = queue.steal_attempts();
    report.unique = unique.load(std::memory_order_relaxed);
    report.duplicates = duplicates.load(std::memory_order_relaxed);
    report.thieves = thieves;
    report.correct = report.pushed == items && report.retrieved == items &&
                     report.unique == items && report.duplicates == 0 &&
                     report.sum == report.expected_sum &&
                     report.xor_value == report.expected_xor && queue.empty();
    return report;
}

SchedulerReport run_fib(std::uint32_t n, std::size_t threads,
                        SchedulerMode mode) {
    FibScheduler scheduler(n, threads, mode);
    return scheduler.run();
}

BenchmarkReport benchmark_fib(std::uint32_t n, std::size_t threads,
                              SchedulerMode mode) {
    SchedulerReport warmup = run_fib(n, threads, mode);
    if (!warmup.correct) {
        return {warmup.tasks, 0.0, 0.0, false, warmup.steals, threads, mode};
    }

    constexpr std::size_t kSamples = 5;
    std::vector<std::pair<double, SchedulerReport>> samples;
    samples.reserve(kSamples);
    for (std::size_t i = 0; i < kSamples; ++i) {
        const auto start = std::chrono::steady_clock::now();
        SchedulerReport scheduler = run_fib(n, threads, mode);
        const auto finish = std::chrono::steady_clock::now();
        const double seconds = std::chrono::duration<double>(finish - start).count();
        if (!scheduler.correct) {
            return {scheduler.tasks, seconds, 0.0, false, scheduler.steals,
                    threads, mode};
        }
        samples.emplace_back(seconds, std::move(scheduler));
    }
    std::sort(samples.begin(), samples.end(), [](const auto& left, const auto& right) {
        return left.first < right.first;
    });

    const auto& median = samples[kSamples / 2];
    BenchmarkReport report;
    report.tasks = median.second.tasks;
    report.seconds = median.first;
    report.tasks_per_sec = report.seconds > 0.0
                               ? static_cast<double>(report.tasks) / report.seconds
                               : 0.0;
    report.correct = true;
    report.steals = median.second.steals;
    report.threads = threads;
    report.mode = mode;
    return report;
}

template class WorkStealingDeque<int>;
template class WorkStealingDeque<std::size_t>;

}
