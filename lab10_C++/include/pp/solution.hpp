#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

namespace pp {

class SpinLock {
public:
    void lock();
    void unlock() noexcept;

private:
    alignas(64) std::atomic<bool> locked_{false};
};

class SpinLockGuard {
public:
    explicit SpinLockGuard(SpinLock& lock) : lock_(lock) { lock_.lock(); }
    SpinLockGuard(const SpinLockGuard&) = delete;
    SpinLockGuard& operator=(const SpinLockGuard&) = delete;
    ~SpinLockGuard() { lock_.unlock(); }

private:
    SpinLock& lock_;
};

enum class StealStatus {
    Success,
    Empty,
    Abort,
};

template <typename T>
struct StealResult {
    StealStatus status;
    std::optional<T> value;
};

template <typename T>
class WorkStealingDeque {
public:
    static_assert(std::is_trivially_copyable_v<T>);
    static_assert(std::is_default_constructible_v<T>);
    static_assert(std::atomic<T>::is_always_lock_free);
    explicit WorkStealingDeque(std::size_t initial_capacity = 16);

    void push(T value);
    void push_pair(T first, T second);
    std::optional<T> pop();
    StealResult<T> steal();

    bool empty() const;
    std::size_t size() const;
    std::size_t capacity() const;
    std::size_t growth_count() const;
    std::size_t retained_buffers() const;
    std::size_t successful_steals() const;
    std::size_t empty_steals() const;
    std::size_t aborted_steals() const;
    std::size_t steal_attempts() const;

private:
    struct Slot {
        std::atomic<T> value{};
    };

    struct Ring {
        explicit Ring(std::size_t capacity);
        std::unique_ptr<Slot[]> slots;
        std::size_t mask;
    };

    void grow(std::size_t bottom, std::size_t top, std::size_t additional);

    alignas(64) std::atomic<std::size_t> top_{0};
    alignas(64) std::atomic<std::size_t> bottom_{0};

    alignas(64) std::atomic<std::size_t> readers_{0};
    alignas(64) std::atomic<bool> growing_{false};
    alignas(64) std::atomic<Ring*> active_{nullptr};

    alignas(64) std::atomic<std::size_t> attempts_{0};
    alignas(64) std::atomic<std::size_t> steals_{0};
    alignas(64) std::atomic<std::size_t> empty_steals_{0};
    alignas(64) std::atomic<std::size_t> aborted_steals_{0};

    std::vector<std::unique_ptr<Ring>> rings_;
};

enum class SchedulerMode {
    WorkStealing,
    Shared,
};

struct DequeReport {
    bool lifo = false;
    bool empty_pop_null = false;
    bool grew = false;
    std::size_t popped = 0;
    std::size_t initial_capacity = 0;
    std::size_t final_capacity = 0;
    std::size_t retained_buffers = 0;
    std::string json() const;
};

struct StealReport {
    std::size_t pushed = 0;
    std::size_t retrieved = 0;
    std::uint64_t sum = 0;
    std::uint64_t expected_sum = 0;
    std::uint64_t xor_value = 0;
    std::uint64_t expected_xor = 0;
    std::size_t steals = 0;
    std::size_t aborts = 0;
    std::size_t attempts = 0;
    std::size_t unique = 0;
    std::size_t duplicates = 0;
    std::size_t thieves = 0;
    bool correct = false;
    std::string json() const;
};

struct SchedulerReport {
    std::uint64_t result = 0;
    std::uint64_t expected = 0;
    std::uint64_t tasks = 0;
    std::uint64_t expected_tasks = 0;
    std::uint64_t steals = 0;
    std::uint64_t aborts = 0;
    std::uint64_t attempts = 0;
    std::uint64_t pending = 0;
    std::size_t max_per_worker = 0;
    std::size_t min_per_worker = 0;
    std::size_t threads = 0;
    std::vector<std::uint64_t> per_worker;
    SchedulerMode mode = SchedulerMode::WorkStealing;
    bool correct = false;
    std::string json() const;
};

struct BenchmarkReport {
    std::uint64_t tasks = 0;
    double seconds = 0.0;
    double tasks_per_sec = 0.0;
    bool correct = false;
    std::uint64_t steals = 0;
    std::size_t threads = 0;
    SchedulerMode mode = SchedulerMode::WorkStealing;
    std::string json() const;
};

std::uint64_t fibonacci_sequential(std::uint32_t n);
std::uint64_t fibonacci_expected(std::uint32_t n);
std::uint64_t fibonacci_task_count(std::uint32_t n);

DequeReport run_deque(std::size_t operations);
StealReport run_steal(std::size_t thieves, std::size_t items);
SchedulerReport run_fib(std::uint32_t n, std::size_t threads,
                        SchedulerMode mode = SchedulerMode::WorkStealing);
BenchmarkReport benchmark_fib(
    std::uint32_t n, std::size_t threads,
    SchedulerMode mode = SchedulerMode::WorkStealing);

}
