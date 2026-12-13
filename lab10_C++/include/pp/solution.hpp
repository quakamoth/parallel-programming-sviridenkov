#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <type_traits>
#include <vector>

namespace pp {

class SpinLock {
public:
    void lock();
    void unlock() noexcept { locked_.store(false, std::memory_order_release); }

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

enum class StealStatus { Success, Empty, Abort };

template <typename T>
struct StealResult {
    StealStatus status{StealStatus::Empty};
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
    std::size_t growth_count() const { return rings_.size() - 1; }
    std::size_t retained_buffers() const { return rings_.size(); }
    std::size_t successful_steals() const { return steals_.load(std::memory_order_relaxed); }
    std::size_t empty_steals() const { return empty_steals_.load(std::memory_order_relaxed); }
    std::size_t aborted_steals() const { return aborted_steals_.load(std::memory_order_relaxed); }
    std::size_t steal_attempts() const { return attempts_.load(std::memory_order_relaxed); }

private:
    struct Ring {
        explicit Ring(std::size_t cap);
        std::unique_ptr<std::atomic<T>[]> slots;
        std::size_t mask;
    };

    Ring* ensure_space(std::size_t bottom, std::size_t top, std::size_t need);
    void grow(std::size_t bottom, std::size_t need);

    alignas(64) std::atomic<std::size_t> top_{0};
    alignas(64) std::atomic<std::size_t> bottom_{0};
    alignas(64) std::atomic<std::size_t> readers_{0};
    std::atomic<bool> growing_{false};
    std::atomic<Ring*> active_{nullptr};

    alignas(64) std::atomic<std::size_t> attempts_{0};
    std::atomic<std::size_t> steals_{0};
    std::atomic<std::size_t> empty_steals_{0};
    std::atomic<std::size_t> aborted_steals_{0};

    // Старые буферы удерживаются до разрушения дека, чтобы вор при steal() не читал освобождённое.
    std::vector<std::unique_ptr<Ring>> rings_;
};

enum class SchedulerMode { WorkStealing, Shared };

struct DequeCheck {
    bool lifo{false};
    bool empty_pop_null{false};
    bool grew{false};
    std::size_t popped{0};
    std::size_t initial_capacity{0};
    std::size_t final_capacity{0};
    std::size_t retained_buffers{0};
};

struct StealCheck {
    std::size_t pushed{0};
    std::size_t retrieved{0};
    std::uint64_t sum{0};
    std::uint64_t expected_sum{0};
    std::uint64_t xor_value{0};
    std::uint64_t expected_xor{0};
    std::size_t steals{0};
    std::size_t aborts{0};
    std::size_t attempts{0};
    std::size_t unique{0};
    std::size_t duplicates{0};
    std::size_t thieves{0};
    bool correct{false};
};

struct FibResult {
    std::uint64_t result{0};
    std::uint64_t expected{0};
    std::uint64_t tasks{0};
    std::uint64_t expected_tasks{0};
    std::uint64_t steals{0};
    std::uint64_t aborts{0};
    std::uint64_t attempts{0};
    std::uint64_t pending{0};
    std::size_t max_per_worker{0};
    std::size_t min_per_worker{0};
    std::size_t threads{0};
    std::vector<std::uint64_t> per_worker;
    SchedulerMode mode{SchedulerMode::WorkStealing};
    bool correct{false};
};

struct FibBench {
    std::uint64_t tasks{0};
    double seconds{0.0};
    double tasks_per_sec{0.0};
    bool correct{false};
    std::uint64_t steals{0};
    std::size_t threads{0};
    SchedulerMode mode{SchedulerMode::WorkStealing};
};

std::uint64_t fib_seq(std::uint32_t n);
std::uint64_t fib_task_count(std::uint32_t n);

DequeCheck check_deque(std::size_t operations);
StealCheck check_steal(std::size_t thieves, std::size_t items);
FibResult run_fib(std::uint32_t n, std::size_t threads, SchedulerMode mode = SchedulerMode::WorkStealing);
FibBench bench_fib(std::uint32_t n, std::size_t threads, SchedulerMode mode = SchedulerMode::WorkStealing);

}  // namespace pp
