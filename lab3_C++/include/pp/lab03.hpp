#pragma once

#include "pp/mutex.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

namespace pp::lab03 {

class CondVar {
public:
    void wait(MutexGuard& guard);

    template <typename Predicate>
    void wait(MutexGuard& guard, Predicate predicate) {
        while (!predicate()) {
            wait(guard);
        }
    }

    void notify_one();
    void notify_all();

    uint64_t notifications() const { return notifications_.load(std::memory_order_relaxed); }
    uint32_t waiters() const { return waiters_.load(std::memory_order_relaxed); }
    uint64_t generation() const { return generation_.load(std::memory_order_acquire); }

private:
    struct Waiter {
        explicit Waiter(uint64_t initial_generation) : generation(initial_generation) {}
        std::atomic<uint64_t> generation;
    };

    std::atomic<uint32_t> waiters_{0};
    std::atomic<uint64_t> notifications_{0};
    std::atomic<uint64_t> generation_{0};
    Mutex queue_mutex_;
    std::vector<std::shared_ptr<Waiter>> queue_;
};

class Semaphore {
public:
    explicit Semaphore(uint32_t permits);

    void acquire();
    bool try_acquire();
    void release(uint32_t n = 1);

    uint32_t available() const { return permits_.load(std::memory_order_relaxed); }

private:
    std::atomic<uint32_t> permits_;
    std::atomic<uint32_t> waiters_{0};
};

class Barrier {
public:
    explicit Barrier(uint32_t parties);

    bool arrive_and_wait();

    uint32_t parties() const { return parties_; }
    uint32_t generation() const { return generation_.load(std::memory_order_acquire); }

private:
    const uint32_t parties_;
    std::atomic<uint32_t> arrived_{0};
    std::atomic<uint32_t> generation_{0};
    Mutex phase_mutex_;
};

class Latch {
public:
    explicit Latch(uint32_t count);

    void count_down(uint32_t n = 1);
    void wait();
    bool try_wait() const;
    void arrive_and_wait(uint32_t n = 1) {
        count_down(n);
        wait();
    }

    uint32_t remaining() const { return remaining_.load(std::memory_order_relaxed); }

    uint64_t premature_wakeups() const { return premature_.load(std::memory_order_relaxed); }

private:
    std::atomic<uint32_t> remaining_;
    std::atomic<uint64_t> premature_{0};
};

template <typename T>
class BoundedQueue {
public:
    explicit BoundedQueue(size_t capacity)
        : buffer_(capacity == 0 ? 1 : capacity), capacity_(buffer_.size()) {}

    bool push(T value) {
        {
            MutexGuard guard(mutex_);
            not_full_.wait(guard, [this]() { return size_ < capacity_ || closed_; });
            if (closed_) {
                return false;
            }
            buffer_[tail_] = std::move(value);
            tail_ = (tail_ + 1) % capacity_;
            ++size_;
        }
        not_empty_.notify_one();
        return true;
    }

    bool pop(T& value) {
        {
            MutexGuard guard(mutex_);
            not_empty_.wait(guard, [this]() { return size_ > 0 || closed_; });
            if (size_ == 0) {
                return false;
            }
            value = std::move(buffer_[head_]);
            head_ = (head_ + 1) % capacity_;
            --size_;
        }
        not_full_.notify_one();
        return true;
    }

    void close() {
        {
            MutexGuard guard(mutex_);
            closed_ = true;
        }
        not_empty_.notify_all();
        not_full_.notify_all();
    }

    void notify_spuriously() {
        not_empty_.notify_all();
        not_full_.notify_all();
    }

    size_t capacity() const { return capacity_; }

    uint64_t notifications() const {
        return not_empty_.notifications() + not_full_.notifications();
    }

    size_t size() const {
        MutexGuard guard(mutex_);
        return size_;
    }

private:
    std::vector<T> buffer_;
    size_t capacity_;
    size_t head_{0};
    size_t tail_{0};
    size_t size_{0};
    bool closed_{false};

    mutable Mutex mutex_;
    CondVar not_empty_;
    CondVar not_full_;
};

struct SemaphoreResult {
    uint64_t total{0};
    uint64_t expected{0};
    uint32_t max_inside{0};
    uint32_t permits{0};
};

struct QueueResult {
    uint64_t produced{0};
    uint64_t consumed{0};
    uint64_t sum{0};
    uint64_t expected_sum{0};
};

struct BarrierResult {
    uint64_t leaders{0};
    uint64_t violations{0};
    uint64_t rounds{0};
    uint32_t threads{0};
    uint64_t expected_leaders{0};
};

struct LatchResult {
    uint32_t threads{0};
    uint64_t completed{0};
    uint64_t premature{0};
};

struct StormResult {
    uint64_t consumed{0};
    uint64_t expected{0};
    uint64_t notifications{0};
};

SemaphoreResult run_semaphore(uint32_t threads, uint32_t permits, uint64_t per_thread);
QueueResult run_queue(uint32_t producers, uint32_t consumers, uint64_t items, size_t capacity);
BarrierResult run_barrier(uint32_t threads, uint64_t rounds);
LatchResult run_latch(uint32_t threads);
StormResult run_notify_storm(uint32_t consumers, uint64_t items);

}
