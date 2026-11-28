#pragma once

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace pp {

template <typename T>
class SPSCQueue {
public:
    explicit SPSCQueue(size_t requested_capacity)
        : capacity_(std::bit_ceil(std::max<size_t>(1, requested_capacity))),
          mask_(capacity_ - 1),
          buffer_(capacity_) {}

    size_t capacity() const noexcept { return capacity_; }

    bool try_push(const T& item) {
        const uint64_t current_tail = tail_.load(std::memory_order_relaxed);

        if (current_tail - cached_head_ >= capacity_) {
            cached_head_ = head_.load(std::memory_order_acquire);
            if (current_tail - cached_head_ >= capacity_) {
                return false;
            }
        }

        buffer_[current_tail & mask_] = item;

        tail_.store(current_tail + 1, std::memory_order_release);
        return true;
    }

    bool try_pop(T& item) {
        const uint64_t current_head = head_.load(std::memory_order_relaxed);

        if (current_head == cached_tail_) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (current_head == cached_tail_) {
                return false;
            }
        }

        item = buffer_[current_head & mask_];

        head_.store(current_head + 1, std::memory_order_release);
        return true;
    }

private:
    const size_t capacity_;
    const size_t mask_;
    std::vector<T> buffer_;

    alignas(64) std::atomic<uint64_t> tail_{0};
    alignas(64) uint64_t cached_head_{0};

    alignas(64) std::atomic<uint64_t> head_{0};
    alignas(64) uint64_t cached_tail_{0};
};

struct SpscResult {
    uint64_t popped{0};
    uint64_t sum{0};
    bool ordered{true};
    size_t capacity{0};
    double seconds{0.0};
};

struct SpscBenchResult {
    uint64_t items{0};
    double seconds{0.0};
    double items_per_sec{0.0};
};

SpscResult run_spsc(size_t capacity, uint64_t items);

SpscBenchResult bench_spsc(size_t capacity, uint64_t items);

}
