#include "pp/solution.hpp"

#include <limits>
#include <stdexcept>

namespace pp::lab06 {

namespace {

constexpr std::size_t kSingleEmpty = 0;
constexpr std::size_t kSingleFull = 1;
constexpr std::size_t kSingleWriting = 2;
constexpr std::size_t kSingleReading = 3;

std::intptr_t sequence_difference(std::size_t sequence, std::size_t position) noexcept {
    return static_cast<std::intptr_t>(sequence - position);
}

}

std::size_t round_capacity(std::size_t requested) {
    if (requested == 0) {
        throw std::invalid_argument("ёмкость должна быть больше нуля");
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

BoundedMpmcQueue::BoundedMpmcQueue(std::size_t requested)
    : mask_(round_capacity(requested) - 1),
      cells_(std::make_unique<Cell[]>(mask_ + 1)) {
    static_assert(std::atomic<std::size_t>::is_always_lock_free,
                  "очередь требует безблокирующих атомарных операций");
    for (std::size_t i = 0; i <= mask_; ++i) {
        cells_[i].sequence.store(i, std::memory_order_relaxed);
    }
}

bool BoundedMpmcQueue::try_push(std::uint64_t value) noexcept {
    if (mask_ == 0) {
        Cell& cell = cells_[0];
        std::size_t expected = kSingleEmpty;
        for (;;) {
            if (cell.sequence.compare_exchange_weak(
                    expected, kSingleWriting, std::memory_order_acquire,
                    std::memory_order_relaxed)) {
                cell.value = value;
                cell.sequence.store(kSingleFull, std::memory_order_release);
                return true;
            }
            if (expected != kSingleEmpty) {
                return false;
            }
        }
    }

    auto position = enqueue_.value.load(std::memory_order_relaxed);
    for (;;) {
        Cell& cell = cells_[position & mask_];
        const auto sequence = cell.sequence.load(std::memory_order_acquire);
        const auto difference = sequence_difference(sequence, position);
        if (difference == 0) {
            std::size_t expected = position;
            if (enqueue_.value.compare_exchange_weak(
                    expected, position + 1, std::memory_order_relaxed,
                    std::memory_order_relaxed)) {
                cell.value = value;
                cell.sequence.store(position + 1, std::memory_order_release);
                return true;
            }
            position = expected;
        } else if (difference < 0) {
            return false;
        } else {
            position = enqueue_.value.load(std::memory_order_relaxed);
        }
    }
}

bool BoundedMpmcQueue::try_pop(std::uint64_t& value) noexcept {
    if (mask_ == 0) {
        Cell& cell = cells_[0];
        std::size_t expected = kSingleFull;
        for (;;) {
            if (cell.sequence.compare_exchange_weak(
                    expected, kSingleReading, std::memory_order_acquire,
                    std::memory_order_relaxed)) {
                value = cell.value;
                cell.sequence.store(kSingleEmpty, std::memory_order_release);
                return true;
            }
            if (expected != kSingleFull) {
                return false;
            }
        }
    }

    auto position = dequeue_.value.load(std::memory_order_relaxed);
    for (;;) {
        Cell& cell = cells_[position & mask_];
        const auto sequence = cell.sequence.load(std::memory_order_acquire);
        const auto difference = sequence_difference(sequence, position + 1);
        if (difference == 0) {
            std::size_t expected = position;
            if (dequeue_.value.compare_exchange_weak(
                    expected, position + 1, std::memory_order_relaxed,
                    std::memory_order_relaxed)) {
                value = cell.value;
                cell.sequence.store(position + mask_ + 1, std::memory_order_release);
                return true;
            }
            position = expected;
        } else if (difference < 0) {
            return false;
        } else {
            position = dequeue_.value.load(std::memory_order_relaxed);
        }
    }
}

}
