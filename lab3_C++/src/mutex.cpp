#include "pp/mutex.hpp"

#include <algorithm>
#include <cstdint>

namespace pp::lab03 {

namespace {

constexpr uint32_t kSpinBeforePark = 64;

}

void Mutex::lock() {
    uint32_t expected = 0;
    if (state_.compare_exchange_strong(expected, 1, std::memory_order_acquire,
                                       std::memory_order_relaxed)) {
        return;
    }
    lock_contended();
}

bool Mutex::spin_before_park() {
    for (uint32_t i = 0; i < kSpinBeforePark; ++i) {
        if (state_.load(std::memory_order_relaxed) == 0) {
            uint32_t expected = 0;
            if (state_.compare_exchange_weak(expected, 1, std::memory_order_acquire,
                                             std::memory_order_relaxed)) {
                if (sleepers_.load(std::memory_order_seq_cst) == 0) {
                    return true;
                }
                state_.store(2, std::memory_order_seq_cst);
                return true;
            }
        }
        detail::cpu_relax();
    }
    return false;
}

void Mutex::lock_contended() {
    if (spin_before_park()) {
        return;
    }

    for (;;) {
        sleepers_.fetch_add(1, std::memory_order_seq_cst);
        const uint32_t seen = wake_seq_.load(std::memory_order_seq_cst);

        uint32_t expected = 0;
        if (state_.compare_exchange_strong(expected, 2, std::memory_order_seq_cst,
                                           std::memory_order_seq_cst)) {
            sleepers_.fetch_sub(1, std::memory_order_seq_cst);
            return;
        }

        park_count_.fetch_add(1, std::memory_order_relaxed);
        wake_seq_.wait(seen, std::memory_order_seq_cst);
        sleepers_.fetch_sub(1, std::memory_order_seq_cst);
    }
}

bool Mutex::try_lock() {
    uint32_t expected = 0;
    return state_.compare_exchange_strong(expected, 1, std::memory_order_acquire,
                                          std::memory_order_relaxed);
}

void Mutex::unlock() {
    state_.store(0, std::memory_order_seq_cst);

    if (sleepers_.load(std::memory_order_seq_cst) == 0) {
        return;
    }

    wake_seq_.fetch_add(1, std::memory_order_seq_cst);
    wake_seq_.notify_one();
}

}
