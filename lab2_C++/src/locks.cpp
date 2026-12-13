#include "pp/lab02.hpp"

#include <algorithm>
#include <cstdint>
#include <thread>

namespace pp::lab02 {

namespace {

constexpr uint32_t kMaxBackoff = 1024;

constexpr uint32_t kSpinBeforePark = 64;

inline uint32_t xorshift32(uint32_t& state) {
    uint32_t x = state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    return state = x;
}

inline uint32_t jitter(uint32_t backoff) {
    // Разносим начальный seed между потоками, чтобы при одновременном старте
    // они не крутили одну и ту же последовательность задержек.
    static std::atomic<uint32_t> next_seed{0x9E3779B9u};
    thread_local uint32_t seed =
        next_seed.fetch_add(0x6D2B79F5u, std::memory_order_relaxed) | 1u;
    return xorshift32(seed) % backoff;
}

}

void SpinLock::lock() {
    if (!locked_.exchange(true, std::memory_order_acquire)) {
        return;
    }

    uint32_t backoff = 1;
    for (;;) {
        while (locked_.load(std::memory_order_relaxed)) {
            detail::cpu_relax();
            const uint32_t spins = backoff + jitter(backoff);
            for (uint32_t i = 0; i < spins; ++i) {
                detail::cpu_relax();
            }
            backoff = std::min(backoff * 2, kMaxBackoff);
        }
        if (!locked_.exchange(true, std::memory_order_acquire)) {
            return;
        }
    }
}

bool SpinLock::try_lock() {
    return !locked_.exchange(true, std::memory_order_acquire);
}

void SpinLock::unlock() {
    locked_.store(false, std::memory_order_release);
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
                state_.store(2, std::memory_order_relaxed);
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

bool RWLock::try_lock_read() {
    if (pending_writers_.load(std::memory_order_seq_cst) != 0) {
        return false;
    }

    uint32_t current = state_.load(std::memory_order_acquire);
    for (;;) {
        if ((current & kWriterBit) != 0) {
            return false;
        }
        if ((current & kReaderMask) == kReaderMask) {
            return false;
        }
        if (state_.compare_exchange_weak(current, current + 1, std::memory_order_acquire,
                                         std::memory_order_relaxed)) {
            return true;
        }
    }
}

void RWLock::lock_read() {
    uint32_t spins = 0;
    for (;;) {
        if (try_lock_read()) {
            return;
        }
        const uint32_t snapshot = state_.load(std::memory_order_seq_cst);
        if ((snapshot & kWriterBit) != 0) {
            reader_parks_.fetch_add(1, std::memory_order_relaxed);
            state_.wait(snapshot, std::memory_order_seq_cst);
            spins = 0;
        } else {
            if (spins < kSpinBeforePark) {
                ++spins;
                detail::cpu_relax();
            } else {
                std::this_thread::yield();
            }
        }
    }
}

void RWLock::unlock_read() {
    const uint32_t prev = state_.fetch_sub(1, std::memory_order_seq_cst);

    const bool last_reader = (prev & kReaderMask) == 1;
    if (last_reader && pending_writers_.load(std::memory_order_seq_cst) != 0) {
        state_.notify_all();
    }
}

bool RWLock::try_lock_write() {
    uint32_t expected = 0;
    return state_.compare_exchange_strong(expected, kWriterBit, std::memory_order_acquire,
                                          std::memory_order_relaxed);
}

void RWLock::lock_write() {
    pending_writers_.fetch_add(1, std::memory_order_seq_cst);

    for (;;) {
        uint32_t snapshot = state_.load(std::memory_order_seq_cst);
        if (snapshot == 0) {
            if (state_.compare_exchange_weak(snapshot, kWriterBit, std::memory_order_seq_cst,
                                             std::memory_order_seq_cst)) {
                break;
            }
            continue;
        }
        writer_parks_.fetch_add(1, std::memory_order_relaxed);
        state_.wait(snapshot, std::memory_order_seq_cst);
    }

    pending_writers_.fetch_sub(1, std::memory_order_seq_cst);
}

void RWLock::unlock_write() {
    state_.store(0, std::memory_order_seq_cst);
    state_.notify_all();
}

}
