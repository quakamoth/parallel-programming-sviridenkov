#pragma once

#include "pp/relax.hpp"

#include <atomic>
#include <cstdint>

namespace pp::lab03 {

class Mutex {
public:
    void lock();
    bool try_lock();
    void unlock();

    uint64_t park_count() const { return park_count_.load(std::memory_order_relaxed); }

private:
    void lock_contended();
    bool spin_before_park();

    std::atomic<uint32_t> state_{0};
    std::atomic<uint32_t> sleepers_{0};
    std::atomic<uint32_t> wake_seq_{0};
    std::atomic<uint64_t> park_count_{0};
};

class MutexGuard {
public:
    explicit MutexGuard(Mutex& mutex) : mutex_(mutex) { mutex_.lock(); }
    ~MutexGuard() {
        if (owns_) {
            mutex_.unlock();
        }
    }

    MutexGuard(const MutexGuard&) = delete;
    MutexGuard& operator=(const MutexGuard&) = delete;

    void unlock() {
        mutex_.unlock();
        owns_ = false;
    }

    void lock() {
        mutex_.lock();
        owns_ = true;
    }

private:
    Mutex& mutex_;
    bool owns_{true};
};

}
