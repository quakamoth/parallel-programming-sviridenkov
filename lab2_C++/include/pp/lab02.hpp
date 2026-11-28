#pragma once

#include "pp/relax.hpp"

#include <atomic>
#include <cstdint>
#include <string>

namespace pp::lab02 {

class SpinLock {
public:
    void lock();
    bool try_lock();
    void unlock();

private:
    std::atomic<bool> locked_{false};
};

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

class RWLock {
public:
    void lock_read();
    bool try_lock_read();
    void unlock_read();

    void lock_write();
    bool try_lock_write();
    void unlock_write();

    uint64_t reader_park_count() const { return reader_parks_.load(std::memory_order_relaxed); }
    uint64_t writer_park_count() const { return writer_parks_.load(std::memory_order_relaxed); }

    uint32_t raw_state() const { return state_.load(std::memory_order_relaxed); }

private:
    static constexpr uint32_t kWriterBit = 0x8000'0000u;
    static constexpr uint32_t kReaderMask = 0x7FFF'FFFFu;

    std::atomic<uint32_t> state_{0};
    std::atomic<uint32_t> pending_writers_{0};
    std::atomic<uint64_t> reader_parks_{0};
    std::atomic<uint64_t> writer_parks_{0};
};

template <typename Lock>
class LockGuard {
public:
    explicit LockGuard(Lock& lock) : lock_(lock) { lock_.lock(); }
    ~LockGuard() { lock_.unlock(); }

    LockGuard(const LockGuard&) = delete;
    LockGuard& operator=(const LockGuard&) = delete;

private:
    Lock& lock_;
};

class ReadGuard {
public:
    explicit ReadGuard(RWLock& lock) : lock_(lock) { lock_.lock_read(); }
    ~ReadGuard() { lock_.unlock_read(); }

    ReadGuard(const ReadGuard&) = delete;
    ReadGuard& operator=(const ReadGuard&) = delete;

private:
    RWLock& lock_;
};

class WriteGuard {
public:
    explicit WriteGuard(RWLock& lock) : lock_(lock) { lock_.lock_write(); }
    ~WriteGuard() { lock_.unlock_write(); }

    WriteGuard(const WriteGuard&) = delete;
    WriteGuard& operator=(const WriteGuard&) = delete;

private:
    RWLock& lock_;
};

enum class Impl { Mutex, Spin, Std };

struct MutexResult {
    uint64_t total{0};
    uint64_t expected{0};
    uint32_t max_inside{1};
    double seconds{0.0};
};

struct TrylockResult {
    bool ok{true};
    uint32_t checks{0};
    std::string failed_at;
};

struct RwResult {
    uint64_t reads{0};
    uint64_t writes{0};
    uint64_t expected_writes{0};
    uint32_t max_readers{0};
    uint32_t max_writers{0};
    uint64_t violations{0};
};

struct RwParallelResult {
    uint32_t max_concurrent_readers{0};
};

struct RwNoStarveResult {
    uint64_t writer_acquisitions{0};
    double max_wait_ms{0.0};
    double total_ms{0.0};
};

MutexResult run_mutex(Impl impl, uint32_t threads, uint64_t per_thread);

MutexResult run_mutex_baseline(uint32_t threads, uint64_t per_thread);

TrylockResult run_trylock();

RwResult run_rwlock(uint32_t readers, uint32_t writers, uint64_t per_thread);

RwParallelResult run_rw_parallel(uint32_t readers, uint32_t hold_us);

RwNoStarveResult run_rw_nostarve(uint32_t readers, uint32_t duration_ms);

}
