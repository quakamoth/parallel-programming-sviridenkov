#include "pp/bench.hpp"
#include "pp/lab02.hpp"

#include <chrono>
#include <cstdint>
#include <thread>
#include <vector>

namespace pp::lab02 {

namespace {

using Clock = std::chrono::steady_clock;

constexpr uint32_t kReaderWork = 64;

double seconds_since(Clock::time_point start) {
    return std::chrono::duration<double>(Clock::now() - start).count();
}

void raise_max(std::atomic<uint32_t>& target, uint32_t candidate) {
    uint32_t prev = target.load(std::memory_order_relaxed);
    while (candidate > prev &&
           !target.compare_exchange_weak(prev, candidate, std::memory_order_relaxed)) {
    }
}

template <typename Fn>
void run_workers(uint32_t count, Fn&& fn) {
    std::vector<std::jthread> workers;
    workers.reserve(count);
    for (uint32_t i = 0; i < count; ++i) {
        workers.emplace_back([&fn]() { fn(); });
    }
}

struct CounterState {
    std::atomic<uint64_t> value{0};
    std::atomic<uint32_t> inside{0};
    std::atomic<uint32_t> max_inside{0};

    void enter() {
        raise_max(max_inside, inside.fetch_add(1, std::memory_order_relaxed) + 1);
    }

    void leave() { inside.fetch_sub(1, std::memory_order_relaxed); }
};

template <typename Lock>
MutexResult measure_mutex(Lock& lock, uint32_t threads, uint64_t per_thread) {
    CounterState state;
    const auto start = Clock::now();
    run_workers(threads, [&] {
        for (uint64_t i = 0; i < per_thread; ++i) {
            LockGuard<Lock> guard(lock);
            state.enter();
            state.value.fetch_add(1, std::memory_order_relaxed);
            state.leave();
        }
    });
    return MutexResult{
        .total = state.value.load(std::memory_order_relaxed),
        .expected = static_cast<uint64_t>(threads) * per_thread,
        .max_inside = state.max_inside.load(std::memory_order_relaxed),
        .seconds = seconds_since(start),
    };
}

template <typename Lock>
BenchResult measure_bench(Lock& lock, uint32_t threads, uint64_t per_thread) {
    std::atomic<uint64_t> sink{0};
    const auto start = Clock::now();
    run_workers(threads, [&] {
        for (uint64_t i = 0; i < per_thread; ++i) {
            LockGuard<Lock> guard(lock);
            sink.fetch_add(1, std::memory_order_relaxed);
        }
    });
    const double seconds = seconds_since(start);
    const uint64_t ops = static_cast<uint64_t>(threads) * per_thread;
    return BenchResult{
        .ops = ops,
        .seconds = seconds,
        .ops_per_sec = seconds > 0.0 ? static_cast<double>(ops) / seconds : 0.0,
    };
}

template <typename Lock, typename Expect>
void check_exclusive_lock(Expect& expect, Lock& lock, const char* prefix) {
    expect(lock.try_lock(), (std::string(prefix) + ": свободный должен захватываться").c_str());
    expect(!lock.try_lock(), (std::string(prefix) + ": повторный захват должен провалиться").c_str());
    lock.unlock();
    expect(lock.try_lock(), (std::string(prefix) + ": после unlock снова захватывается").c_str());
    lock.unlock();
}

struct SharedData {
    int a{0};
    int b{1};
};

}  // namespace

MutexResult run_mutex(Impl impl, uint32_t threads, uint64_t per_thread) {
    if (impl == Impl::Spin) {
        SpinLock lock;
        return measure_mutex(lock, threads, per_thread);
    }
    if (impl == Impl::Std) {
        return run_mutex_baseline(threads, per_thread);
    }
    Mutex lock;
    return measure_mutex(lock, threads, per_thread);
}

TrylockResult run_trylock() {
    TrylockResult result;
    auto expect = [&result](bool condition, const char* name) {
        ++result.checks;
        if (!condition && result.ok) {
            result.ok = false;
            result.failed_at = name;
        }
    };

    SpinLock spin;
    check_exclusive_lock(expect, spin, "spin");

    Mutex mutex;
    check_exclusive_lock(expect, mutex, "mutex");
    {
        LockGuard<Mutex> guard(mutex);
        expect(!mutex.try_lock(), "guard: пока держим — try_lock проваливается");
    }
    expect(mutex.try_lock(), "guard: деструктор обязан освободить");
    mutex.unlock();

    RWLock rw;
    expect(rw.try_lock_read(), "rw: первый читатель проходит");
    expect(rw.try_lock_read(), "rw: второй читатель проходит параллельно");
    expect(!rw.try_lock_write(), "rw: писатель не проходит при читателях");
    rw.unlock_read();
    rw.unlock_read();
    expect(rw.try_lock_write(), "rw: писатель проходит, когда читателей нет");
    expect(!rw.try_lock_read(), "rw: читатель не проходит при писателе");
    rw.unlock_write();
    expect(rw.try_lock_write(), "rw: после unlock_write писатель снова проходит");
    rw.unlock_write();
    expect(rw.raw_state() == 0, "rw: после освобождения состояние свободно");

    {
        ReadGuard guard(rw);
        expect(!rw.try_lock_write(), "ReadGuard: писатель не проходит внутри читателя");
    }
    {
        WriteGuard guard(rw);
        expect(!rw.try_lock_read(), "WriteGuard: читатель не проходит внутри писателя");
    }
    return result;
}

RwResult run_rwlock(uint32_t readers, uint32_t writers, uint64_t per_thread) {
    RWLock lock;
    SharedData data;
    std::atomic<uint64_t> reads{0}, writes{0}, violations{0};
    std::atomic<uint32_t> active_r{0}, active_w{0}, max_r{0}, max_w{0};

    {
        std::vector<std::jthread> workers;
        workers.reserve(static_cast<size_t>(readers) + writers);
        for (uint32_t r = 0; r < readers; ++r) {
            workers.emplace_back([&] {
                for (uint64_t i = 0; i < per_thread; ++i) {
                    ReadGuard guard(lock);
                    raise_max(max_r, active_r.fetch_add(1, std::memory_order_relaxed) + 1);
                    if (data.a + 1 != data.b) {
                        violations.fetch_add(1, std::memory_order_relaxed);
                    }
                    reads.fetch_add(1, std::memory_order_relaxed);
                    for (uint32_t s = 0; s < kReaderWork; ++s) {
                        detail::cpu_relax();
                    }
                    active_r.fetch_sub(1, std::memory_order_relaxed);
                }
            });
        }
        for (uint32_t w = 0; w < writers; ++w) {
            workers.emplace_back([&] {
                for (uint64_t i = 0; i < per_thread; ++i) {
                    WriteGuard guard(lock);
                    raise_max(max_w, active_w.fetch_add(1, std::memory_order_relaxed) + 1);
                    ++data.a;
                    detail::cpu_relax();
                    data.b = data.a + 1;
                    writes.fetch_add(1, std::memory_order_relaxed);
                    active_w.fetch_sub(1, std::memory_order_relaxed);
                }
            });
        }
    }

    return RwResult{
        .reads = reads.load(std::memory_order_relaxed),
        .writes = writes.load(std::memory_order_relaxed),
        .expected_writes = static_cast<uint64_t>(writers) * per_thread,
        .max_readers = max_r.load(std::memory_order_relaxed),
        .max_writers = max_w.load(std::memory_order_relaxed),
        .violations = violations.load(std::memory_order_relaxed),
    };
}

RwParallelResult run_rw_parallel(uint32_t readers, uint32_t hold_us) {
    RWLock lock;
    std::atomic<uint32_t> active{0}, max_active{0};
    run_workers(readers, [&] {
        ReadGuard guard(lock);
        raise_max(max_active, active.fetch_add(1, std::memory_order_relaxed) + 1);
        const auto until = Clock::now() + std::chrono::microseconds(hold_us);
        while (Clock::now() < until) {
            detail::cpu_relax();
        }
        active.fetch_sub(1, std::memory_order_relaxed);
    });
    return RwParallelResult{.max_concurrent_readers = max_active.load(std::memory_order_relaxed)};
}

RwNoStarveResult run_rw_nostarve(uint32_t readers, uint32_t duration_ms) {
    RWLock lock;
    SharedData data;
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> acquisitions{0}, max_wait_ns{0};
    const auto start = Clock::now();

    {
        std::vector<std::jthread> reader_pool;
        reader_pool.reserve(readers);
        for (uint32_t r = 0; r < readers; ++r) {
            reader_pool.emplace_back([&] {
                while (!stop.load(std::memory_order_relaxed)) {
                    ReadGuard guard(lock);
                    (void)data.a;
                    (void)data.b;
                }
            });
        }

        std::jthread writer([&] {
            while (!stop.load(std::memory_order_relaxed)) {
                const auto before = Clock::now();
                WriteGuard guard(lock);
                const auto waited = static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - before).count());
                uint64_t prev = max_wait_ns.load(std::memory_order_relaxed);
                while (waited > prev &&
                       !max_wait_ns.compare_exchange_weak(prev, waited, std::memory_order_relaxed)) {
                }
                ++data.a;
                detail::cpu_relax();
                data.b = data.a + 1;
                acquisitions.fetch_add(1, std::memory_order_relaxed);
            }
        });

        std::this_thread::sleep_for(std::chrono::milliseconds(duration_ms));
        stop.store(true, std::memory_order_relaxed);
    }

    return RwNoStarveResult{
        .writer_acquisitions = acquisitions.load(std::memory_order_relaxed),
        .max_wait_ms = static_cast<double>(max_wait_ns.load(std::memory_order_relaxed)) / 1.0e6,
        .total_ms = seconds_since(start) * 1000.0,
    };
}

BenchResult run_bench(Impl impl, uint32_t threads, uint64_t per_thread) {
    if (impl == Impl::Spin) {
        SpinLock lock;
        return measure_bench(lock, threads, per_thread);
    }
    if (impl == Impl::Std) {
        return run_bench_baseline(threads, per_thread);
    }
    Mutex lock;
    return measure_bench(lock, threads, per_thread);
}

}  // namespace pp::lab02
