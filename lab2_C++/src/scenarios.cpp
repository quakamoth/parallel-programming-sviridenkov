#include "pp/bench.hpp"
#include "pp/lab02.hpp"

#include <chrono>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

namespace pp::lab02 {

namespace {

using Clock = std::chrono::steady_clock;

constexpr uint32_t kReaderWork = 64;

double seconds_since(Clock::time_point start) {
    const std::chrono::duration<double> elapsed = Clock::now() - start;
    return elapsed.count();
}

void raise_max(std::atomic<uint32_t>& target, uint32_t candidate) {
    uint32_t previous = target.load(std::memory_order_relaxed);
    while (candidate > previous &&
           !target.compare_exchange_weak(previous, candidate, std::memory_order_relaxed)) {
    }
}

struct CounterState {
    std::atomic<uint64_t> value{0};
    std::atomic<uint32_t> inside{0};
    std::atomic<uint32_t> max_inside{1};

    void enter() {
        const uint32_t now = inside.fetch_add(1, std::memory_order_relaxed) + 1;
        raise_max(max_inside, now);
    }

    void leave() { inside.fetch_sub(1, std::memory_order_relaxed); }
};

template <typename Lock>
MutexResult measure_mutex(Lock& lock, uint32_t threads, uint64_t per_thread) {
    CounterState state;
    const auto start = Clock::now();

    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (uint32_t t = 0; t < threads; ++t) {
        workers.emplace_back([&lock, &state, per_thread]() {
            for (uint64_t i = 0; i < per_thread; ++i) {
                LockGuard<Lock> guard(lock);
                state.enter();
                state.value.fetch_add(1, std::memory_order_relaxed);
                state.leave();
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }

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

    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (uint32_t t = 0; t < threads; ++t) {
        workers.emplace_back([&lock, &sink, per_thread]() {
            for (uint64_t i = 0; i < per_thread; ++i) {
                LockGuard<Lock> guard(lock);
                sink.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }

    const double seconds = seconds_since(start);
    const uint64_t ops = static_cast<uint64_t>(threads) * per_thread;
    return BenchResult{
        .ops = ops,
        .seconds = seconds,
        .ops_per_sec = seconds > 0.0 ? static_cast<double>(ops) / seconds : 0.0,
    };
}

struct SharedData {
    int a{0};
    int b{1};
};

struct RwStats {
    std::atomic<uint64_t> reads{0};
    std::atomic<uint64_t> writes{0};
    std::atomic<uint64_t> violations{0};
    std::atomic<uint32_t> active_readers{0};
    std::atomic<uint32_t> active_writers{0};
    std::atomic<uint32_t> max_readers{0};
    std::atomic<uint32_t> max_writers{0};
};

}

MutexResult run_mutex(Impl impl, uint32_t threads, uint64_t per_thread) {
    switch (impl) {
        case Impl::Spin: {
            SpinLock lock;
            return measure_mutex(lock, threads, per_thread);
        }
        case Impl::Std:
            return run_mutex_baseline(threads, per_thread);
        case Impl::Mutex:
        default: {
            Mutex lock;
            return measure_mutex(lock, threads, per_thread);
        }
    }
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
    expect(spin.try_lock(), "spin: свободный должен захватываться");
    expect(!spin.try_lock(), "spin: повторный захват должен провалиться");
    spin.unlock();
    expect(spin.try_lock(), "spin: после unlock снова захватывается");
    spin.unlock();

    Mutex mutex;
    expect(mutex.try_lock(), "mutex: свободный должен захватываться");
    expect(!mutex.try_lock(), "mutex: повторный захват должен провалиться");
    mutex.unlock();
    expect(mutex.try_lock(), "mutex: после unlock снова захватывается");
    mutex.unlock();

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
    RwStats stats;

    const auto start = Clock::now();
    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(readers) + writers);

    for (uint32_t r = 0; r < readers; ++r) {
        workers.emplace_back([&lock, &data, &stats, per_thread]() {
            for (uint64_t i = 0; i < per_thread; ++i) {
                ReadGuard guard(lock);
                const uint32_t now = stats.active_readers.fetch_add(1, std::memory_order_relaxed) + 1;
                raise_max(stats.max_readers, now);

                if (data.a + 1 != data.b) {
                    stats.violations.fetch_add(1, std::memory_order_relaxed);
                }
                stats.reads.fetch_add(1, std::memory_order_relaxed);

                for (uint32_t spin = 0; spin < kReaderWork; ++spin) {
                    detail::cpu_relax();
                }

                stats.active_readers.fetch_sub(1, std::memory_order_relaxed);
            }
        });
    }

    for (uint32_t w = 0; w < writers; ++w) {
        workers.emplace_back([&lock, &data, &stats, per_thread]() {
            for (uint64_t i = 0; i < per_thread; ++i) {
                WriteGuard guard(lock);
                const uint32_t now = stats.active_writers.fetch_add(1, std::memory_order_relaxed) + 1;
                raise_max(stats.max_writers, now);

                ++data.a;
                detail::cpu_relax();
                data.b = data.a + 1;

                stats.writes.fetch_add(1, std::memory_order_relaxed);
                stats.active_writers.fetch_sub(1, std::memory_order_relaxed);
            }
        });
    }

    for (auto& worker : workers) {
        worker.join();
    }
    (void)start;

    return RwResult{
        .reads = stats.reads.load(std::memory_order_relaxed),
        .writes = stats.writes.load(std::memory_order_relaxed),
        .expected_writes = static_cast<uint64_t>(writers) * per_thread,
        .max_readers = stats.max_readers.load(std::memory_order_relaxed),
        .max_writers = stats.max_writers.load(std::memory_order_relaxed),
        .violations = stats.violations.load(std::memory_order_relaxed),
    };
}

RwParallelResult run_rw_parallel(uint32_t readers, uint32_t hold_us) {
    RWLock lock;
    std::atomic<uint32_t> active{0};
    std::atomic<uint32_t> max_active{0};

    std::vector<std::thread> workers;
    workers.reserve(readers);
    for (uint32_t r = 0; r < readers; ++r) {
        workers.emplace_back([&lock, &active, &max_active, hold_us]() {
            ReadGuard guard(lock);
            raise_max(max_active, active.fetch_add(1, std::memory_order_relaxed) + 1);

            const auto until = Clock::now() + std::chrono::microseconds(hold_us);
            while (Clock::now() < until) {
                detail::cpu_relax();
            }

            active.fetch_sub(1, std::memory_order_relaxed);
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }

    return RwParallelResult{.max_concurrent_readers = max_active.load(std::memory_order_relaxed)};
}

RwNoStarveResult run_rw_nostarve(uint32_t readers, uint32_t duration_ms) {
    RWLock lock;
    SharedData data;
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> acquisitions{0};
    std::atomic<uint64_t> max_wait_ns{0};

    const auto start = Clock::now();

    std::vector<std::thread> reader_pool;
    reader_pool.reserve(readers);
    for (uint32_t r = 0; r < readers; ++r) {
        reader_pool.emplace_back([&lock, &data, &stop]() {
            while (!stop.load(std::memory_order_relaxed)) {
                ReadGuard guard(lock);
                (void)data.a;
                (void)data.b;
            }
        });
    }

    std::thread writer([&lock, &data, &stop, &acquisitions, &max_wait_ns]() {
        while (!stop.load(std::memory_order_relaxed)) {
            const auto before = Clock::now();
            {
                WriteGuard guard(lock);
                const auto waited = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                        Clock::now() - before)
                                        .count();
                const uint64_t waited_ns = static_cast<uint64_t>(waited);
                uint64_t previous = max_wait_ns.load(std::memory_order_relaxed);
                while (waited_ns > previous &&
                       !max_wait_ns.compare_exchange_weak(previous, waited_ns,
                                                          std::memory_order_relaxed)) {
                }

                ++data.a;
                detail::cpu_relax();
                data.b = data.a + 1;

                acquisitions.fetch_add(1, std::memory_order_relaxed);
            }
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(duration_ms));
    stop.store(true, std::memory_order_relaxed);
    writer.join();
    for (auto& reader : reader_pool) {
        reader.join();
    }

    const double total_ms = seconds_since(start) * 1000.0;
    return RwNoStarveResult{
        .writer_acquisitions = acquisitions.load(std::memory_order_relaxed),
        .max_wait_ms = static_cast<double>(max_wait_ns.load(std::memory_order_relaxed)) / 1.0e6,
        .total_ms = total_ms,
    };
}

BenchResult run_bench(Impl impl, uint32_t threads, uint64_t per_thread) {
    switch (impl) {
        case Impl::Spin: {
            SpinLock lock;
            return measure_bench(lock, threads, per_thread);
        }
        case Impl::Std:
            return run_bench_baseline(threads, per_thread);
        case Impl::Mutex:
        default: {
            Mutex lock;
            return measure_bench(lock, threads, per_thread);
        }
    }
}

}
