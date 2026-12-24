#include "pp/bench.hpp"
#include "pp/lab03.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>
#include <vector>

namespace pp::lab03 {

namespace {

using Clock = std::chrono::steady_clock;

void raise_max(std::atomic<uint32_t>& target, uint32_t candidate) {
    uint32_t prev = target.load(std::memory_order_relaxed);
    while (candidate > prev &&
           !target.compare_exchange_weak(prev, candidate, std::memory_order_relaxed)) {
    }
}

template <bool TrackSum>
QueueResult run_queue_core(uint32_t producers, uint32_t consumers, uint64_t items, size_t capacity) {
    BoundedQueue<int> queue(capacity);
    std::atomic<uint64_t> produced{0}, consumed{0}, sum{0};
    {
        std::vector<std::jthread> consumer_pool;
        consumer_pool.reserve(consumers);
        for (uint32_t c = 0; c < consumers; ++c) {
            consumer_pool.emplace_back([&] {
                int value = 0;
                while (queue.pop(value)) {
                    if constexpr (TrackSum) {
                        sum.fetch_add(static_cast<uint64_t>(value), std::memory_order_relaxed);
                    }
                    consumed.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }

        if (consumers == 0) {
            queue.close();
        } else {
            std::vector<std::jthread> producer_pool;
            producer_pool.reserve(producers);
            for (uint32_t p = 0; p < producers; ++p) {
                producer_pool.emplace_back([&, p] {
                    for (uint64_t v = p + 1; v <= items; v += producers) {
                        if (!queue.push(static_cast<int>(v))) {
                            return;
                        }
                        produced.fetch_add(1, std::memory_order_relaxed);
                    }
                });
            }
        }
        queue.close();
    }
    return QueueResult{
        .produced = produced.load(std::memory_order_relaxed),
        .consumed = consumed.load(std::memory_order_relaxed),
        .sum = sum.load(std::memory_order_relaxed),
        .expected_sum = items * (items + 1) / 2,
    };
}

}  // namespace

SemaphoreResult run_semaphore(uint32_t threads, uint32_t permits, uint64_t per_thread) {
    Semaphore sem(permits == 0 ? 1 : permits);
    std::atomic<uint64_t> total{0};
    std::atomic<uint32_t> inside{0}, max_inside{0};

    {
        std::vector<std::jthread> workers;
        workers.reserve(threads);
        for (uint32_t t = 0; t < threads; ++t) {
            workers.emplace_back([&] {
                for (uint64_t i = 0; i < per_thread; ++i) {
                    sem.acquire();
                    raise_max(max_inside, inside.fetch_add(1, std::memory_order_relaxed) + 1);
                    total.fetch_add(1, std::memory_order_relaxed);
                    inside.fetch_sub(1, std::memory_order_relaxed);
                    sem.release();
                }
            });
        }
    }

    return SemaphoreResult{
        .total = total.load(std::memory_order_relaxed),
        .expected = static_cast<uint64_t>(threads) * per_thread,
        .max_inside = max_inside.load(std::memory_order_relaxed),
        .permits = sem.available(),
    };
}

QueueResult run_queue(uint32_t producers, uint32_t consumers, uint64_t items, size_t capacity) {
    return run_queue_core<true>(producers, consumers, items, capacity);
}

BarrierResult run_barrier(uint32_t threads, uint64_t rounds) {
    Barrier barrier(threads == 0 ? 1 : threads);
    std::atomic<uint64_t> arrivals{0}, leaders{0}, violations{0};

    {
        std::vector<std::jthread> workers;
        workers.reserve(threads);
        for (uint32_t t = 0; t < threads; ++t) {
            workers.emplace_back([&] {
                for (uint64_t round = 0; round < rounds; ++round) {
                    arrivals.fetch_add(1, std::memory_order_relaxed);
                    if (barrier.arrive_and_wait()) {
                        leaders.fetch_add(1, std::memory_order_relaxed);
                    }
                    const uint64_t expected = static_cast<uint64_t>(threads) * (round + 1);
                    if (arrivals.load(std::memory_order_relaxed) < expected ||
                        static_cast<int32_t>(barrier.generation() -
                                             static_cast<uint32_t>(round + 1)) < 0) {
                        violations.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });
        }
    }

    return BarrierResult{
        .leaders = leaders.load(std::memory_order_relaxed),
        .violations = violations.load(std::memory_order_relaxed),
        .rounds = rounds,
        .threads = threads,
        .expected_leaders = rounds,
    };
}

LatchResult run_latch(uint32_t threads) {
    Latch latch(threads == 0 ? 1 : threads);
    std::atomic<uint64_t> completed{0};
    {
        std::vector<std::jthread> workers;
        workers.reserve(threads);
        for (uint32_t t = 0; t < threads; ++t) {
            workers.emplace_back([&] {
                latch.count_down(1);
                latch.wait();
                completed.fetch_add(1, std::memory_order_relaxed);
            });
        }
    }
    return LatchResult{
        .threads = threads,
        .completed = completed.load(std::memory_order_relaxed),
        .premature = latch.premature_wakeups(),
    };
}

StormResult run_notify_storm(uint32_t consumers, uint64_t items) {
    constexpr size_t kStormCapacity = 16;
    BoundedQueue<int> queue(kStormCapacity);
    std::atomic<uint64_t> consumed{0};
    std::atomic<bool> stop{false};

    {
        std::jthread storm([&] {
            while (!stop.load(std::memory_order_relaxed)) {
                queue.notify_spuriously();
            }
        });
        std::vector<std::jthread> consumer_pool;
        consumer_pool.reserve(consumers);
        for (uint32_t c = 0; c < consumers; ++c) {
            consumer_pool.emplace_back([&] {
                int value = 0;
                while (queue.pop(value)) {
                    consumed.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        if (consumers == 0) {
            queue.close();
        } else {
            std::jthread producer([&] {
                for (uint64_t value = 1; value <= items; ++value) {
                    if (!queue.push(static_cast<int>(value))) {
                        return;
                    }
                }
            });
        }
        queue.close();
        for (auto& w : consumer_pool) {
            w.join();
        }
        stop.store(true, std::memory_order_relaxed);
    }

    return StormResult{
        .consumed = consumed.load(std::memory_order_relaxed),
        .expected = items,
        .notifications = queue.notifications(),
    };
}

BenchResult run_bench_queue(uint32_t producers, uint32_t consumers, uint64_t items, size_t capacity) {
    const auto start = Clock::now();
    const auto res = run_queue_core<false>(producers, consumers, items, capacity);
    const double seconds = std::chrono::duration<double>(Clock::now() - start).count();
    return BenchResult{
        .items = res.consumed,
        .seconds = seconds,
        .items_per_sec = seconds > 0.0 ? static_cast<double>(res.consumed) / seconds : 0.0,
    };
}

}  // namespace pp::lab03
