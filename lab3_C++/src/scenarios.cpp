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

void produce_range(BoundedQueue<int>& queue, uint32_t index, uint32_t producers, uint64_t items,
                   std::atomic<uint64_t>& produced) {
    for (uint64_t value = index + 1; value <= items; value += producers) {
        if (!queue.push(static_cast<int>(value))) {
            return;
        }
        produced.fetch_add(1, std::memory_order_relaxed);
    }
}

}

SemaphoreResult run_semaphore(uint32_t threads, uint32_t permits, uint64_t per_thread) {
    Semaphore semaphore(permits == 0 ? 1 : permits);
    std::atomic<uint64_t> total{0};
    std::atomic<uint32_t> inside{0};
    std::atomic<uint32_t> max_inside{0};

    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (uint32_t t = 0; t < threads; ++t) {
        workers.emplace_back([&semaphore, &total, &inside, &max_inside, per_thread]() {
            for (uint64_t i = 0; i < per_thread; ++i) {
                semaphore.acquire();
                raise_max(max_inside, inside.fetch_add(1, std::memory_order_relaxed) + 1);
                total.fetch_add(1, std::memory_order_relaxed);
                inside.fetch_sub(1, std::memory_order_relaxed);
                semaphore.release();
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }

    return SemaphoreResult{
        .total = total.load(std::memory_order_relaxed),
        .expected = static_cast<uint64_t>(threads) * per_thread,
        .max_inside = max_inside.load(std::memory_order_relaxed),
        .permits = semaphore.available(),
    };
}

QueueResult run_queue(uint32_t producers, uint32_t consumers, uint64_t items, size_t capacity) {
    BoundedQueue<int> queue(capacity);
    std::atomic<uint64_t> produced{0};
    std::atomic<uint64_t> consumed{0};
    std::atomic<uint64_t> sum{0};

    std::vector<std::thread> producer_pool;
    producer_pool.reserve(producers);
    for (uint32_t p = 0; p < producers; ++p) {
        producer_pool.emplace_back([&queue, &produced, p, producers, items]() {
            produce_range(queue, p, producers, items, produced);
        });
    }

    std::vector<std::thread> consumer_pool;
    consumer_pool.reserve(consumers);
    for (uint32_t c = 0; c < consumers; ++c) {
        consumer_pool.emplace_back([&queue, &consumed, &sum]() {
            int value = 0;
            while (queue.pop(value)) {
                sum.fetch_add(static_cast<uint64_t>(value), std::memory_order_relaxed);
                consumed.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    if (consumers == 0) {
        queue.close();
    }
    for (auto& worker : producer_pool) {
        worker.join();
    }
    queue.close();
    for (auto& worker : consumer_pool) {
        worker.join();
    }

    return QueueResult{
        .produced = produced.load(std::memory_order_relaxed),
        .consumed = consumed.load(std::memory_order_relaxed),
        .sum = sum.load(std::memory_order_relaxed),
        .expected_sum = items * (items + 1) / 2,
    };
}

BarrierResult run_barrier(uint32_t threads, uint64_t rounds) {
    Barrier barrier(threads == 0 ? 1 : threads);
    std::atomic<uint64_t> arrivals{0};
    std::atomic<uint64_t> leaders{0};
    std::atomic<uint64_t> violations{0};

    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (uint32_t t = 0; t < threads; ++t) {
        workers.emplace_back([&barrier, &arrivals, &leaders, &violations, threads, rounds]() {
            for (uint64_t round = 0; round < rounds; ++round) {
                arrivals.fetch_add(1, std::memory_order_relaxed);
                const bool is_leader = barrier.arrive_and_wait();
                if (is_leader) {
                    leaders.fetch_add(1, std::memory_order_relaxed);
                }
                const uint64_t expected = static_cast<uint64_t>(threads) * (round + 1);
                if (arrivals.load(std::memory_order_relaxed) < expected ||
                    barrier.generation() != static_cast<uint32_t>(round + 1)) {
                    violations.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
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

    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (uint32_t t = 0; t < threads; ++t) {
        workers.emplace_back([&latch, &completed]() {
            latch.count_down(1);
            latch.wait();
            completed.fetch_add(1, std::memory_order_relaxed);
        });
    }
    for (auto& worker : workers) {
        worker.join();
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

    std::thread storm([&queue, &stop]() {
        while (!stop.load(std::memory_order_relaxed)) {
            queue.notify_spuriously();
        }
    });

    std::vector<std::thread> consumer_pool;
    consumer_pool.reserve(consumers);
    for (uint32_t c = 0; c < consumers; ++c) {
        consumer_pool.emplace_back([&queue, &consumed]() {
            int value = 0;
            while (queue.pop(value)) {
                consumed.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    std::thread producer([&queue, items]() {
        for (uint64_t value = 1; value <= items; ++value) {
            if (!queue.push(static_cast<int>(value))) {
                return;
            }
        }
    });

    if (consumers == 0) {
        queue.close();
    }
    producer.join();
    queue.close();
    for (auto& worker : consumer_pool) {
        worker.join();
    }
    stop.store(true, std::memory_order_relaxed);
    storm.join();

    return StormResult{
        .consumed = consumed.load(std::memory_order_relaxed),
        .expected = items,
        .notifications = queue.notifications(),
    };
}

BenchResult run_bench_queue(uint32_t producers, uint32_t consumers, uint64_t items,
                            size_t capacity) {
    BoundedQueue<int> queue(capacity);
    std::atomic<uint64_t> consumed{0};
    std::atomic<uint64_t> produced{0};

    const auto start = Clock::now();

    std::vector<std::thread> producer_pool;
    producer_pool.reserve(producers);
    for (uint32_t p = 0; p < producers; ++p) {
        producer_pool.emplace_back([&queue, &produced, p, producers, items]() {
            produce_range(queue, p, producers, items, produced);
        });
    }

    std::vector<std::thread> consumer_pool;
    consumer_pool.reserve(consumers);
    for (uint32_t c = 0; c < consumers; ++c) {
        consumer_pool.emplace_back([&queue, &consumed]() {
            int value = 0;
            while (queue.pop(value)) {
                consumed.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    if (consumers == 0) {
        queue.close();
    }
    for (auto& worker : producer_pool) {
        worker.join();
    }
    queue.close();
    for (auto& worker : consumer_pool) {
        worker.join();
    }

    const double seconds = seconds_since(start);
    const uint64_t done = consumed.load(std::memory_order_relaxed);
    return BenchResult{
        .items = done,
        .seconds = seconds,
        .items_per_sec = seconds > 0.0 ? static_cast<double>(done) / seconds : 0.0,
    };
}

}
