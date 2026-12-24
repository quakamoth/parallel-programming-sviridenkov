#include "pp/bench.hpp"
#include "pp/lab02.hpp"

#include <chrono>
#include <mutex>
#include <thread>
#include <vector>

namespace pp::lab02 {

namespace {

struct Counter {
    std::mutex mutex;
    std::atomic<uint64_t> value{0};
    std::atomic<uint32_t> inside{0};
    std::atomic<uint32_t> max_inside{0};

    void bump() {
        const uint32_t now = inside.fetch_add(1, std::memory_order_relaxed) + 1;
        uint32_t previous = max_inside.load(std::memory_order_relaxed);
        while (now > previous &&
               !max_inside.compare_exchange_weak(previous, now, std::memory_order_relaxed)) {
        }
        value.fetch_add(1, std::memory_order_relaxed);
        inside.fetch_sub(1, std::memory_order_relaxed);
    }
};

}

MutexResult run_mutex_baseline(uint32_t threads, uint64_t per_thread) {
    Counter counter;
    const auto start = std::chrono::steady_clock::now();

    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (uint32_t t = 0; t < threads; ++t) {
        workers.emplace_back([&counter, per_thread]() {
            for (uint64_t i = 0; i < per_thread; ++i) {
                std::lock_guard<std::mutex> guard(counter.mutex);
                counter.bump();
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }

    const auto finish = std::chrono::steady_clock::now();
    const std::chrono::duration<double> elapsed = finish - start;

    return MutexResult{
        .total = counter.value.load(std::memory_order_relaxed),
        .expected = static_cast<uint64_t>(threads) * per_thread,
        .max_inside = counter.max_inside.load(std::memory_order_relaxed),
        .seconds = elapsed.count(),
    };
}

BenchResult run_bench_baseline(uint32_t threads, uint64_t per_thread) {
    std::mutex mutex;
    std::atomic<uint64_t> sink{0};

    const auto start = std::chrono::steady_clock::now();
    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (uint32_t t = 0; t < threads; ++t) {
        workers.emplace_back([&mutex, &sink, per_thread]() {
            for (uint64_t i = 0; i < per_thread; ++i) {
                std::lock_guard<std::mutex> guard(mutex);
                sink.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }
    const auto finish = std::chrono::steady_clock::now();
    const std::chrono::duration<double> elapsed = finish - start;

    const uint64_t ops = static_cast<uint64_t>(threads) * per_thread;
    const double seconds = elapsed.count();
    return BenchResult{
        .ops = ops,
        .seconds = seconds,
        .ops_per_sec = seconds > 0.0 ? static_cast<double>(ops) / seconds : 0.0,
    };
}

}
