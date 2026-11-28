#pragma once

#include "pp/relax.hpp"

#include <atomic>
#include <cstdint>
#include <chrono>

namespace pp {

template <std::memory_order Order>
void increment_fetch_add(std::atomic<uint64_t>& counter, uint64_t n) {
    for (uint64_t i = 0; i < n; ++i) {
        counter.fetch_add(1, Order);
    }
}

template <std::memory_order Order>
void increment_cas(std::atomic<uint64_t>& counter, uint64_t n) {
    for (uint64_t i = 0; i < n; ++i) {
        uint64_t current = counter.load(std::memory_order_relaxed);

        while (!counter.compare_exchange_weak(current, current + 1, Order, std::memory_order_relaxed)) {
            detail::cpu_relax();
        }
    }
}

struct CounterBenchResult {
    uint64_t ops;
    double seconds;
    double ops_per_sec;
};

uint64_t run_counter(uint64_t threads, uint64_t n, std::memory_order order, bool cas);

CounterBenchResult bench_counter(uint64_t threads, uint64_t n, std::memory_order order, bool cas);

}
