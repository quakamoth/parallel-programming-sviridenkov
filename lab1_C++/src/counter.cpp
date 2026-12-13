#include "pp/counter.hpp"

#include <stdexcept>
#include <thread>
#include <vector>

namespace pp {

namespace {

template <std::memory_order Order>
uint64_t run_counter_impl(uint64_t threads, uint64_t n, bool cas) {
    if (threads == 0) {
        return 0;
    }

    std::atomic<uint64_t> counter{0};
    {
        std::vector<std::jthread> workers;
        workers.reserve(threads);
        for (uint64_t i = 0; i < threads; ++i) {
            workers.emplace_back([&counter, n, cas]() {
                if (cas) {
                    increment_cas<Order>(counter, n);
                } else {
                    increment_fetch_add<Order>(counter, n);
                }
            });
        }
    }

    return counter.load(std::memory_order_seq_cst);
}

}

uint64_t run_counter(uint64_t threads, uint64_t n, std::memory_order order, bool cas) {
    switch (order) {
        case std::memory_order_relaxed:
            return run_counter_impl<std::memory_order_relaxed>(threads, n, cas);
        case std::memory_order_seq_cst:
            return run_counter_impl<std::memory_order_seq_cst>(threads, n, cas);
        case std::memory_order_acquire:
            return run_counter_impl<std::memory_order_acquire>(threads, n, cas);
        case std::memory_order_release:
            return run_counter_impl<std::memory_order_release>(threads, n, cas);
        case std::memory_order_acq_rel:
            return run_counter_impl<std::memory_order_acq_rel>(threads, n, cas);
        default:
            return run_counter_impl<std::memory_order_seq_cst>(threads, n, cas);
    }
}

CounterBenchResult bench_counter(uint64_t threads, uint64_t n, std::memory_order order, bool cas) {
    const auto start = std::chrono::steady_clock::now();
    run_counter(threads, n, order, cas);
    const auto end = std::chrono::steady_clock::now();

    const std::chrono::duration<double> diff = end - start;
    const double seconds = diff.count();
    const uint64_t total_ops = threads * n;
    const double ops_per_sec = seconds > 0.0 ? static_cast<double>(total_ops) / seconds : 0.0;

    return CounterBenchResult{
        .ops = total_ops,
        .seconds = seconds,
        .ops_per_sec = ops_per_sec,
    };
}

}
