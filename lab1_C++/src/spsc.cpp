#include "pp/spsc.hpp"
#include "pp/relax.hpp"

#include <chrono>
#include <thread>

namespace pp {

using detail::cpu_relax;

SpscResult run_spsc(size_t capacity, uint64_t items) {
    SPSCQueue<uint64_t> queue(capacity);
    const size_t actual_capacity = queue.capacity();

    if (items == 0) {
        return SpscResult{
            .popped = 0,
            .sum = 0,
            .ordered = true,
            .capacity = actual_capacity,
            .seconds = 0.0,
        };
    }

    uint64_t popped = 0;
    uint64_t sum = 0;
    bool ordered = true;

    const auto start = std::chrono::steady_clock::now();

    {
        std::jthread producer([&queue, items]() {
            for (uint64_t i = 1; i <= items; ++i) {
                while (!queue.try_push(i)) {
                    cpu_relax();
                }
            }
        });

        std::jthread consumer([&queue, items, &popped, &sum, &ordered]() {
            uint64_t expected = 1;
            while (popped < items) {
                uint64_t val = 0;
                if (queue.try_pop(val)) {
                    popped++;
                    sum += val;
                    if (val != expected) {
                        ordered = false;
                    }
                    expected++;
                } else {
                    cpu_relax();
                }
            }
        });
    }

    const auto end = std::chrono::steady_clock::now();
    const std::chrono::duration<double> diff = end - start;

    return SpscResult{
        .popped = popped,
        .sum = sum,
        .ordered = ordered,
        .capacity = actual_capacity,
        .seconds = diff.count(),
    };
}

SpscBenchResult bench_spsc(size_t capacity, uint64_t items) {
    const auto res = run_spsc(capacity, items);
    const double items_per_sec = res.seconds > 0.0 ? static_cast<double>(items) / res.seconds : 0.0;

    return SpscBenchResult{
        .items = items,
        .seconds = res.seconds,
        .items_per_sec = items_per_sec,
    };
}

}
