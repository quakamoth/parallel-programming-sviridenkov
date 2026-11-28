#pragma once

#include <cstddef>
#include <cstdint>

namespace pp::lab03 {

struct BenchResult {
    uint64_t items{0};
    double seconds{0.0};
    double items_per_sec{0.0};
};

BenchResult run_bench_queue(uint32_t producers, uint32_t consumers, uint64_t items,
                            size_t capacity);

}
