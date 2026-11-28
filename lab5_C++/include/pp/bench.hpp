#pragma once

#include <cstdint>

namespace pp::lab05 {

struct BenchResult {
    uint64_t operations{0};
    double seconds{0.0};
    double ops_per_sec{0.0};
};

BenchResult run_bench(uint32_t threads, uint64_t ops, bool naive);

}
