#pragma once

#include "pp/lab02.hpp"

#include <cstdint>

namespace pp::lab02 {

struct BenchResult {
    uint64_t ops{0};
    double seconds{0.0};
    double ops_per_sec{0.0};
};

BenchResult run_bench(Impl impl, uint32_t threads, uint64_t per_thread);

BenchResult run_bench_baseline(uint32_t threads, uint64_t per_thread);

}
