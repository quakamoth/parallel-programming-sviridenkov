#pragma once

#include <cstdint>

namespace pp::lab04 {

struct BenchResult {
    uint64_t tasks{0};
    double seconds{0.0};
    double tasks_per_sec{0.0};
};

BenchResult run_bench(uint32_t workers, uint64_t tasks);

}
