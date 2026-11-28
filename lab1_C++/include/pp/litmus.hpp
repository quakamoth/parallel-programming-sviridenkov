#pragma once

#include <atomic>
#include <cstdint>

namespace pp {

struct LitmusResult {
    uint64_t iterations{0};
    uint64_t both_zero{0};
    uint64_t r1_only{0};
    uint64_t r2_only{0};
    uint64_t both_one{0};
};

LitmusResult run_litmus(uint64_t iterations, std::memory_order order);

}
