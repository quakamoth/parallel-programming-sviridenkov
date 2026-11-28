#include "pp/litmus.hpp"
#include "pp/relax.hpp"

#include <thread>

namespace pp {

using detail::cpu_relax;

namespace {

inline uint32_t xorshift32(uint32_t& s) {
    uint32_t x = s;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    return s = x;
}

struct alignas(64) AlignedAtomicInt {
    std::atomic<int> val{0};
};

struct alignas(64) AlignedAtomicU64 {
    std::atomic<uint64_t> val{0};
};

template <std::memory_order Order>
LitmusResult run_litmus_impl(uint64_t iterations) {
    LitmusResult result{.iterations = iterations};
    if (iterations == 0) {
        return result;
    }

    AlignedAtomicInt x;
    AlignedAtomicInt y;

    AlignedAtomicU64 start1;
    AlignedAtomicU64 start2;
    AlignedAtomicU64 done1;
    AlignedAtomicU64 done2;

    AlignedAtomicInt res1;
    AlignedAtomicInt res2;

    std::atomic<bool> stop{false};

    std::thread t1([&]() {
        uint32_t rng = 0x12345678;
        uint64_t current_round = 0;
        while (!stop.load(std::memory_order_relaxed)) {
            while (start1.val.load(std::memory_order_acquire) == current_round) {
                if (stop.load(std::memory_order_relaxed)) {
                    return;
                }
                cpu_relax();
            }
            current_round = start1.val.load(std::memory_order_acquire);
            if (stop.load(std::memory_order_relaxed)) {
                return;
            }

            uint32_t delay = 0;
            while ((xorshift32(rng) & 7) != 0 && delay < 64) {
                ++delay;
            }
            for (uint32_t d = 0; d < delay; ++d) {
                std::atomic_signal_fence(std::memory_order_seq_cst);
            }

            x.val.store(1, Order);
            int r1 = y.val.load(Order);
            res1.val.store(r1, std::memory_order_relaxed);

            done1.val.store(current_round, std::memory_order_release);
        }
    });

    std::thread t2([&]() {
        uint32_t rng = 0x87654321;
        uint64_t current_round = 0;
        while (!stop.load(std::memory_order_relaxed)) {
            while (start2.val.load(std::memory_order_acquire) == current_round) {
                if (stop.load(std::memory_order_relaxed)) {
                    return;
                }
                cpu_relax();
            }
            current_round = start2.val.load(std::memory_order_acquire);
            if (stop.load(std::memory_order_relaxed)) {
                return;
            }

            uint32_t delay = 0;
            while ((xorshift32(rng) & 7) != 0 && delay < 64) {
                ++delay;
            }
            for (uint32_t d = 0; d < delay; ++d) {
                std::atomic_signal_fence(std::memory_order_seq_cst);
            }

            y.val.store(1, Order);
            int r2 = x.val.load(Order);
            res2.val.store(r2, std::memory_order_relaxed);

            done2.val.store(current_round, std::memory_order_release);
        }
    });

    for (uint64_t r = 1; r <= iterations; ++r) {
        x.val.store(0, std::memory_order_relaxed);
        y.val.store(0, std::memory_order_relaxed);

        start1.val.store(r, std::memory_order_release);
        start2.val.store(r, std::memory_order_release);

        while (done1.val.load(std::memory_order_acquire) != r) {
            cpu_relax();
        }
        while (done2.val.load(std::memory_order_acquire) != r) {
            cpu_relax();
        }

        const int r1 = res1.val.load(std::memory_order_relaxed);
        const int r2 = res2.val.load(std::memory_order_relaxed);

        if (r1 == 0 && r2 == 0) {
            result.both_zero++;
        } else if (r1 == 1 && r2 == 0) {
            result.r1_only++;
        } else if (r1 == 0 && r2 == 1) {
            result.r2_only++;
        } else if (r1 == 1 && r2 == 1) {
            result.both_one++;
        }
    }

    stop.store(true, std::memory_order_release);
    start1.val.fetch_add(1, std::memory_order_release);
    start2.val.fetch_add(1, std::memory_order_release);

    t1.join();
    t2.join();

    return result;
}

}

LitmusResult run_litmus(uint64_t iterations, std::memory_order order) {
    if (order == std::memory_order_relaxed) {
        return run_litmus_impl<std::memory_order_relaxed>(iterations);
    }
    return run_litmus_impl<std::memory_order_seq_cst>(iterations);
}

}
