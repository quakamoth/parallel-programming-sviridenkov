#include "pp/litmus.hpp"
#include "pp/relax.hpp"

#include <thread>

namespace pp {

using detail::cpu_relax;

namespace {

uint32_t xorshift32(uint32_t& s) noexcept {
    s ^= s << 13;
    s ^= s >> 17;
    s ^= s << 5;
    return s;
}

struct alignas(64) LitmusSide {
    std::atomic<int> cell{0};
    alignas(64) std::atomic<uint64_t> start{0};
    alignas(64) std::atomic<uint64_t> done{0};
    alignas(64) std::atomic<int> observed{0};
};

template <std::memory_order Order>
void litmus_worker(LitmusSide& own, LitmusSide& peer, std::atomic<bool>& stop, uint32_t rng) {
    uint64_t round = 0;
    while (!stop.load(std::memory_order_relaxed)) {
        while (own.start.load(std::memory_order_acquire) == round) {
            if (stop.load(std::memory_order_relaxed)) {
                return;
            }
            cpu_relax();
        }
        round = own.start.load(std::memory_order_acquire);
        if (stop.load(std::memory_order_relaxed)) {
            return;
        }

        // Случайная задержка перед Store/Load усиливает перекрытие буферов записи.
        uint32_t delay = 0;
        while ((xorshift32(rng) & 7) != 0 && delay < 64) {
            ++delay;
        }
        for (uint32_t d = 0; d < delay; ++d) {
            std::atomic_signal_fence(std::memory_order_seq_cst);
        }

        own.cell.store(1, Order);
        own.observed.store(peer.cell.load(Order), std::memory_order_relaxed);
        own.done.store(round, std::memory_order_release);
    }
}

template <std::memory_order Order>
LitmusResult run_litmus_impl(uint64_t iterations) {
    LitmusResult result{.iterations = iterations};
    if (iterations == 0) {
        return result;
    }

    LitmusSide left;
    LitmusSide right;
    std::atomic<bool> stop{false};

    {
        std::jthread t1([&] { litmus_worker<Order>(left, right, stop, 0x12345678u); });
        std::jthread t2([&] { litmus_worker<Order>(right, left, stop, 0x87654321u); });

        for (uint64_t r = 1; r <= iterations; ++r) {
            left.cell.store(0, std::memory_order_relaxed);
            right.cell.store(0, std::memory_order_relaxed);

            left.start.store(r, std::memory_order_release);
            right.start.store(r, std::memory_order_release);

            while (left.done.load(std::memory_order_acquire) != r) {
                cpu_relax();
            }
            while (right.done.load(std::memory_order_acquire) != r) {
                cpu_relax();
            }

            const int r1 = left.observed.load(std::memory_order_relaxed);
            const int r2 = right.observed.load(std::memory_order_relaxed);
            if (r1 == 0 && r2 == 0) {
                ++result.both_zero;
            } else if (r1 == 1 && r2 == 0) {
                ++result.r1_only;
            } else if (r1 == 0 && r2 == 1) {
                ++result.r2_only;
            } else {
                ++result.both_one;
            }
        }

        stop.store(true, std::memory_order_release);
        left.start.fetch_add(1, std::memory_order_release);
        right.start.fetch_add(1, std::memory_order_release);
    }

    return result;
}

}  // namespace

LitmusResult run_litmus(uint64_t iterations, std::memory_order order) {
    if (order == std::memory_order_relaxed) {
        return run_litmus_impl<std::memory_order_relaxed>(iterations);
    }
    return run_litmus_impl<std::memory_order_seq_cst>(iterations);
}

}  // namespace pp
