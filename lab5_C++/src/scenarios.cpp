#include "pp/bench.hpp"
#include "pp/lab05.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>
#include <vector>

namespace pp::lab05 {

namespace {

using Clock = std::chrono::steady_clock;

double seconds_since(Clock::time_point start) {
    const std::chrono::duration<double> elapsed = Clock::now() - start;
    return elapsed.count();
}

int value_for(uint32_t thread, uint64_t index) {
    return static_cast<int>(1'000'003u * thread + index + 1);
}

template <typename Stack>
StackResult run_workload(Stack& stack, uint32_t threads, uint64_t ops) {
    std::atomic<uint64_t> pushed{0};
    std::atomic<uint64_t> popped{0};
    std::atomic<int64_t> push_sum{0};
    std::atomic<int64_t> pop_sum{0};

    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (uint32_t t = 0; t < threads; ++t) {
        workers.emplace_back([&stack, &pushed, &popped, &push_sum, &pop_sum, t, ops]() {
            int64_t local_push = 0;
            int64_t local_pop = 0;
            uint64_t local_pushed = 0;
            uint64_t local_popped = 0;

            for (uint64_t i = 0; i < ops; ++i) {
                const int value = value_for(t, i);
                stack.push(value);
                local_push += value;
                ++local_pushed;

                if (const auto taken = stack.pop()) {
                    local_pop += *taken;
                    ++local_popped;
                }
            }

            push_sum.fetch_add(local_push, std::memory_order_relaxed);
            pop_sum.fetch_add(local_pop, std::memory_order_relaxed);
            pushed.fetch_add(local_pushed, std::memory_order_relaxed);
            popped.fetch_add(local_popped, std::memory_order_relaxed);
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }

    int64_t remaining = 0;
    uint64_t guard = 0;
    const uint64_t limit = stack.pool().allocated() + 1;
    while (const auto value = stack.pop()) {
        remaining += *value;
        if (++guard > limit) {
            break;
        }
    }

    return StackResult{
        .pushed = pushed.load(std::memory_order_relaxed),
        .popped = popped.load(std::memory_order_relaxed),
        .push_sum = push_sum.load(std::memory_order_relaxed),
        .pop_sum = pop_sum.load(std::memory_order_relaxed),
        .remaining_sum = remaining,
        .allocated = stack.pool().allocated(),
        .freed = stack.pool().freed(),
    };
}

}

StackResult run_stack(uint32_t threads, uint64_t ops, bool naive) {
    if (naive) {
        StackNaive stack;
        return run_workload(stack, threads, ops);
    }
    StackGuarded stack;
    return run_workload(stack, threads, ops);
}

AbaResult run_aba(bool naive) {
    AbaResult result;
    result.mode = naive ? "naive" : "guarded";

    if (naive) {
        StackNaive stack;
        stack.pool().clear_free_list();

        stack.push(3);
        stack.push(2);
        stack.push(1);

        std::atomic<bool> hook_entered{false};
        std::atomic<bool> may_continue{false};
        std::optional<int> victim_value;

        std::thread victim([&]() {
            victim_value = stack.pop_with_hook([&]() {
                hook_entered.store(true, std::memory_order_seq_cst);
                while (!may_continue.load(std::memory_order_seq_cst)) {
                    std::this_thread::yield();
                }
            });
        });

        while (!hook_entered.load(std::memory_order_seq_cst)) {
            std::this_thread::yield();
        }

        const auto first = stack.pop();
        const auto second = stack.pop();
        stack.push(1);

        may_continue.store(true, std::memory_order_seq_cst);
        victim.join();

        result.pushed_sum = 1 + 2 + 3 + 1;
        if (first) {
            result.popped_sum += *first;
        }
        if (second) {
            result.popped_sum += *second;
        }
        if (victim_value) {
            result.popped_sum += *victim_value;
        }

        int64_t remaining = 0;
        uint64_t guard = 0;
        while (const auto value = stack.pop()) {
            remaining += *value;
            if (++guard > 1000) {
                break;
            }
        }
        result.remaining_sum = remaining;
    } else {
        StackGuarded stack;
        stack.pool().clear_free_list();

        stack.push(3);
        stack.push(2);
        stack.push(1);

        std::atomic<bool> hook_entered{false};
        std::atomic<bool> may_continue{false};
        std::optional<int> victim_value;

        std::thread victim([&]() {
            victim_value = stack.pop_with_hook([&]() {
                hook_entered.store(true, std::memory_order_seq_cst);
                while (!may_continue.load(std::memory_order_seq_cst)) {
                    std::this_thread::yield();
                }
            });
        });

        while (!hook_entered.load(std::memory_order_seq_cst)) {
            std::this_thread::yield();
        }

        const auto first = stack.pop();
        const auto second = stack.pop();
        stack.push(1);

        may_continue.store(true, std::memory_order_seq_cst);
        victim.join();

        result.pushed_sum = 1 + 2 + 3 + 1;
        if (first) {
            result.popped_sum += *first;
        }
        if (second) {
            result.popped_sum += *second;
        }
        if (victim_value) {
            result.popped_sum += *victim_value;
        }

        int64_t remaining = 0;
        uint64_t guard = 0;
        while (const auto value = stack.pop()) {
            remaining += *value;
            if (++guard > 1000) {
                break;
            }
        }
        result.remaining_sum = remaining;
    }

    result.reproduced = (result.pushed_sum != result.popped_sum + result.remaining_sum);
    return result;
}

DrainResult run_drain(uint64_t items) {
    StackGuarded stack;
    DrainResult result;

    for (uint64_t i = 1; i <= items; ++i) {
        stack.push(static_cast<int>(i));
    }

    int64_t expected = static_cast<int64_t>(items);
    while (const auto value = stack.pop()) {
        ++result.popped;
        if (*value != expected) {
            result.lifo = false;
        }
        --expected;
    }

    result.empty_pop_failed = !stack.pop().has_value();
    return result;
}

BenchResult run_bench(uint32_t threads, uint64_t ops, bool naive) {
    if (naive) {
        StackNaive stack;
        const auto start = Clock::now();
        const auto result = run_workload(stack, threads, ops);
        const double seconds = seconds_since(start);
        const uint64_t operations = result.pushed + result.popped;
        return BenchResult{
            .operations = operations,
            .seconds = seconds,
            .ops_per_sec = seconds > 0.0 ? static_cast<double>(operations) / seconds : 0.0,
        };
    }

    StackGuarded stack;
    const auto start = Clock::now();
    const auto result = run_workload(stack, threads, ops);
    const double seconds = seconds_since(start);
    const uint64_t operations = result.pushed + result.popped;
    return BenchResult{
        .operations = operations,
        .seconds = seconds,
        .ops_per_sec = seconds > 0.0 ? static_cast<double>(operations) / seconds : 0.0,
    };
}

}
