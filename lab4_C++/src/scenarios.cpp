#include "pp/bench.hpp"
#include "pp/lab04.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <stdexcept>
#include <thread>
#include <vector>

namespace pp::lab04 {

namespace {

using Clock = std::chrono::steady_clock;

double ms_since(Clock::time_point start) {
    const std::chrono::duration<double, std::milli> elapsed = Clock::now() - start;
    return elapsed.count();
}

bool wait_until(const std::atomic<uint64_t>& counter, uint64_t target,
                std::chrono::seconds limit = std::chrono::seconds(30)) {
    const auto deadline = Clock::now() + limit;
    while (counter.load(std::memory_order_relaxed) < target) {
        if (Clock::now() > deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
    return true;
}

}

SumResult run_sum(uint32_t workers, uint64_t tasks) {
    std::atomic<uint64_t> completed{0};
    ThreadPool pool(workers);
    uint64_t rejected = 0;

    for (uint64_t i = 0; i < tasks; ++i) {
        const bool accepted = pool.submit([&completed](std::stop_token) {
            completed.fetch_add(1, std::memory_order_relaxed);
        });
        if (!accepted) {
            ++rejected;
        }
    }

    const uint64_t accepted = tasks - rejected;
    if (!wait_until(completed, accepted)) {
        pool.shutdown(false);
        throw std::runtime_error("sum: задачи не завершились за отведённое время");
    }
    pool.shutdown(true);

    return SumResult{
        .completed = completed.load(std::memory_order_relaxed),
        .total = accepted,
        .expected = tasks,
        .rejected = rejected,
    };
}

FuturesResult run_futures(uint32_t workers, uint64_t tasks) {
    ThreadPool pool(workers);
    std::vector<Future<uint64_t>> futures;
    futures.reserve(static_cast<size_t>(tasks));

    for (uint64_t i = 1; i <= tasks; ++i) {
        futures.push_back(pool.submit_value([i](std::stop_token) { return i; }));
    }

    int64_t sum = 0;
    uint64_t abandoned = 0;
    for (auto& future : futures) {
        const auto value = future.get();
        if (value.has_value()) {
            sum += static_cast<int64_t>(*value);
        } else {
            ++abandoned;
        }
    }

    pool.shutdown(true);
    return FuturesResult{
        .sum = sum,
        .expected = static_cast<int64_t>(tasks * (tasks + 1) / 2),
        .abandoned = abandoned,
    };
}

ShutdownResult run_shutdown(uint32_t workers, uint64_t tasks, uint32_t task_ms,
                            bool wait_for_tasks) {
    std::atomic<uint64_t> completed{0};
    ThreadPool pool(workers);
    uint64_t submitted = 0;

    const auto start = Clock::now();
    for (uint64_t i = 0; i < tasks; ++i) {
        const bool accepted = pool.submit([&completed, task_ms](std::stop_token token) {
            const auto deadline = Clock::now() + std::chrono::milliseconds(task_ms);
            while (Clock::now() < deadline) {
                if (token.stop_requested()) {
                    return;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            completed.fetch_add(1, std::memory_order_relaxed);
        });
        if (accepted) {
            ++submitted;
        }
    }

    pool.shutdown(wait_for_tasks);
    return ShutdownResult{
        .submitted = submitted,
        .completed = completed.load(std::memory_order_relaxed),
        .elapsed_ms = ms_since(start),
    };
}

RejectResult run_reject(uint32_t workers) {
    ThreadPool pool(workers);
    RejectResult result;

    result.accepted_before = pool.submit([](std::stop_token) {}) ? 1 : 0;
    pool.shutdown(false);
    result.accepted_after = pool.submit([](std::stop_token) {}) ? 1 : 0;
    result.rejected = (result.accepted_after == 0);
    return result;
}

NestedResult run_nested(uint32_t workers, uint64_t depth) {
    if (depth > max_nested_depth) {
        throw std::invalid_argument("nested: неподдерживаемая глубина " + std::to_string(depth) +
                                    "; максимум " + std::to_string(max_nested_depth));
    }
    if (depth == 0) {
        return NestedResult{.completed = 0, .expected = 0};
    }

    std::atomic<uint64_t> completed{0};
    std::atomic<bool> failed{false};
    const uint64_t expected = (uint64_t{1} << depth) - 1;
    std::function<void(uint64_t)> spawn;
    ThreadPool pool(workers);

    spawn = [&](uint64_t level) {
        completed.fetch_add(1, std::memory_order_relaxed);
        if (level == 0) {
            return;
        }
        for (int branch = 0; branch < 2; ++branch) {
            const bool accepted = pool.submit([&spawn, level](std::stop_token) {
                spawn(level - 1);
            });
            if (!accepted) {
                failed.store(true, std::memory_order_relaxed);
            }
        }
    };

    if (!pool.submit([&spawn, depth](std::stop_token) { spawn(depth - 1); })) {
        failed.store(true, std::memory_order_relaxed);
    }

    const auto deadline = Clock::now() + std::chrono::seconds(30);
    while (completed.load(std::memory_order_relaxed) < expected &&
           !failed.load(std::memory_order_relaxed) && Clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::microseconds(100));
    }

    pool.shutdown(true);
    if (failed.load(std::memory_order_relaxed)) {
        throw std::runtime_error("nested: пул отклонил часть задач дерева");
    }

    const uint64_t done = completed.load(std::memory_order_relaxed);
    if (done != expected) {
        throw std::runtime_error("nested: дерево не завершилось за отведённое время");
    }
    return NestedResult{.completed = done, .expected = expected};
}

BenchResult run_bench(uint32_t workers, uint64_t tasks) {
    std::atomic<uint64_t> completed{0};
    ThreadPool pool(workers);

    const auto start = Clock::now();
    for (uint64_t i = 0; i < tasks; ++i) {
        if (!pool.submit([&completed](std::stop_token) {
                completed.fetch_add(1, std::memory_order_relaxed);
            })) {
            pool.shutdown(false);
            throw std::runtime_error("bench: пул отклонил задачу");
        }
    }
    if (!wait_until(completed, tasks)) {
        pool.shutdown(false);
        throw std::runtime_error("bench: задачи не завершились за отведённое время");
    }
    pool.shutdown(true);
    const double seconds = ms_since(start) / 1000.0;

    const uint64_t done = completed.load(std::memory_order_relaxed);
    return BenchResult{
        .tasks = done,
        .seconds = seconds,
        .tasks_per_sec = seconds > 0.0 ? static_cast<double>(done) / seconds : 0.0,
    };
}

}
