#include "mini_test.hpp"
#include "pp/solution.hpp"

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <vector>

namespace {

void check_fib(std::uint32_t n, std::size_t threads, pp::SchedulerMode mode) {
    const auto report = pp::run_fib(n, threads, mode);
    CHECK(report.correct);
    CHECK_EQ(report.result, pp::fibonacci_expected(n));
    CHECK_EQ(report.expected, pp::fibonacci_expected(n));
    CHECK_EQ(report.tasks, pp::fibonacci_task_count(n));
    CHECK_EQ(report.pending, 0u);
    CHECK_EQ(report.threads, threads);
    CHECK_EQ(report.per_worker.size(), threads);
    if (mode == pp::SchedulerMode::Shared) {
        CHECK_EQ(report.steals, 0u);
        CHECK_EQ(report.attempts, 0u);
    }
}

void check_steal(std::size_t thieves) {
    constexpr std::size_t items = 200'000;
    const auto report = pp::run_steal(thieves, items);
    if (!report.correct) {
        std::fprintf(stderr,
                     "  steal=%zu: pushed=%zu retrieved=%zu unique=%zu "
                     "duplicates=%zu sum=%llu expected=%llu xor=%llu expected=%llu "
                     "steals=%zu aborts=%zu\n",
                     thieves, report.pushed, report.retrieved, report.unique,
                     report.duplicates,
                     static_cast<unsigned long long>(report.sum),
                     static_cast<unsigned long long>(report.expected_sum),
                     static_cast<unsigned long long>(report.xor_value),
                     static_cast<unsigned long long>(report.expected_xor),
                     report.steals, report.aborts);
    }
    CHECK(report.correct);
    CHECK_EQ(report.pushed, items);
    CHECK_EQ(report.retrieved, items);
    CHECK_EQ(report.unique, items);
    CHECK_EQ(report.duplicates, 0u);
    CHECK_EQ(report.sum, report.expected_sum);
    CHECK_EQ(report.xor_value, report.expected_xor);
    CHECK(report.steals > 0);
}

}

TEST("владелец: пустая очередь и LIFO") {
    pp::WorkStealingDeque<int> queue;
    CHECK_EQ(queue.capacity(), 16u);
    CHECK(queue.empty());
    CHECK(!queue.pop().has_value());
    CHECK(!queue.pop().has_value());

    for (int i = 1; i <= 40; ++i) {
        queue.push(i);
    }
    CHECK(queue.growth_count() > 0);
    CHECK(queue.capacity() >= 64u);
    CHECK_EQ(queue.retained_buffers(), queue.growth_count() + 1);
    for (int i = 40; i >= 1; --i) {
        const auto value = queue.pop();
        CHECK(value.has_value());
        CHECK_EQ(*value, i);
    }
    CHECK(queue.empty());
    CHECK(!queue.pop().has_value());
    CHECK(!queue.pop().has_value());
}

TEST("парная публикация: LIFO, FIFO и рост с ёмкости 1") {
    pp::WorkStealingDeque<int> queue(1);
    queue.push_pair(1, 2);
    CHECK_EQ(queue.capacity(), 2u);
    CHECK_EQ(queue.retained_buffers(), 2u);
    const auto stolen = queue.steal();
    CHECK(stolen.status == pp::StealStatus::Success);
    CHECK(stolen.value.has_value());
    CHECK_EQ(*stolen.value, 1);
    const auto popped = queue.pop();
    CHECK(popped.has_value());
    CHECK_EQ(*popped, 2);
    CHECK(queue.empty());

    for (int i = 1; i <= 100; ++i) {
        queue.push_pair(2 * i - 1, 2 * i);
    }
    CHECK(queue.growth_count() > 1);
    for (int i = 100; i >= 1; --i) {
        const auto second = queue.pop();
        const auto first = queue.pop();
        CHECK(second.has_value());
        CHECK(first.has_value());
        CHECK_EQ(*second, 2 * i);
        CHECK_EQ(*first, 2 * i - 1);
    }
    CHECK(queue.empty());
}

TEST("вор: Empty, Success и FIFO") {
    pp::WorkStealingDeque<int> queue;
    auto empty = queue.steal();
    CHECK(empty.status == pp::StealStatus::Empty);
    CHECK(!empty.value.has_value());

    for (int i = 1; i <= 20; ++i) {
        queue.push(i);
    }
    for (int i = 1; i <= 20; ++i) {
        auto result = queue.steal();
        CHECK(result.status == pp::StealStatus::Success);
        CHECK(result.value.has_value());
        CHECK_EQ(*result.value, i);
    }
    auto final = queue.steal();
    CHECK(final.status == pp::StealStatus::Empty);
    CHECK(queue.empty());
    CHECK_EQ(queue.successful_steals(), 20u);
    CHECK_EQ(queue.aborted_steals(), 0u);
}

TEST("рост кольца не теряет задачи и удерживает старые массивы") {
    pp::WorkStealingDeque<int> queue;
    for (int i = 1; i <= 10'000; ++i) {
        queue.push(i);
    }
    CHECK(queue.growth_count() > 0);
    CHECK(queue.capacity() >= 16'384u);
    CHECK_EQ(queue.retained_buffers(), queue.growth_count() + 1);
    for (int i = 10'000; i >= 1; --i) {
        const auto value = queue.pop();
        CHECK(value.has_value());
        CHECK_EQ(*value, i);
    }
    CHECK(queue.empty());
}

TEST("последний элемент: ровно один победитель за 100000 раундов") {
    constexpr int rounds = 100'000;
    pp::WorkStealingDeque<int> queue;
    std::atomic<int> phase{0};
    std::atomic<int> owner_wins{0};
    std::atomic<int> thief_wins{0};
    std::atomic<bool> invalid{false};

    std::thread thief([&] {
        for (int round = 0; round < rounds; ++round) {
            while (phase.load(std::memory_order_acquire) != 2 * round + 1) {
                std::this_thread::yield();
            }
            const auto result = queue.steal();
            if (result.status == pp::StealStatus::Success) {
                if (!result.value.has_value() || *result.value != round + 1) {
                    invalid.store(true, std::memory_order_relaxed);
                }
                thief_wins.fetch_add(1, std::memory_order_relaxed);
            }
            phase.store(2 * round + 2, std::memory_order_release);
        }
    });

    for (int round = 0; round < rounds; ++round) {
        while (phase.load(std::memory_order_acquire) != 2 * round) {
            std::this_thread::yield();
        }
        queue.push(round + 1);
        phase.store(2 * round + 1, std::memory_order_release);
        const auto result = queue.pop();
        if (result.has_value()) {
            if (*result != round + 1) {
                invalid.store(true, std::memory_order_relaxed);
            }
            owner_wins.fetch_add(1, std::memory_order_relaxed);
        }
        while (phase.load(std::memory_order_acquire) != 2 * round + 2) {
            std::this_thread::yield();
        }
    }
    thief.join();
    CHECK(!invalid.load(std::memory_order_relaxed));
    CHECK_EQ(owner_wins.load() + thief_wins.load(), rounds);
    CHECK(queue.empty());
}

TEST("одновременный рост и кражи без потерь и двоений") {
    constexpr std::size_t items = 50'000;
    constexpr std::size_t thieves = 4;
    pp::WorkStealingDeque<std::size_t> queue;
    auto seen = std::make_unique<std::atomic<std::uint8_t>[]>(items);
    for (std::size_t i = 0; i < items; ++i) {
        seen[i].store(0, std::memory_order_relaxed);
    }
    std::atomic<std::size_t> completed{0};
    std::atomic<std::size_t> duplicates{0};
    std::atomic<std::uint64_t> sum{0};
    std::atomic<std::uint64_t> xor_value{0};
    std::atomic<bool> done{false};

    auto execute = [&](std::size_t id) {
        std::uint8_t expected = 0;
        if (!seen[id - 1].compare_exchange_strong(expected, 1,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
            duplicates.fetch_add(1, std::memory_order_relaxed);
        }
        sum.fetch_add(id, std::memory_order_relaxed);
        xor_value.fetch_xor(id, std::memory_order_relaxed);
        completed.fetch_add(1, std::memory_order_release);
    };

    std::vector<std::thread> threads;
    for (std::size_t i = 0; i < thieves; ++i) {
        threads.emplace_back([&] {
            while (!done.load(std::memory_order_acquire)) {
                const auto result = queue.steal();
                if (result.status == pp::StealStatus::Success) {
                    execute(*result.value);
                } else {
                    std::this_thread::yield();
                }
            }
        });
    }
    for (std::size_t id = 1; id <= items; ++id) {
        queue.push(id);
    }
    while (auto task = queue.pop()) {
        execute(*task);
    }
    done.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }

    CHECK_EQ(completed.load(), items);
    CHECK_EQ(duplicates.load(), 0u);
    CHECK_EQ(sum.load(), items * (items + 1) / 2);
    std::uint64_t expected_xor = 0;
    for (std::size_t id = 1; id <= items; ++id) {
        expected_xor ^= id;
    }
    CHECK_EQ(xor_value.load(), expected_xor);
    CHECK(queue.growth_count() > 0);
    CHECK_EQ(queue.retained_buffers(), queue.growth_count() + 1);
}

TEST("кража: 1 вор × 200000 задач") { check_steal(1); }
TEST("кража: 2 вора × 200000 задач") { check_steal(2); }
TEST("кража: 4 вора × 200000 задач") { check_steal(4); }
TEST("кража: 7 воров × 200000 задач") { check_steal(7); }

TEST("steal: граничные случаи") {
    const auto zero = pp::run_steal(0, 0);
    CHECK(zero.correct);
    CHECK_EQ(zero.retrieved, 0u);
    const auto one = pp::run_steal(1, 1);
    CHECK(one.correct);
    CHECK_EQ(one.sum, 1u);
    const auto several = pp::run_steal(7, 31);
    CHECK(several.correct);
    CHECK_EQ(several.duplicates, 0u);
}

TEST("deque: команда проверяет LIFO, пустую очередь и рост") {
    for (const std::size_t operations : {0u, 1u, 16u, 17u, 64u, 1000u}) {
        const auto report = pp::run_deque(operations);
        CHECK(report.lifo);
        CHECK(report.empty_pop_null);
        CHECK_EQ(report.popped, operations);
        CHECK_EQ(report.initial_capacity, 16u);
        CHECK_EQ(report.grew, operations > 16u);
    }
}

TEST("spinlock: RAII и взаимное исключение под конкуренцией") {
    constexpr std::size_t threads_count = 8;
    constexpr std::size_t iterations = 5000;
    pp::SpinLock lock;
    std::atomic<bool> start{false};
    std::size_t counter = 0;
    int active = 0;
    bool overlap = false;

    std::vector<std::thread> threads;
    threads.reserve(threads_count);
    for (std::size_t i = 0; i < threads_count; ++i) {
        threads.emplace_back([&] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (std::size_t iteration = 0; iteration < iterations; ++iteration) {
                pp::SpinLockGuard guard(lock);
                if (++active != 1) {
                    overlap = true;
                }
                ++counter;
                std::this_thread::yield();
                --active;
            }
        });
    }
    start.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }

    CHECK(!overlap);
    CHECK_EQ(active, 0);
    CHECK_EQ(counter, threads_count * iterations);
}

TEST("последовательный Fibonacci: все значения до переполнения") {
    for (std::uint32_t n = 0; n <= 93; ++n) {
        CHECK_EQ(pp::fibonacci_sequential(n), pp::fibonacci_expected(n));
    }
}

TEST("Fibonacci: 1 поток") { check_fib(34, 1, pp::SchedulerMode::WorkStealing); }
TEST("Fibonacci: 2 потока") { check_fib(34, 2, pp::SchedulerMode::WorkStealing); }
TEST("Fibonacci: 4 потока") { check_fib(34, 4, pp::SchedulerMode::WorkStealing); }
TEST("Fibonacci: 8 потоков") { check_fib(34, 8, pp::SchedulerMode::WorkStealing); }
TEST("Fibonacci: 16 потоков") { check_fib(34, 16, pp::SchedulerMode::WorkStealing); }

TEST("Fibonacci: мелкие деревья и порог 20") {
    for (const std::uint32_t n : {0u, 1u, 2u, 19u, 20u, 21u, 22u}) {
        check_fib(n, 1, pp::SchedulerMode::WorkStealing);
        check_fib(n, 4, pp::SchedulerMode::WorkStealing);
        check_fib(n, 16, pp::SchedulerMode::WorkStealing);
        check_fib(n, 4, pp::SchedulerMode::Shared);
    }
    CHECK_EQ(pp::fibonacci_task_count(20), 1u);
    CHECK_EQ(pp::fibonacci_task_count(21), 3u);
    CHECK_EQ(pp::fibonacci_task_count(34), 1973u);
}

TEST("воровство происходит и все 16 потоков получают работу") {
    for (const auto mode : {pp::SchedulerMode::WorkStealing,
                           pp::SchedulerMode::Shared}) {
        for (int iteration = 0; iteration < 16; ++iteration) {
            const auto report = pp::run_fib(34, 16, mode);
            CHECK(report.correct);
            CHECK(report.min_per_worker > 0);
            if (mode == pp::SchedulerMode::WorkStealing) {
                CHECK(report.steals > 0);
            }
        }
    }
    const auto report = pp::run_fib(44, 16);
    CHECK(report.correct);
    CHECK(report.steals > 0);
    CHECK(report.min_per_worker > 0);
    CHECK(report.max_per_worker >= report.min_per_worker);
}

TEST("резервирование до постановки: 64 повторных прогона") {
    for (int iteration = 0; iteration < 64; ++iteration) {
        check_fib(30, 8, pp::SchedulerMode::WorkStealing);
        check_fib(30, 8, pp::SchedulerMode::Shared);
    }
}

TEST("сравнение ws и shared на одинаковом дереве") {
    const auto ws = pp::benchmark_fib(36, 8, pp::SchedulerMode::WorkStealing);
    const auto shared = pp::benchmark_fib(36, 8, pp::SchedulerMode::Shared);
    CHECK(ws.correct);
    CHECK(shared.correct);
    CHECK_EQ(ws.tasks, shared.tasks);
    CHECK(ws.steals > 0);
    CHECK_EQ(shared.steals, 0u);
    std::fprintf(stderr,
                 "  bench n=36 threads=8: ws %.6f s (%.0f tasks/s), "
                 "shared %.6f s (%.0f tasks/s)\n",
                 ws.seconds, ws.tasks_per_sec, shared.seconds,
                 shared.tasks_per_sec);
}

int main() { return mini::run_all(); }
