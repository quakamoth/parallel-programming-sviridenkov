#include "mini_test.hpp"
#include "pp/baseline_queue.hpp"
#include "pp/solution.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {

using pp::lab06::BoundedMpmcQueue;
using pp::lab06::BoundedMutexQueue;

std::uint64_t expected_sum(std::uint64_t count) {
    return count * (count + 1) / 2;
}

template <typename Queue>
void check_exact_once(std::size_t producers, std::size_t consumers,
                      std::uint64_t items, std::size_t capacity) {
    Queue queue(capacity);
    const auto total = static_cast<std::uint64_t>(producers) * items;
    auto seen = std::make_unique<std::atomic<std::uint32_t>[]>(total);
    for (std::uint64_t index = 0; index < total; ++index) {
        seen[index].store(0, std::memory_order_relaxed);
    }

    std::atomic<std::uint64_t> consumed{0};
    std::vector<std::thread> producer_threads;
    producer_threads.reserve(producers);
    for (std::size_t producer = 0; producer < producers; ++producer) {
        producer_threads.emplace_back([&, producer]() {
            for (std::uint64_t index = 0; index < items; ++index) {
                const auto value = static_cast<std::uint64_t>(producer) * items + index + 1;
                while (!queue.try_push(value)) {
                    std::this_thread::yield();
                }
            }
        });
    }

    std::vector<std::thread> consumer_threads;
    consumer_threads.reserve(consumers);
    for (std::size_t consumer = 0; consumer < consumers; ++consumer) {
        consumer_threads.emplace_back([&]() {
            for (;;) {
                if (consumed.load(std::memory_order_relaxed) == total) {
                    return;
                }
                std::uint64_t value = 0;
                if (queue.try_pop(value)) {
                    CHECK(value >= 1 && value <= total);
                    seen[value - 1].fetch_add(1, std::memory_order_relaxed);
                    consumed.fetch_add(1, std::memory_order_relaxed);
                } else {
                    std::this_thread::yield();
                }
            }
        });
    }

    for (auto& thread : producer_threads) {
        thread.join();
    }
    for (auto& thread : consumer_threads) {
        thread.join();
    }

    CHECK_EQ(consumed.load(std::memory_order_relaxed), total);
    for (std::uint64_t index = 0; index < total; ++index) {
        CHECK_EQ(seen[index].load(std::memory_order_relaxed), 1u);
    }
}

}

TEST("ёмкость округляется вверх до степени двойки") {
    CHECK_EQ(pp::lab06::round_capacity(1), 1u);
    CHECK_EQ(pp::lab06::round_capacity(2), 2u);
    CHECK_EQ(pp::lab06::round_capacity(3), 4u);
    CHECK_EQ(pp::lab06::round_capacity(5), 8u);
    CHECK_EQ(pp::lab06::round_capacity(129), 256u);

    bool rejected = false;
    try {
        BoundedMpmcQueue queue(0);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    CHECK(rejected);
}

TEST("пустая и полная очередь отказывают, после освобождения принимает снова") {
    BoundedMpmcQueue queue(3);
    CHECK_EQ(queue.capacity(), 4u);
    std::uint64_t value = 0;
    CHECK(!queue.try_pop(value));

    for (std::uint64_t expected = 1; expected <= 4; ++expected) {
        CHECK(queue.try_push(expected));
    }
    CHECK(!queue.try_push(5));

    for (std::uint64_t expected = 1; expected <= 4; ++expected) {
        CHECK(queue.try_pop(value));
        CHECK_EQ(value, expected);
    }
    CHECK(!queue.try_pop(value));
    CHECK(queue.try_push(99));
    CHECK(queue.try_pop(value));
    CHECK_EQ(value, 99u);
}

TEST("кольцевой буфер сохраняет значения на многих оборотах") {
    BoundedMpmcQueue queue(2);
    std::uint64_t value = 0;
    for (std::uint64_t round = 0; round < 2000; ++round) {
        CHECK(queue.try_push(round * 2));
        CHECK(queue.try_push(round * 2 + 1));
        CHECK(!queue.try_push(0));
        CHECK(queue.try_pop(value));
        CHECK_EQ(value, round * 2);
        CHECK(queue.try_pop(value));
        CHECK_EQ(value, round * 2 + 1);
    }
}

TEST("FIFO сохраняется при одновременном производителе и потребителе") {
    const auto result = pp::lab06::run_fifo(20000, 1);
    CHECK_EQ(result.items, 20000u);
    CHECK(result.fifo);
}

TEST("MPMC сохраняет сумму на требуемой матрице потоков и ёмкостей") {
    constexpr std::size_t thread_pairs[][2] = {{1, 1}, {8, 1}, {1, 8}, {3, 5}, {4, 4}};
    constexpr std::size_t capacities[] = {2, 8, 16, 64, 128};
    constexpr std::uint64_t items = 250;

    for (const auto& pair : thread_pairs) {
        for (const auto capacity : capacities) {
            const auto result = pp::lab06::run_queue(pair[0], pair[1], items, capacity);
            const auto total = static_cast<std::uint64_t>(pair[0]) * items;
            CHECK_EQ(result.produced, total);
            CHECK_EQ(result.consumed, total);
            CHECK_EQ(result.push_sum, expected_sum(total));
            CHECK_EQ(result.pop_sum, expected_sum(total));
            CHECK_EQ(result.remaining_sum, 0u);
        }
    }
}

TEST("каждое значение выдано ровно один раз") {
    check_exact_once<BoundedMpmcQueue>(4, 4, 1000, 8);
}

TEST("ёмкость 1 выдерживает MPMC без потерь и дублей") {
    check_exact_once<BoundedMpmcQueue>(4, 4, 1000, 1);
}

TEST("ограниченная очередь сохраняет счётчики при MPMC") {
    const auto result = pp::lab06::run_queue(4, 1, 4000, 4);
    CHECK_EQ(result.capacity, 4u);
    CHECK_EQ(result.produced, 16000u);
    CHECK_EQ(result.consumed, 16000u);
    CHECK_EQ(result.push_sum, expected_sum(16000));
    CHECK_EQ(result.pop_sum, expected_sum(16000));
}

TEST("baseline на мьютексе корректно работает в MPMC-режиме") {
    check_exact_once<BoundedMutexQueue>(4, 4, 500, 8);
}

TEST("bounds проверяет округление, отказы и повторное использование") {
    const auto result = pp::lab06::run_bounds(5);
    CHECK_EQ(result.requested, 5u);
    CHECK_EQ(result.capacity, 8u);
    CHECK_EQ(result.accepted, 8u);
    CHECK(result.full_push_refused);
    CHECK(result.empty_pop_refused);
}

int main() { return mini::run_all(); }
