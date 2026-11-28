#include "pp/baseline_queue.hpp"
#include "pp/solution.hpp"

#include <atomic>
#include <chrono>
#include <limits>
#include <stdexcept>
#include <stop_token>
#include <thread>
#include <vector>

namespace pp::lab06 {

namespace {

using Clock = std::chrono::steady_clock;

template <typename Queue>
QueueResult run_queue_impl(std::size_t producers, std::size_t consumers,
                           std::uint64_t items, std::size_t requested_capacity) {
    if (producers == 0 || consumers == 0) {
        throw std::invalid_argument("число производителей и потребителей должно быть больше нуля");
    }

    const auto producer_count = static_cast<std::uint64_t>(producers);
    if (items != 0 && producer_count > std::numeric_limits<std::uint64_t>::max() / items) {
        throw std::overflow_error("слишком большое общее число элементов");
    }
    const auto total = producer_count * items;
    Queue queue(requested_capacity);

    if (total == 0) {
        return QueueResult{.capacity = queue.capacity()};
    }

    struct alignas(kCacheLineSize) WorkerStats {
        std::uint64_t count{0};
        std::uint64_t sum{0};
        std::uint64_t retries{0};
    };

    std::vector<WorkerStats> prod_stats(producers);
    std::vector<WorkerStats> cons_stats(consumers);
    alignas(kCacheLineSize) std::atomic<std::size_t> active_producers{producers};
    alignas(kCacheLineSize) std::atomic<std::uint64_t> consumed{0};

    std::vector<std::jthread> producer_threads;
    std::vector<std::jthread> consumer_threads;
    producer_threads.reserve(producers);
    consumer_threads.reserve(consumers);
    for (std::size_t producer = 0; producer < producers; ++producer) {
        producer_threads.emplace_back([&, producer, items](std::stop_token stop) {
            auto& stats = prod_stats[producer];
            for (std::uint64_t index = 0; index < items; ++index) {
                if (stop.stop_requested()) {
                    break;
                }
                const auto value = static_cast<std::uint64_t>(producer) * items + index + 1;
                while (!queue.try_push(value)) {
                    if (stop.stop_requested()) {
                        active_producers.fetch_sub(1, std::memory_order_release);
                        return;
                    }
                    ++stats.retries;
                    std::this_thread::yield();
                }
                ++stats.count;
                stats.sum += value;
            }
            active_producers.fetch_sub(1, std::memory_order_release);
        });
    }

    for (std::size_t consumer = 0; consumer < consumers; ++consumer) {
        consumer_threads.emplace_back([&, consumer](std::stop_token stop) {
            auto& stats = cons_stats[consumer];
            for (;;) {
                if (stop.stop_requested() ||
                    consumed.load(std::memory_order_relaxed) == total) {
                    return;
                }
                std::uint64_t value = 0;
                if (queue.try_pop(value)) {
                    stats.sum += value;
                    ++stats.count;
                    consumed.fetch_add(1, std::memory_order_relaxed);
                } else if (active_producers.load(std::memory_order_acquire) == 0) {
                    if (queue.try_pop(value)) {
                        stats.sum += value;
                        ++stats.count;
                        consumed.fetch_add(1, std::memory_order_relaxed);
                    } else {
                        return;
                    }
                } else {
                    ++stats.retries;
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

    std::uint64_t remaining_sum = 0;
    std::uint64_t value = 0;
    while (queue.try_pop(value)) {
        remaining_sum += value;
    }

    std::uint64_t produced_count = 0;
    std::uint64_t push_sum = 0;
    std::uint64_t push_retries = 0;
    for (const auto& stats : prod_stats) {
        produced_count += stats.count;
        push_sum += stats.sum;
        push_retries += stats.retries;
    }

    std::uint64_t consumed_count = 0;
    std::uint64_t pop_sum = 0;
    std::uint64_t pop_retries = 0;
    for (const auto& stats : cons_stats) {
        consumed_count += stats.count;
        pop_sum += stats.sum;
        pop_retries += stats.retries;
    }

    if (produced_count != total || consumed_count != total) {
        throw std::logic_error("очередь потеряла или продублировала элементы");
    }

    return QueueResult{
        .produced = produced_count,
        .consumed = consumed_count,
        .push_sum = push_sum,
        .pop_sum = pop_sum,
        .remaining_sum = remaining_sum,
        .push_retries = push_retries,
        .pop_retries = pop_retries,
        .capacity = queue.capacity(),
    };
}

}

QueueResult run_queue(std::size_t producers, std::size_t consumers,
                      std::uint64_t items, std::size_t capacity) {
    return run_queue_impl<BoundedMpmcQueue>(producers, consumers, items, capacity);
}

QueueResult run_stress(std::size_t producers, std::size_t consumers,
                       std::uint64_t items) {
    return run_queue_impl<BoundedMpmcQueue>(producers, consumers, items, 64);
}

BoundsResult run_bounds(std::size_t requested) {
    BoundedMpmcQueue queue(requested);
    std::uint64_t value = 0;
    const bool empty_pop_refused = !queue.try_pop(value);

    std::size_t accepted = 0;
    while (queue.try_push(static_cast<std::uint64_t>(accepted) + 1)) {
        ++accepted;
    }
    const bool full_push_refused = !queue.try_push(static_cast<std::uint64_t>(accepted) + 1);

    for (std::size_t expected = 1; expected <= accepted; ++expected) {
        if (!queue.try_pop(value) || value != expected) {
            throw std::logic_error("нарушен порядок при проверке границ");
        }
    }
    if (!queue.try_push(static_cast<std::uint64_t>(accepted) + 1)) {
        throw std::logic_error("очередь не приняла элемент после опустошения");
    }
    if (!queue.try_pop(value) || value != static_cast<std::uint64_t>(accepted) + 1 ||
        queue.try_pop(value)) {
        throw std::logic_error("очередь некорректно работает после повторного заполнения");
    }

    return BoundsResult{
        .requested = requested,
        .capacity = queue.capacity(),
        .accepted = accepted,
        .full_push_refused = full_push_refused,
        .empty_pop_refused = empty_pop_refused,
    };
}

FifoResult run_fifo(std::uint64_t items, std::size_t capacity) {
    BoundedMpmcQueue queue(capacity);
    std::thread producer([&]() {
        for (std::uint64_t index = 0; index < items; ++index) {
            const auto value = index + 1;
            while (!queue.try_push(value)) {
                std::this_thread::yield();
            }
        }
    });

    bool fifo = true;
    for (std::uint64_t index = 0; index < items; ++index) {
        const std::uint64_t expected = index + 1;
        std::uint64_t value = 0;
        while (!queue.try_pop(value)) {
            std::this_thread::yield();
        }
        if (value != expected) {
            fifo = false;
        }
    }
    producer.join();

    std::uint64_t extra = 0;
    if (queue.try_pop(extra)) {
        fifo = false;
    }
    return FifoResult{.items = items, .fifo = fifo};
}

BenchResult run_bench(std::string_view algorithm, std::size_t producers,
                      std::size_t consumers, std::uint64_t items,
                      std::size_t capacity) {
    const auto start = Clock::now();
    QueueResult result;
    if (algorithm == "mpmc") {
        result = run_queue(producers, consumers, items, capacity);
    } else if (algorithm == "mutex") {
        result = run_queue_impl<BoundedMutexQueue>(producers, consumers, items, capacity);
    } else {
        throw std::invalid_argument("ожидалось mpmc|mutex");
    }

    const auto seconds = std::chrono::duration<double>(Clock::now() - start).count();
    return BenchResult{
        .items = result.consumed,
        .seconds = seconds,
        .items_per_sec = seconds > 0.0 ? static_cast<double>(result.consumed) / seconds : 0.0,
    };
}

}
