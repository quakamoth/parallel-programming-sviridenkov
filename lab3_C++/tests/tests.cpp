#include "mini_test.hpp"
#include "pp/bench.hpp"
#include "pp/lab03.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {

template <typename Predicate>
bool wait_until(Predicate&& predicate, std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!predicate()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

}

TEST("condvar: предикат ждёт, пока условие не станет истинным") {
    pp::lab03::Mutex mutex;
    pp::lab03::CondVar cond;
    bool ready = false;

    std::thread producer([&mutex, &cond, &ready]() {
        {
            pp::lab03::MutexGuard guard(mutex);
            ready = true;
        }
        cond.notify_one();
    });

    pp::lab03::MutexGuard guard(mutex);
    cond.wait(guard, [&ready]() { return ready; });
    CHECK(ready);
    guard.unlock();
    producer.join();
}

TEST("condvar: ложное пробуждение не выводит из цикла") {
    pp::lab03::Mutex mutex;
    pp::lab03::CondVar cond;
    bool ready = false;

    pp::lab03::MutexGuard guard(mutex);
    cond.notify_all();
    cond.notify_all();

    std::thread producer([&mutex, &cond, &ready]() {
        {
            pp::lab03::MutexGuard inner(mutex);
            ready = true;
        }
        cond.notify_all();
    });

    cond.wait(guard, [&ready]() { return ready; });
    CHECK(ready);
    guard.unlock();
    producer.join();
}

TEST("condvar: notify_one будит ровно одного ожидающего") {
    constexpr uint32_t waiter_count = 8;
    pp::lab03::Mutex mutex;
    pp::lab03::CondVar cond;
    std::atomic<uint32_t> woken{0};

    std::vector<std::thread> workers;
    workers.reserve(waiter_count);
    for (uint32_t i = 0; i < waiter_count; ++i) {
        workers.emplace_back([&mutex, &cond, &woken]() {
            pp::lab03::MutexGuard guard(mutex);
            cond.wait(guard);
            woken.fetch_add(1, std::memory_order_relaxed);
        });
    }

    const bool registered = wait_until([&cond, waiter_count]() {
        return cond.waiters() == waiter_count;
    });
    cond.notify_one();
    const bool one_woken = wait_until([&woken]() {
        return woken.load(std::memory_order_relaxed) == 1;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const auto after_one = woken.load(std::memory_order_relaxed);

    cond.notify_all();
    for (auto& worker : workers) {
        worker.join();
    }

    CHECK(registered);
    CHECK(one_woken);
    CHECK_EQ(after_one, 1u);
    CHECK_EQ(woken.load(std::memory_order_relaxed), waiter_count);
    CHECK_EQ(cond.waiters(), 0u);
}

TEST("condvar: notify_all будит более 64 ожидающих") {
    constexpr uint32_t waiter_count = 96;
    pp::lab03::Mutex mutex;
    pp::lab03::CondVar cond;
    std::atomic<uint32_t> woken{0};

    std::vector<std::thread> workers;
    workers.reserve(waiter_count);
    for (uint32_t i = 0; i < waiter_count; ++i) {
        workers.emplace_back([&mutex, &cond, &woken]() {
            pp::lab03::MutexGuard guard(mutex);
            cond.wait(guard);
            woken.fetch_add(1, std::memory_order_relaxed);
        });
    }

    const bool registered = wait_until([&cond, waiter_count]() {
        return cond.waiters() == waiter_count;
    });
    cond.notify_all();
    for (auto& worker : workers) {
        worker.join();
    }

    CHECK(registered);
    CHECK_EQ(woken.load(std::memory_order_relaxed), waiter_count);
    CHECK_EQ(cond.waiters(), 0u);
}

TEST("condvar: повторные поколения сохраняют уведомления") {
    constexpr uint32_t waiter_count = 8;
    constexpr uint32_t rounds = 500;
    pp::lab03::Mutex mutex;
    pp::lab03::CondVar cond;
    uint32_t value = 0;
    std::atomic<uint32_t> completed{0};

    std::vector<std::thread> workers;
    workers.reserve(waiter_count);
    for (uint32_t i = 0; i < waiter_count; ++i) {
        workers.emplace_back([&mutex, &cond, &value, &completed, rounds]() {
            pp::lab03::MutexGuard guard(mutex);
            cond.wait(guard, [&value, rounds]() { return value == rounds; });
            completed.fetch_add(1, std::memory_order_relaxed);
        });
    }

    for (uint32_t round = 1; round <= rounds; ++round) {
        {
            pp::lab03::MutexGuard guard(mutex);
            value = round;
        }
        cond.notify_all();
    }
    for (auto& worker : workers) {
        worker.join();
    }

    CHECK_EQ(completed.load(std::memory_order_relaxed), waiter_count);
    CHECK_EQ(cond.generation(), rounds);
    CHECK_EQ(cond.waiters(), 0u);
}

TEST("semaphore: внутрь не заходит больше, чем разрешений") {
    const auto result = pp::lab03::run_semaphore(8, 3, 2000);
    CHECK_EQ(result.total, 16000u);
    CHECK_EQ(result.expected, 16000u);
    CHECK(result.max_inside <= 3);
    CHECK_EQ(result.permits, 3u);
}

TEST("semaphore: try_acquire уважает лимит и не блокируется") {
    pp::lab03::Semaphore semaphore(1);
    CHECK(semaphore.try_acquire());
    CHECK(!semaphore.try_acquire());
    semaphore.release();
    CHECK(semaphore.try_acquire());
    semaphore.release();
    CHECK_EQ(semaphore.available(), 1u);
}

TEST("barrier: ровно один лидер на фазу и ноль нарушений") {
    const auto result = pp::lab03::run_barrier(8, 200);
    CHECK_EQ(result.leaders, 200u);
    CHECK_EQ(result.expected_leaders, 200u);
    CHECK_EQ(result.violations, 0u);
}

TEST("barrier: 5000 фаз сохраняют точное поколение") {
    const auto result = pp::lab03::run_barrier(8, 5000);
    CHECK_EQ(result.leaders, 5000u);
    CHECK_EQ(result.expected_leaders, 5000u);
    CHECK_EQ(result.violations, 0u);
}

TEST("barrier: один участник не блокируется и всегда лидер") {
    pp::lab03::Barrier barrier(1);
    CHECK(barrier.arrive_and_wait());
    CHECK(barrier.arrive_and_wait());
    CHECK_EQ(barrier.generation(), 2u);
}

TEST("latch: ожидающие не просыпаются раньше обнуления") {
    const auto result = pp::lab03::run_latch(8);
    CHECK_EQ(result.threads, 8u);
    CHECK_EQ(result.completed, 8u);
}

TEST("latch: нулевой открыт сразу, try_wait не блокируется") {
    pp::lab03::Latch latch(0);
    CHECK(latch.try_wait());
    latch.wait();
    CHECK_EQ(latch.remaining(), 0u);

    pp::lab03::Latch closed(2);
    CHECK(!closed.try_wait());
    closed.count_down(1);
    CHECK(!closed.try_wait());
    closed.count_down(1);
    CHECK(closed.try_wait());
}

TEST("queue: ничего не теряется и сумма сходится") {
    const auto result = pp::lab03::run_queue(1, 1, 1000, 16);
    CHECK_EQ(result.produced, 1000u);
    CHECK_EQ(result.consumed, 1000u);
    CHECK_EQ(result.sum, result.expected_sum);
}

TEST("queue: ёмкость 1 и перекос 8 производителей на 1 потребителя") {
    const auto narrow = pp::lab03::run_queue(1, 1, 500, 1);
    CHECK_EQ(narrow.consumed, 500u);
    CHECK_EQ(narrow.sum, narrow.expected_sum);

    const auto skewed = pp::lab03::run_queue(8, 1, 800, 2);
    CHECK_EQ(skewed.consumed, 800u);
    CHECK_EQ(skewed.sum, skewed.expected_sum);
}

TEST("queue: закрытие освобождает потребителей") {
    pp::lab03::BoundedQueue<int> queue(4);
    CHECK(queue.push(42));
    queue.close();

    int value = 0;
    CHECK(queue.pop(value));
    CHECK_EQ(value, 42);
    CHECK(!queue.pop(value));
    CHECK(!queue.push(1));
}

TEST("queue: шторм ложных оповещений не теряет элементы") {
    const auto result = pp::lab03::run_notify_storm(4, 5000);
    CHECK_EQ(result.consumed, result.expected);
    CHECK(result.notifications > 0);
}

TEST("queue: пропускная способность положительна") {
    const auto result = pp::lab03::run_bench_queue(2, 2, 20000, 64);
    CHECK_EQ(result.items, 20000u);
    CHECK(result.items_per_sec > 0.0);
}

int main() {
    return mini::run_all();
}
