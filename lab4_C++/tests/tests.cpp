#include "mini_test.hpp"
#include "pp/bench.hpp"
#include "pp/lab04.hpp"

#include <atomic>
#include <chrono>
#include <stdexcept>
#include <thread>

TEST("pool: все задачи выполняются") {
    const auto result = pp::lab04::run_sum(4, 1000);
    CHECK_EQ(result.completed, 1000u);
    CHECK_EQ(result.expected, 1000u);
    CHECK_EQ(result.rejected, 0u);
}

TEST("pool: пул без задач не зависает") {
    const auto result = pp::lab04::run_sum(2, 0);
    CHECK_EQ(result.completed, 0u);
    CHECK_EQ(result.expected, 0u);
}

TEST("pool: 17 потоков и одна задача") {
    const auto result = pp::lab04::run_sum(17, 1);
    CHECK_EQ(result.completed, 1u);
}

TEST("pool: 100 работников и корректное завершение") {
    const auto result = pp::lab04::run_sum(100, 10000);
    CHECK_EQ(result.completed, 10000u);
    CHECK_EQ(result.total, 10000u);
    CHECK_EQ(result.rejected, 0u);
}

TEST("pool: растущая очередь не теряет 70000 задач") {
    std::atomic<bool> started{false};
    std::atomic<bool> release{false};
    std::atomic<uint64_t> completed{0};
    pp::lab04::ThreadPool pool(1);

    CHECK(pool.submit([&started, &release](std::stop_token) {
        started.store(true);
        while (!release.load()) {
            std::this_thread::yield();
        }
    }));

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!started.load() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    const bool worker_started = started.load();

    bool accepted = true;
    for (uint64_t i = 0; i < 70000; ++i) {
        accepted = pool.submit([&completed](std::stop_token) {
                       completed.fetch_add(1, std::memory_order_relaxed);
                   }) &&
                   accepted;
    }
    release.store(true);
    pool.shutdown(true);
    CHECK(worker_started);
    CHECK(accepted);
    CHECK_EQ(completed.load(), 70000u);
}

TEST("pool: исключение обычной задачи не убивает работника") {
    std::atomic<uint64_t> completed{0};
    pp::lab04::ThreadPool pool(1);

    CHECK(pool.submit([](std::stop_token) { throw std::runtime_error("сбой задачи"); }));
    CHECK(pool.submit([&completed](std::stop_token) {
        completed.fetch_add(1, std::memory_order_relaxed);
    }));
    pool.shutdown(true);

    CHECK_EQ(completed.load(), 1u);
    CHECK(pool.stopped());
}

TEST("futures: сумма результатов сходится") {
    const auto result = pp::lab04::run_futures(4, 500);
    CHECK_EQ(static_cast<uint64_t>(result.sum), 125250u);
    CHECK_EQ(result.expected, 125250);
    CHECK_EQ(result.abandoned, 0u);
}

TEST("futures: реестр не теряет 70000 результатов") {
    const auto result = pp::lab04::run_futures(4, 70000);
    CHECK_EQ(static_cast<uint64_t>(result.sum), 2450035000u);
    CHECK_EQ(result.expected, 2450035000);
    CHECK_EQ(result.abandoned, 0u);
}

TEST("futures: get() не зависает, если пул остановлен до выполнения") {
    pp::lab04::ThreadPool pool(1);

    pool.submit([](std::stop_token) { std::this_thread::sleep_for(std::chrono::milliseconds(50)); });

    auto future = pool.submit_value([](std::stop_token) { return 42; });
    pool.shutdown(false);

    const auto value = future.get();
    CHECK(!value.has_value());
    CHECK(future.abandoned());
}

TEST("futures: исключение задачи доходит до ожидающего, поток выживает") {
    pp::lab04::ThreadPool pool(1);
    auto future = pool.submit_value([](std::stop_token) -> int {
        throw std::runtime_error("сбой внутри задачи");
    });

    bool caught = false;
    try {
        (void)future.get();
    } catch (const std::runtime_error&) {
        caught = true;
    }
    CHECK(caught);

    auto next = pool.submit_value([](std::stop_token) { return 7; });
    CHECK_EQ(next.get().value_or(0), 7);
}

TEST("shutdown(true): накопленные задачи дорабатываются") {
    std::atomic<uint64_t> completed{0};
    pp::lab04::ThreadPool pool(2);
    for (int i = 0; i < 50; ++i) {
        CHECK(pool.submit([&completed](std::stop_token) {
            completed.fetch_add(1, std::memory_order_relaxed);
        }));
    }
    pool.shutdown(true);
    CHECK_EQ(completed.load(), 50u);
    CHECK(pool.stopped());
}

TEST("shutdown(false): остановка быстрая, потому что задачи слушают отмену") {
    const auto result = pp::lab04::run_shutdown(4, 100, 300, false);
    CHECK(result.elapsed_ms < 2000.0);
}

TEST("shutdown: повторный вызов безопасен") {
    pp::lab04::ThreadPool pool(2);
    pool.shutdown(true);
    pool.shutdown(true);
    pool.shutdown(false);
    CHECK(pool.stopped());
}

TEST("shutdown: submit после остановки возвращает отказ") {
    const auto result = pp::lab04::run_reject(2);
    CHECK_EQ(result.accepted_before, 1u);
    CHECK_EQ(result.accepted_after, 0u);
    CHECK(result.rejected);
}

TEST("cancel: задача видит stop_requested и завершается раньше срока") {
    std::atomic<bool> saw_cancel{false};
    std::atomic<bool> started{false};
    pp::lab04::ThreadPool pool(1);

    pool.submit([&saw_cancel, &started](std::stop_token token) {
        started.store(true);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < deadline) {
            if (token.stop_requested()) {
                saw_cancel.store(true);
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    });

    while (!started.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    const auto start = std::chrono::steady_clock::now();
    pool.shutdown(false);
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    CHECK(saw_cancel.load());
    CHECK(elapsed < 2000);
}

TEST("nested: дерево глубины 10 целиком проходит на одном потоке") {
    const auto result = pp::lab04::run_nested(1, 10);
    CHECK_EQ(result.expected, 1023u);
    CHECK_EQ(result.completed, result.expected);
}

TEST("nested: то же на четырёх потоках") {
    const auto result = pp::lab04::run_nested(4, 10);
    CHECK_EQ(result.completed, result.expected);
}

TEST("nested: глубина 0 не выполняет задач") {
    const auto result = pp::lab04::run_nested(1, 0);
    CHECK_EQ(result.completed, 0u);
    CHECK_EQ(result.expected, 0u);
}

TEST("nested: дерево глубиной 14 проходит на 1, 4 и 8 потоках") {
    for (const uint32_t workers : {1u, 4u, 8u}) {
        const auto result = pp::lab04::run_nested(workers, 14);
        CHECK_EQ(result.expected, 16383u);
        CHECK_EQ(result.completed, result.expected);
    }
}

TEST("nested: неподдерживаемая глубина отклоняется") {
    bool caught = false;
    try {
        (void)pp::lab04::run_nested(1, 63);
    } catch (const std::invalid_argument&) {
        caught = true;
    }
    CHECK(caught);
}

TEST("bench: задачи выполняются с положительной пропускной способностью") {
    const auto result = pp::lab04::run_bench(4, 20000);
    CHECK_EQ(result.tasks, 20000u);
    CHECK(result.tasks_per_sec > 0.0);
}

int main() {
    return mini::run_all();
}
