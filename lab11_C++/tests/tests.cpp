#include "mini_test.hpp"
#include "pp/solution.hpp"

#include <atomic>
#include <chrono>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

pp::Task<int> add_coro(int a, int b) {
    co_return a + b;
}

pp::Task<void> void_coro(std::atomic<int>& counter) {
    counter.fetch_add(1, std::memory_order_relaxed);
    co_return;
}

pp::Task<std::uint64_t> await_future_coro(pp::SharedFuture<std::uint64_t> fut,
                                          pp::CoroutineExecutor& exec) {
    const auto v = co_await fut.resume_on(exec);
    co_return v * 2;
}

TEST("promise доставляет значение всем ожидающим и опоздавшему") {
    for (std::size_t waiters : {1u, 2u, 8u, 32u}) {
        const auto rep = pp::run_future_scenario(waiters);
        CHECK_EQ(rep.waiters, waiters);
        CHECK_EQ(rep.expected_waiters, waiters);
        CHECK(rep.all_got_value);
        CHECK(rep.second_set_refused);
        CHECK(rep.error_propagated);
    }
}

TEST("promise с нулём ожидающих и быстрый возврат опоздавшему") {
    const auto rep = pp::run_future_scenario(0);
    CHECK_EQ(rep.waiters, std::size_t{0});
    CHECK(rep.all_got_value);
    CHECK(rep.second_set_refused);
    CHECK(rep.error_propagated);
}

TEST("повторная установка ошибки в promise отвергается") {
    pp::Promise<int> p;
    auto f = p.get_future();
    p.set_exception(std::make_exception_ptr(std::runtime_error("first")));
    bool refused = false;
    try {
        p.set_exception(std::make_exception_ptr(std::runtime_error("second")));
    } catch (const pp::PromiseAlreadySatisfiedError&) {
        refused = true;
    }
    CHECK(refused);
    CHECK(!p.try_set_value(10));

    bool caught = false;
    try {
        (void)f.get();
    } catch (const std::runtime_error& e) {
        caught = std::string(e.what()) == "first";
    }
    CHECK(caught);
}

TEST("разрушение невыполненного promise доносит BrokenPromiseError") {
    pp::SharedFuture<int> fut = []() {
        pp::Promise<int> p;
        return p.get_future();
    }();
    bool broken = false;
    try {
        (void)fut.get();
    } catch (const pp::BrokenPromiseError&) {
        broken = true;
    }
    CHECK(broken);
}

TEST("Promise<void> и Task<void> работают корректно") {
    pp::Promise<void> p;
    auto f = p.get_future();
    p.set_value();
    CHECK(f.is_ready());
    f.get();
    CHECK(!p.try_set_value());

    pp::CoroutineExecutor exec(2);
    std::atomic<int> counter{0};
    auto sf = pp::spawn(exec, void_coro(counter));
    sf.get();
    CHECK_EQ(counter.load(), 1);
}

TEST("ленивая корутина не выполняется до запуска") {
    std::atomic<int> step{0};
    auto make = [&]() -> pp::Task<int> {
        step.store(1, std::memory_order_relaxed);
        const int v = co_await add_coro(20, 22);
        step.store(2, std::memory_order_relaxed);
        co_return v;
    };
    auto task = make();
    CHECK_EQ(step.load(), 0);
    const int res = task.sync_wait();
    CHECK_EQ(step.load(), 2);
    CHECK_EQ(res, 42);
}

TEST("корутина может ожидать SharedFuture с переносом на CoroutineExecutor") {
    pp::CoroutineExecutor exec(2);
    pp::Promise<std::uint64_t> p;
    auto fut = p.get_future();
    auto res_fut = pp::spawn(exec, await_future_coro(fut, exec));
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    p.set_value(21);
    CHECK_EQ(res_fut.get(), std::uint64_t{42});
}

TEST("co_await executor.schedule() переносит корутину на поток пула") {
    pp::CoroutineExecutor exec(2);
    const std::thread::id caller_id = std::this_thread::get_id();
    auto moved_task = [&exec]() -> pp::Task<std::thread::id> {
        co_await exec.schedule();
        co_return std::this_thread::get_id();
    };
    auto f = pp::spawn(exec, moved_task());
    CHECK(f.get() != caller_id);
}

TEST("цепочка ожиданий корректна на малых и больших глубинах") {
    for (std::size_t depth : {0u, 1u, 2u, 10u, 500u, 2000u}) {
        const auto rep = pp::run_chain_scenario(depth);
        CHECK_EQ(rep.result, static_cast<std::uint64_t>(depth));
        CHECK_EQ(rep.expected, static_cast<std::uint64_t>(depth));
    }
}

#if defined(__SANITIZE_THREAD__)
#define PP_RUNNING_UNDER_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define PP_RUNNING_UNDER_TSAN 1
#endif
#endif

TEST("симметричная передача управления выдерживает 100000 звеньев без переполнения стека") {
#ifdef PP_RUNNING_UNDER_TSAN
    // Под TSan инструментирование __tsan_func_exit отключает оптимизацию tail-call
    // для symmetric transfer, поэтому ограничиваем глубину проверяемой в задании 2000.
    const auto rep = pp::run_chain_scenario(2000);
    CHECK_EQ(rep.result, std::uint64_t{2000});
#else
    const auto rep = pp::run_chain_scenario(100000);
    CHECK_EQ(rep.result, std::uint64_t{100000});
#endif
}

TEST("передача ошибки через цепочку корутин сохраняет сообщение") {
    for (std::size_t depth : {0u, 1u, 10u, 200u, 2000u}) {
        const auto rep = pp::run_error_scenario(depth);
        CHECK(rep.propagated);
        CHECK(rep.message == "error at chain bottom");
    }
}

TEST("параллельный исполнитель даёт точную сумму и истинную одновременность") {
    const auto rep_4k = pp::run_parallel_scenario(4000, 4);
    CHECK_EQ(rep_4k.sum, std::uint64_t{13606829499882125121ULL});
    CHECK_EQ(rep_4k.expected, std::uint64_t{13606829499882125121ULL});
    CHECK(rep_4k.peak_concurrency > 1);
    CHECK(rep_4k.peak_concurrency <= 4);

    for (std::size_t threads : {1u, 2u, 4u, 8u}) {
        const auto rep = pp::run_parallel_scenario(1000, threads);
        CHECK_EQ(rep.sum, rep.expected);
        CHECK(rep.peak_concurrency >= 1);
        CHECK(rep.peak_concurrency <= threads);
    }

    const auto empty = pp::run_parallel_scenario(0, 4);
    CHECK_EQ(empty.sum, std::uint64_t{0});
    CHECK_EQ(empty.expected, std::uint64_t{0});
    CHECK_EQ(empty.peak_concurrency, std::size_t{0});
}

TEST("отлов некорректного числа потоков") {
    bool threw = false;
    try {
        (void)pp::run_parallel_scenario(10, 0);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    CHECK(threw);
}

TEST("bench возвращает корректный и валидный результат") {
    const auto rep = pp::run_bench_scenario(1000, 4);
    CHECK(rep.correct);
    CHECK(rep.seconds > 0.0);
    CHECK(rep.tasks_per_sec > 0.0);
}

}  // namespace

int main() {
    return mini::run_all();
}
