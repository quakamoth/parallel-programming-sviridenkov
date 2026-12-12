#include "mini_test.hpp"
#include "pp/solution.hpp"

#include <atomic>
#include <chrono>
#include <stdexcept>
#include <string>
#include <thread>

namespace {

pp::Task<int> add_coro(int a, int b) { co_return a + b; }

pp::Task<void> bump_coro(std::atomic<int>& counter) {
    counter.fetch_add(1, std::memory_order_relaxed);
    co_return;
}

pp::Task<int> lazy_coro(std::atomic<int>& step) {
    step.store(1, std::memory_order_relaxed);
    const int v = co_await add_coro(20, 22);
    step.store(2, std::memory_order_relaxed);
    co_return v;
}

pp::Task<std::uint64_t> await_future_coro(pp::SharedFuture<std::uint64_t> fut,
                                          pp::CoroutineExecutor& exec) {
    co_return (co_await fut.resume_on(exec)) * 2;
}

pp::Task<std::thread::id> moved_coro(pp::CoroutineExecutor& exec) {
    co_await exec.schedule();
    co_return std::this_thread::get_id();
}

TEST("promise wakes all waiters and late comer") {
    for (std::size_t waiters : {0u, 1u, 2u, 8u, 32u}) {
        const auto r = pp::check_future_promise(waiters);
        CHECK_EQ(r.waiters, waiters);
        CHECK(r.all_got_value);
        CHECK(r.second_set_refused);
        CHECK(r.error_propagated);
    }
}

TEST("second error and abandoned promise fail as specified") {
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
    CHECK(!p.try_set_value(1));

    bool caught = false;
    try {
        (void)f.get();
    } catch (const std::runtime_error& e) {
        caught = std::string(e.what()) == "first";
    }
    CHECK(caught);

    auto broken_future = [] {
        pp::Promise<int> dead;
        return dead.get_future();
    }();
    bool broken = false;
    try {
        (void)broken_future.get();
    } catch (const pp::BrokenPromiseError&) {
        broken = true;
    }
    CHECK(broken);
}

TEST("void promise and task work across executor") {
    pp::Promise<void> p;
    auto f = p.get_future();
    p.set_value();
    CHECK(f.is_ready());
    f.get();
    CHECK(!p.try_set_value());

    pp::CoroutineExecutor exec(2);
    std::atomic<int> count{0};
    pp::spawn(exec, bump_coro(count)).get();
    CHECK_EQ(count.load(), 1);
}

TEST("task is lazy and can co_await future or schedule on pool") {
    std::atomic<int> step{0};
    auto lazy = lazy_coro(step);
    CHECK_EQ(step.load(), 0);
    CHECK_EQ(lazy.sync_wait(), 42);
    CHECK_EQ(step.load(), 2);

    pp::CoroutineExecutor exec(2);
    pp::Promise<std::uint64_t> p;
    auto sf = pp::spawn(exec, await_future_coro(p.get_future(), exec));
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    p.set_value(21);
    CHECK_EQ(sf.get(), std::uint64_t{42});

    const auto caller = std::this_thread::get_id();
    auto moved = pp::spawn(exec, moved_coro(exec));
    CHECK(moved.get() != caller);
}

#if defined(__SANITIZE_THREAD__)
#define PP_RUNNING_UNDER_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define PP_RUNNING_UNDER_TSAN 1
#endif
#endif

TEST("coroutine chains pass deep nesting and propagate errors") {
    for (std::size_t depth : {0u, 1u, 2u, 10u, 500u, 2000u}) {
        const auto c = pp::measure_chain(depth);
        CHECK_EQ(c.result, static_cast<std::uint64_t>(depth));
        const auto e = pp::check_error_chain(depth);
        CHECK(e.propagated);
        CHECK(e.message == "error at chain bottom");
    }
#ifdef PP_RUNNING_UNDER_TSAN
    // TSan отключает tail-call для symmetric transfer, поэтому выше 2000 проверяем без санитайзера.
    CHECK_EQ(pp::measure_chain(2000).result, std::uint64_t{2000});
#else
    CHECK_EQ(pp::measure_chain(100000).result, std::uint64_t{100000});
#endif
}

TEST("parallel batch achieves real concurrency and exact sum") {
    const auto r = pp::run_parallel_tasks(4000, 4);
    CHECK_EQ(r.sum, std::uint64_t{13606829499882125121ULL});
    CHECK(r.peak_concurrency > 1 && r.peak_concurrency <= 4);

    for (std::size_t threads : {1u, 2u, 4u, 8u}) {
        const auto p = pp::run_parallel_tasks(1000, threads);
        CHECK_EQ(p.sum, p.expected);
        CHECK(p.peak_concurrency >= 1 && p.peak_concurrency <= threads);
    }

    CHECK_EQ(pp::run_parallel_tasks(0, 4).sum, std::uint64_t{0});

    bool threw = false;
    try {
        (void)pp::run_parallel_tasks(10, 0);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    CHECK(threw);
}

TEST("bench returns valid metrics") {
    const auto b = pp::bench_executor(1000, 4);
    CHECK(b.correct);
    CHECK(b.seconds > 0.0);
    CHECK(b.tasks_per_sec > 0.0);
}

}  // namespace

int main() {
    return mini::run_all();
}
