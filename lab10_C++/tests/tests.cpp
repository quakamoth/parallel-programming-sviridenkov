#include "mini_test.hpp"
#include "pp/solution.hpp"

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <vector>

namespace {

void check_fib(std::uint32_t n, std::size_t threads, pp::SchedulerMode mode) {
    const auto r = pp::run_fib(n, threads, mode);
    CHECK(r.correct);
    CHECK_EQ(r.result, pp::fib_seq(n));
    CHECK_EQ(r.tasks, pp::fib_task_count(n));
    CHECK_EQ(r.pending, 0u);
    CHECK_EQ(r.per_worker.size(), threads);
    if (mode == pp::SchedulerMode::Shared) {
        CHECK_EQ(r.steals, 0u);
        CHECK_EQ(r.attempts, 0u);
    }
}

TEST("owner LIFO, pair push, growth and retained buffers") {
    pp::WorkStealingDeque<int> q;
    CHECK_EQ(q.capacity(), 16u);
    CHECK(q.empty());
    CHECK(!q.pop().has_value());

    for (int i = 1; i <= 40; ++i) {
        q.push(i);
    }
    CHECK(q.growth_count() > 0);
    CHECK(q.capacity() >= 64u);
    CHECK_EQ(q.retained_buffers(), q.growth_count() + 1);
    for (int i = 40; i >= 1; --i) {
        auto v = q.pop();
        CHECK(v.has_value() && *v == i);
    }
    CHECK(q.empty() && !q.pop().has_value());

    pp::WorkStealingDeque<int> q1(1);
    q1.push_pair(1, 2);
    CHECK_EQ(q1.capacity(), 2u);
    auto st = q1.steal();
    CHECK(st.status == pp::StealStatus::Success && st.value == 1);
    CHECK(q1.pop() == 2 && q1.empty());

    for (int i = 1; i <= 100; ++i) {
        q1.push_pair(2 * i - 1, 2 * i);
    }
    CHECK(q1.growth_count() > 1);
    for (int i = 100; i >= 1; --i) {
        CHECK(q1.pop() == 2 * i && q1.pop() == 2 * i - 1);
    }
    CHECK(q1.empty());
}

TEST("thief FIFO and empty status") {
    pp::WorkStealingDeque<int> q;
    CHECK(q.steal().status == pp::StealStatus::Empty);

    for (int i = 1; i <= 20; ++i) {
        q.push(i);
    }
    for (int i = 1; i <= 20; ++i) {
        auto r = q.steal();
        CHECK(r.status == pp::StealStatus::Success && r.value == i);
    }
    CHECK(q.steal().status == pp::StealStatus::Empty);
    CHECK(q.empty() && q.successful_steals() == 20u && q.aborted_steals() == 0u);
}

TEST("last item race has single winner over 100k rounds") {
    constexpr int rounds = 100'000;
    pp::WorkStealingDeque<int> q;
    std::atomic<int> phase{0}, owner_wins{0}, thief_wins{0};
    std::atomic<bool> bad{false};

    std::jthread thief([&] {
        for (int round = 0; round < rounds; ++round) {
            while (phase.load(std::memory_order_acquire) != 2 * round + 1) {
                std::this_thread::yield();
            }
            const auto r = q.steal();
            if (r.status == pp::StealStatus::Success) {
                if (r.value != round + 1) {
                    bad.store(true, std::memory_order_relaxed);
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
        q.push(round + 1);
        phase.store(2 * round + 1, std::memory_order_release);
        if (auto v = q.pop()) {
            if (*v != round + 1) {
                bad.store(true, std::memory_order_relaxed);
            }
            owner_wins.fetch_add(1, std::memory_order_relaxed);
        }
        while (phase.load(std::memory_order_acquire) != 2 * round + 2) {
            std::this_thread::yield();
        }
    }
    thief.join();
    CHECK(!bad.load());
    CHECK_EQ(owner_wins.load() + thief_wins.load(), rounds);
    CHECK(q.empty());
}

TEST("concurrent steal across 1, 2, 4, 7 thieves and edge cases") {
    for (std::size_t thieves : {1u, 2u, 4u, 7u}) {
        const auto r = pp::check_steal(thieves, 200'000);
        CHECK(r.correct);
        CHECK_EQ(r.pushed, std::size_t{200'000});
        CHECK_EQ(r.retrieved, std::size_t{200'000});
        CHECK_EQ(r.unique, std::size_t{200'000});
        CHECK_EQ(r.duplicates, 0u);
        CHECK(r.steals > 0);
    }
    CHECK(pp::check_steal(0, 0).correct);
    CHECK(pp::check_steal(1, 1).sum == 1u);
    CHECK(pp::check_steal(7, 31).correct);

    for (std::size_t ops : {0u, 1u, 16u, 17u, 64u, 1000u}) {
        const auto d = pp::check_deque(ops);
        CHECK(d.lifo && d.empty_pop_null && d.popped == ops && d.grew == (ops > 16u));
    }
}

TEST("spinlock guards critical section cleanly") {
    pp::SpinLock lock;
    std::atomic<bool> start{false};
    std::size_t counter = 0;
    int active = 0;
    bool overlap = false;
    {
        std::vector<std::jthread> pool;
        for (int t = 0; t < 8; ++t) {
            pool.emplace_back([&] {
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                for (int i = 0; i < 5000; ++i) {
                    pp::SpinLockGuard g(lock);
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
    }
    CHECK(!overlap && active == 0 && counter == 40'000u);
}

TEST("fibonacci scheduler works across 1..16 threads, steals, and compares ws vs shared") {
    CHECK_EQ(pp::fib_seq(93), 12'200'160'415'121'876'738ULL);
    CHECK_EQ(pp::fib_task_count(20), 1u);
    CHECK_EQ(pp::fib_task_count(34), 1973u);

    for (std::size_t threads : {1u, 2u, 4u, 8u, 16u}) {
        check_fib(34, threads, pp::SchedulerMode::WorkStealing);
    }
    for (std::uint32_t n : {0u, 1u, 2u, 19u, 20u, 21u, 22u}) {
        check_fib(n, 4, pp::SchedulerMode::WorkStealing);
        check_fib(n, 4, pp::SchedulerMode::Shared);
        check_fib(n, 16, pp::SchedulerMode::WorkStealing);
    }

    for (auto mode : {pp::SchedulerMode::WorkStealing, pp::SchedulerMode::Shared}) {
        for (int iter = 0; iter < 16; ++iter) {
            const auto r = pp::run_fib(34, 16, mode);
            CHECK(r.correct && r.min_per_worker > 0);
            if (mode == pp::SchedulerMode::WorkStealing) {
                CHECK(r.steals > 0);
            }
        }
    }
    for (int iter = 0; iter < 64; ++iter) {
        check_fib(30, 8, pp::SchedulerMode::WorkStealing);
        check_fib(30, 8, pp::SchedulerMode::Shared);
    }

    const auto r44 = pp::run_fib(44, 16);
    CHECK(r44.correct && r44.steals > 0 && r44.min_per_worker > 0);

    const auto ws = pp::bench_fib(36, 8, pp::SchedulerMode::WorkStealing);
    const auto shared = pp::bench_fib(36, 8, pp::SchedulerMode::Shared);
    CHECK(ws.correct && shared.correct && ws.tasks == shared.tasks);
    CHECK(ws.steals > 0 && shared.steals == 0u);
    std::fprintf(stderr, "  bench n=36 threads=8: ws %.6f s, shared %.6f s\n",
                 ws.seconds, shared.seconds);
}

}  // namespace

int main() { return mini::run_all(); }
