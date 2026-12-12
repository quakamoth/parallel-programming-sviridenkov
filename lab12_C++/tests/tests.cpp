#include "mini_test.hpp"
#include "pp/solution.hpp"

#include <atomic>
#include <chrono>
#include <thread>
#include <utility>

namespace {

TEST("channel drains remaining items after close and rejects sends") {
    pp::BoundedChannel<int> ch(4);
    CHECK(ch.try_send(1));
    CHECK(ch.try_send(2));
    CHECK(ch.try_send(3));
    CHECK(ch.try_send(4));
    CHECK(!ch.try_send(5));
    ch.close();
    CHECK(!ch.try_send(6));
    CHECK(!ch.send(7));

    CHECK(ch.receive() == 1);
    CHECK(ch.try_receive() == 2);
    CHECK(ch.receive() == 3);
    CHECK(ch.receive() == 4);
    CHECK(!ch.receive().has_value());
    CHECK(!ch.try_receive().has_value());
}

TEST("zero capacity rendezvous hands off directly") {
    pp::BoundedChannel<int> ch(0);
    CHECK(!ch.try_send(1));

    int got = 0;
    std::jthread consumer([&] {
        if (auto v = ch.receive()) {
            got = *v;
        }
        CHECK(!ch.receive().has_value());
    });
    CHECK(ch.send(77));
    ch.close();
    consumer.join();
    CHECK_EQ(got, 77);
    CHECK(ch.send_blocks() >= 1);
}

TEST("channel invariants hold across capacities and thread layouts") {
    for (std::size_t cap : {1u, 2u, 8u, 64u}) {
        for (auto [s, r] : {std::pair<std::size_t, std::size_t>{1, 1}, {4, 1}, {1, 4}, {4, 4}}) {
            const auto rep = pp::check_channel(cap, 2000, s, r);
            CHECK_EQ(rep.sent, static_cast<std::uint64_t>(s) * 2000);
            CHECK_EQ(rep.received, rep.sent);
            CHECK_EQ(rep.sum, rep.expected_sum);
            CHECK_EQ(rep.xor_value, rep.expected_xor);
            CHECK(rep.send_after_close_refused);
            CHECK(rep.receive_after_close_drains);
        }
    }

    const auto bp = pp::check_channel(4, 5000, 4, 1);
    CHECK_EQ(bp.received, std::uint64_t{20000});
    CHECK_EQ(bp.sum, bp.expected_sum);
    CHECK(bp.send_blocks > 0);
}

TEST("pipeline checksum matches sequential across stages and caps") {
    for (std::size_t cap : {1u, 8u}) {
        for (std::size_t stages : {0u, 1u, 2u, 4u, 8u}) {
            const auto rep = pp::run_pipeline(1000, stages, cap);
            CHECK_EQ(rep.received, std::uint64_t{1000});
            CHECK_EQ(rep.checksum, rep.expected);
        }
    }
    CHECK_EQ(pp::run_pipeline(0, 4, 4).received, std::uint64_t{0});
}

TEST("cancel stops stalled pipeline quickly and joins all workers") {
    const auto rep = pp::run_cancel(4, 200);
    CHECK(rep.elapsed_ms < 2000.0);
    CHECK_EQ(rep.spawned, std::size_t{5});
    CHECK_EQ(rep.completed, std::size_t{5});
    CHECK(rep.all_joined);
}

TEST("TaskScope joins all children on ok, error, and destruction") {
    const auto ok_rep = pp::check_scope(6, false);
    CHECK_EQ(ok_rep.spawned, std::size_t{6});
    CHECK_EQ(ok_rep.completed, std::size_t{6});
    CHECK(!ok_rep.error_propagated);

    const auto fail_rep = pp::check_scope(8, true);
    CHECK_EQ(fail_rep.spawned, std::size_t{8});
    CHECK_EQ(fail_rep.completed, std::size_t{8});
    CHECK(fail_rep.error_propagated);
    CHECK(fail_rep.message == "child task failed");

    std::atomic<int> done{0};
    {
        pp::TaskScope scope;
        for (int i = 0; i < 4; ++i) {
            scope.spawn([&](std::stop_token) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
                done.fetch_add(1, std::memory_order_relaxed);
            });
        }
    }
    CHECK_EQ(done.load(), 4);
}

TEST("pipeline bench reports valid throughput") {
    const auto b = pp::bench_pipeline(10000, 4, 8);
    CHECK(b.correct);
    CHECK(b.seconds > 0.0);
    CHECK(b.items_per_sec > 0.0);
}

}  // namespace

int main() {
    return mini::run_all();
}
