#include "mini_test.hpp"
#include "pp/counter.hpp"
#include "pp/litmus.hpp"
#include "pp/spsc.hpp"

TEST("counter: точность при 0..33 потоках для fetch_add и cas") {
    const struct {
        uint64_t threads;
        uint64_t n;
        std::memory_order order;
        bool cas;
    } cases[] = {
        {0, 1000, std::memory_order_relaxed, false},
        {1, 10000, std::memory_order_relaxed, false},
        {1, 10000, std::memory_order_seq_cst, true},
        {2, 20000, std::memory_order_seq_cst, false},
        {2, 20000, std::memory_order_relaxed, true},
        {8, 10000, std::memory_order_relaxed, false},
        {8, 10000, std::memory_order_seq_cst, true},
        {16, 5000, std::memory_order_seq_cst, false},
        {33, 2000, std::memory_order_relaxed, true},
    };
    for (const auto& c : cases) {
        CHECK_EQ(pp::run_counter(c.threads, c.n, c.order, c.cas), c.threads * c.n);
    }
}

TEST("litmus: seqcst гарантирует both_zero == 0 и сумма исходов равна N") {
    const uint64_t n = 2000;
    const auto res = pp::run_litmus(n, std::memory_order_seq_cst);
    CHECK_EQ(res.iterations, n);
    CHECK_EQ(res.both_zero, 0u);
    const uint64_t total = res.both_zero + res.r1_only + res.r2_only + res.both_one;
    CHECK_EQ(total, n);
}

TEST("litmus: relaxed сумма исходов равна N") {
    const uint64_t n = 2000;
    const auto res = pp::run_litmus(n, std::memory_order_relaxed);
    CHECK_EQ(res.iterations, n);
    const uint64_t total = res.both_zero + res.r1_only + res.r2_only + res.both_one;
    CHECK_EQ(total, n);
}

TEST("spsc: округление ёмкости до степени двойки") {
    pp::SPSCQueue<int> q1(1);
    CHECK(q1.capacity() >= 1);
    CHECK_EQ(q1.capacity(), 1u);

    pp::SPSCQueue<int> q5(5);
    CHECK_EQ(q5.capacity(), 8u);

    pp::SPSCQueue<int> q16(16);
    CHECK_EQ(q16.capacity(), 16u);

    pp::SPSCQueue<int> q17(17);
    CHECK_EQ(q17.capacity(), 32u);
}

TEST("spsc: работа при ёмкости 1") {
    pp::SPSCQueue<int> q(1);
    CHECK_EQ(q.capacity(), 1u);

    int val = 0;
    CHECK(!q.try_pop(val));

    CHECK(q.try_push(42));
    CHECK(!q.try_push(43));

    CHECK(q.try_pop(val));
    CHECK_EQ(val, 42);
    CHECK(!q.try_pop(val));

    CHECK(q.try_push(99));
    CHECK(q.try_pop(val));
    CHECK_EQ(val, 99);
}

TEST("spsc: неблокирующее переполнение и опустошение") {
    pp::SPSCQueue<int> q(4);
    CHECK_EQ(q.capacity(), 4u);

    for (int i = 0; i < 4; ++i) {
        CHECK(q.try_push(i));
    }
    CHECK(!q.try_push(100));

    int val = -1;
    for (int i = 0; i < 4; ++i) {
        CHECK(q.try_pop(val));
        CHECK_EQ(val, i);
    }
    CHECK(!q.try_pop(val));
}

TEST("spsc: многопоточный тест FIFO и суммы") {
    const uint64_t items = 50000;
    const auto res = pp::run_spsc(16, items);
    CHECK_EQ(res.popped, items);
    CHECK(res.ordered);
    const uint64_t expected_sum = items * (items + 1) / 2;
    CHECK_EQ(res.sum, expected_sum);
    CHECK_EQ(res.capacity, 16u);
}

TEST("spsc: нулевое количество элементов") {
    const auto res = pp::run_spsc(8, 0);
    CHECK_EQ(res.popped, 0u);
    CHECK_EQ(res.sum, 0u);
    CHECK(res.ordered);
    CHECK_EQ(res.capacity, 8u);
}

int main() {
    return mini::run_all();
}
