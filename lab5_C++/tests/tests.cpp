#include "mini_test.hpp"
#include "pp/bench.hpp"
#include "pp/lab05.hpp"

#if defined(__SANITIZE_THREAD__)
#define PP_LAB05_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define PP_LAB05_TSAN 1
#endif
#endif

TEST("pool: список свободных выдаёт адреса в порядке FIFO") {
    pp::lab05::NodePool pool;
    pool.clear_free_list();

    pp::lab05::Node* first = pool.allocate(1);
    pp::lab05::Node* second = pool.allocate(2);
    CHECK_EQ(pool.allocated(), 2u);

    pool.deallocate(first);
    pool.deallocate(second);

    CHECK(pool.allocate(3) == first);
    CHECK(pool.allocate(4) == second);
    CHECK_EQ(pool.allocated(), 2u);
}

TEST("hazard: объявленный адрес считается защищённым, снятый — нет") {
    pp::lab05::HazardRegistry registry;
    pp::lab05::NodePool pool;

    const int slot = registry.acquire_slot();
    CHECK(slot >= 0);

    pp::lab05::Node* node = pool.allocate(1);
    CHECK(!registry.is_protected(node));

    registry.announce(slot, node);
    CHECK(registry.is_protected(node));

    registry.clear(slot);
    CHECK(!registry.is_protected(node));

    registry.release_slot(slot);
    pool.deallocate(node);
}

TEST("hazard: лимит слотов не заворачивается по модулю") {
    pp::lab05::HazardRegistry registry;
    std::vector<int> slots;
    slots.reserve(pp::lab05::HazardRegistry::kMaxSlots);

    for (int i = 0; i < pp::lab05::HazardRegistry::kMaxSlots; ++i) {
        const int slot = registry.acquire_slot();
        CHECK(slot >= 0);
        slots.push_back(slot);
    }
    CHECK_EQ(registry.acquire_slot(), -1);

    registry.announce(-1, nullptr);
    registry.announce(pp::lab05::HazardRegistry::kMaxSlots, nullptr);
    registry.clear(pp::lab05::HazardRegistry::kMaxSlots);

    for (const int slot : slots) {
        registry.release_slot(slot);
    }
    CHECK(registry.acquire_slot() >= 0);
}

TEST("stack: суммы сходятся на 1, 2, 8, 16 и 33 потоках") {
    for (const uint32_t threads : {1u, 2u, 8u, 16u, 33u}) {
        const auto result = pp::lab05::run_stack(threads, 2000, false);
        CHECK_EQ(result.pushed, static_cast<uint64_t>(threads) * 2000);
        CHECK_EQ(result.push_sum, result.pop_sum + result.remaining_sum);
    }
}

TEST("stack: пустой стек возвращает «пусто»") {
    pp::lab05::StackGuarded stack;
    CHECK(!stack.pop().has_value());
    CHECK(stack.empty());
}

#if !defined(PP_LAB05_TSAN)
TEST("aba: наивная версия воспроизводит ABA") {
    const auto result = pp::lab05::run_aba(true);
    CHECK(result.reproduced);
    CHECK_EQ(result.pushed_sum, 7);
    CHECK_EQ(result.popped_sum, 4);
    CHECK_EQ(result.remaining_sum, 5);
    CHECK(result.pushed_sum != result.popped_sum + result.remaining_sum);
}
#endif

TEST("aba: защищённая версия ABA не воспроизводит") {
    const auto result = pp::lab05::run_aba(false);
    CHECK(!result.reproduced);
    CHECK_EQ(result.pushed_sum, 7);
    CHECK_EQ(result.popped_sum, 4);
    CHECK_EQ(result.remaining_sum, 3);
    CHECK_EQ(result.pushed_sum, result.popped_sum + result.remaining_sum);
}

#if !defined(PP_LAB05_TSAN)
TEST("memory: реальных выделений наивного пула не больше 20 процентов") {
    const auto result = pp::lab05::run_stack(8, 15000, true);
    CHECK_EQ(result.pushed, 120000u);
    CHECK(result.freed > 0u);
    const double ratio = static_cast<double>(result.allocated) / static_cast<double>(result.pushed);
    CHECK(ratio <= 0.20);
}
#endif

TEST("leak: очистка возвращает и активные, и отложенные узлы в пул") {
    pp::lab05::StackGuarded stack;
    for (int value = 1; value <= 100; ++value) {
        stack.push(value);
    }
    for (int i = 0; i < 10; ++i) {
        CHECK(stack.pop().has_value());
    }
    CHECK_EQ(stack.pending_count(), 10u);
    CHECK_EQ(stack.pool().freed(), 0u);

    stack.clear();
    CHECK_EQ(stack.pending_count(), 0u);
    CHECK(stack.empty());
    CHECK_EQ(stack.pool().freed(), stack.pool().allocated());
    CHECK_EQ(stack.pool().free_count(), stack.pool().allocated());
}

TEST("drain: порядок LIFO и поведение на пустом стеке") {
    const auto result = pp::lab05::run_drain(1000);
    CHECK_EQ(result.popped, 1000u);
    CHECK(result.lifo);
    CHECK(result.empty_pop_failed);
}

TEST("bench: пропускная способность положительна") {
    const auto result = pp::lab05::run_bench(4, 5000, false);
    CHECK(result.operations > 0u);
    CHECK(result.ops_per_sec > 0.0);
}

int main() {
    return mini::run_all();
}
