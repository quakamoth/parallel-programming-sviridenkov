#include "mini_test.hpp"
#include "pp/solution.hpp"

#include <algorithm>
#include <array>
#include <cstdio>
#include <limits>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

constexpr std::array<pp::Schedule, 3> kSchedules{
    pp::Schedule::Static, pp::Schedule::Dynamic, pp::Schedule::Guided};
constexpr std::array<std::size_t, 5> kThreads{1, 2, 3, 8, 17};
constexpr std::array<std::size_t, 5> kSizes{0, 1, 3, 7, 1025};

std::uint64_t splitmix_reference(std::uint64_t value, std::uint64_t rounds) {
    for (std::uint64_t round = 0; round < rounds; ++round) {
        value += 0x9E3779B97F4A7C15ULL;
        std::uint64_t z = value;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
        value = z ^ (z >> 31);
    }
    return value;
}

std::vector<std::uint64_t> sequential_values(std::size_t n, bool skew) {
    std::vector<std::uint64_t> values(n);
    for (std::size_t i = 0; i < n; ++i) {
        const std::uint64_t rounds =
            !skew ? 16 : 1 + (63ULL * static_cast<std::uint64_t>(i)) /
                                static_cast<std::uint64_t>(n);
        values[i] = splitmix_reference(static_cast<std::uint64_t>(i) + 1,
                                       rounds);
    }
    return values;
}

void require(bool condition, const std::string& message) {
    if (!condition) throw mini::Failure(message);
}

void check_run(std::size_t n, std::size_t threads, pp::Schedule schedule,
               bool skew) {
    const std::string context =
        std::string(pp::schedule_name(schedule)) + (skew ? "/skew" : "/map") +
        ", n=" + std::to_string(n) + ", threads=" + std::to_string(threads);
    const pp::RunResult result = pp::parallel_map(n, threads, schedule, skew);
    const auto expected = sequential_values(n, skew);
    const std::uint64_t expected_sum =
        std::accumulate(expected.begin(), expected.end(), std::uint64_t{0});

    require(result.values.size() == n, context + ": неверный размер выхода");
    require(result.values == expected, context + ": неверные элементы выхода");
    require(result.items.size() == threads,
            context + ": неверный размер статистики потоков");
    require(result.checksum == expected_sum,
            context + ": checksum не совпал с эталоном");
    require(result.checksum == pp::reference_checksum(n, skew),
            context + ": reference_checksum не совпал с независимым расчётом");
    require(std::accumulate(result.items.begin(), result.items.end(),
                            std::size_t{0}) == n,
            context + ": сумма items не равна n");
    require(result.seconds >= 0.0, context + ": отрицательное время");

    const auto [min_it, max_it] =
        std::minmax_element(result.items.begin(), result.items.end());
    require(result.min_items == *min_it && result.max_items == *max_it,
            context + ": неверные min_items/max_items");
    if (n == 0) {
        require(result.min_items == 0 && result.max_items == 0,
                context + ": пустой вход должен дать нулевую статистику");
    }
}

bool throws_invalid(std::size_t n, std::size_t threads,
                    pp::Schedule schedule) {
    try {
        (void)pp::parallel_map(n, threads, schedule, false);
    } catch (const std::invalid_argument&) {
        return true;
    }
    return false;
}

}

TEST("эталонные checksum, включая пример из задания") {
    CHECK_EQ(pp::reference_checksum(0, false), 0u);
    CHECK_EQ(pp::reference_checksum(1, false), 12089484548386432177ULL);
    CHECK_EQ(pp::reference_checksum(3, false), 14074246007451080835ULL);
    CHECK_EQ(pp::reference_checksum(7, false), 2188655159847384115ULL);
    CHECK_EQ(pp::reference_checksum(1, true), 10451216379200822465ULL);
    CHECK_EQ(pp::reference_checksum(3, true), 16544114741149781443ULL);
    CHECK_EQ(pp::reference_checksum(7, true), 1350831451508887918ULL);
    CHECK_EQ(pp::reference_checksum(400000, true), 13075937975167880617ULL);
}

TEST("все стратегии: 1/2/3/8/17 потоков, n=0/1/3/7/1025, map и skew") {
    for (const auto schedule : kSchedules) {
        for (const std::size_t threads : kThreads) {
            for (const std::size_t n : kSizes) {
                check_run(n, threads, schedule, false);
                check_run(n, threads, schedule, true);
            }
        }
    }
}

TEST("static: остаток достаётся первым потокам, разброс не больше единицы") {
    for (const std::size_t n : {std::size_t{0}, std::size_t{1},
                                std::size_t{3}, std::size_t{7},
                                std::size_t{100000}}) {
        for (const std::size_t threads : {std::size_t{1}, std::size_t{2},
                                          std::size_t{3}, std::size_t{7},
                                          std::size_t{8}, std::size_t{17}}) {
            const auto result = pp::parallel_map(n, threads,
                                                 pp::Schedule::Static, false);
            const std::size_t base = n / threads;
            const std::size_t remainder = n % threads;
            for (std::size_t id = 0; id < threads; ++id) {
                CHECK_EQ(result.items[id], base + (id < remainder ? 1 : 0));
            }
            if (n != 0) CHECK(result.max_items - result.min_items <= 1);
            if (n == 100000 && threads == 7) {
                CHECK_EQ(result.items[0], 14286u);
                CHECK_EQ(result.items[4], 14286u);
                CHECK_EQ(result.items[5], 14285u);
                CHECK_EQ(result.items[6], 14285u);
            }
        }
    }
}

TEST("dynamic и guided используют порции порядка 256 и покрывают весь вход") {
    for (const auto schedule : {pp::Schedule::Dynamic, pp::Schedule::Guided}) {
        const auto small = pp::parallel_map(1025, 8, schedule, false);
        CHECK_EQ(std::accumulate(small.items.begin(), small.items.end(),
                                 std::size_t{0}), 1025u);
        CHECK(small.max_items >= pp::kMinChunk);
        CHECK(small.values == sequential_values(1025, false));

        const auto large = pp::parallel_map(400000, 4, schedule, true);
        CHECK_EQ(large.checksum, 13075937975167880617ULL);
        if (schedule == pp::Schedule::Dynamic) {
            CHECK(large.max_items > large.min_items);
        }
        CHECK_EQ(std::accumulate(large.items.begin(), large.items.end(),
                                 std::size_t{0}), 400000u);
    }
    CHECK_EQ(pp::kMinChunk, 256u);
}

TEST("ноль потоков отвергается библиотекой для всех стратегий") {
    for (const auto schedule : kSchedules) {
        CHECK(throws_invalid(0, 0, schedule));
        CHECK(throws_invalid(10, 0, schedule));
    }
}

TEST("слишком большой n отвергается до выделения памяти и переполнения") {
    const std::size_t too_large =
        std::numeric_limits<std::size_t>::max() / 63 + 1;
    CHECK(throws_invalid(too_large, 1, pp::Schedule::Static));
    bool rejected = false;
    try {
        (void)pp::reference_checksum(too_large, true);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    CHECK(rejected);
}

TEST("неизвестная стратегия отвергается") {
    bool rejected = false;
    try {
        (void)pp::parse_schedule("round-robin");
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    CHECK(rejected);
    CHECK(pp::parse_schedule("static") == pp::Schedule::Static);
    CHECK(pp::parse_schedule("dynamic") == pp::Schedule::Dynamic);
    CHECK(pp::parse_schedule("guided") == pp::Schedule::Guided);
}

TEST("повторные многопоточные прогоны дают стабильный checksum") {
    for (int repetition = 0; repetition < 12; ++repetition) {
        check_run(20000, 8, pp::Schedule::Dynamic, true);
        check_run(20000, 8, pp::Schedule::Guided, false);
    }
}

TEST("measure_median проверяет воспроизводимость и возвращает медиану") {
    const auto measured = pp::measure_median(10000, 4, pp::Schedule::Guided,
                                             true, 5);
    CHECK(measured.seconds > 0.0);
    CHECK_EQ(measured.checksum, pp::reference_checksum(10000, true));

    const auto empty = pp::measure_median(0, 8, pp::Schedule::Dynamic, false, 3);
    CHECK_EQ(empty.checksum, 0u);
    CHECK_EQ(empty.seconds, 0.0);

    bool rejected = false;
    try {
        (void)pp::measure_median(10, 2, pp::Schedule::Static, false, 0);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    CHECK(rejected);
}

TEST("dynamic на skew не медленнее static более чем на 10%") {
#if defined(PP_SKIP_TIMING_TESTS)
    std::puts("[ SKIP ] dynamic/static: опциональный тест времени отключён или TSan");
#else
    if (std::thread::hardware_concurrency() < 2) {
        std::puts("[ SKIP ] dynamic/static: доступно меньше двух CPU");
    } else {
        const auto static_run = pp::measure_median(400000, 4,
                                                   pp::Schedule::Static, true, 7);
        const auto dynamic_run = pp::measure_median(400000, 4,
                                                    pp::Schedule::Dynamic, true, 7);
        CHECK_EQ(static_run.checksum, 13075937975167880617ULL);
        CHECK_EQ(dynamic_run.checksum, static_run.checksum);
        const double ratio = dynamic_run.seconds / static_run.seconds;
        std::printf("       static=%.6f s dynamic=%.6f s ratio=%.3f\n",
                    static_run.seconds, dynamic_run.seconds, ratio);
        CHECK(ratio <= 0.90);
    }
#endif
}

int main() { return mini::run_all(); }
