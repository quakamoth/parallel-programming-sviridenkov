#include "mini_test.hpp"
#include "pp/solution.hpp"

#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace {

constexpr std::array<std::size_t, 5> sizes{0, 1, 7, 1000, 1000000};
constexpr std::array<std::size_t, 5> thread_counts{1, 2, 3, 8, 17};

template <typename Function>
bool throws_invalid_argument(Function&& function) {
    try {
        function();
    } catch (const std::invalid_argument&) {
        return true;
    } catch (...) {
        return false;
    }
    return false;
}

}

TEST("reduce: полная матрица размеров и потоков") {
    for (const std::size_t n : sizes) {
        const auto data = pp::make_integer_data(n);
        const std::uint64_t expected = pp::sequential_reduce(data);
        for (const std::size_t threads : thread_counts) {
            CHECK_EQ(pp::reduce_parallel(data, threads), expected);
        }
    }
}

TEST("reduce-float: naive и Kahan на полной матрице") {
    for (const std::size_t n : sizes) {
        const auto data = pp::make_float_data(n);
        const double sequential = pp::sequential_reduce(data);
        const double exact = pp::exact_float_sum(n);
        for (const std::size_t threads : thread_counts) {
            const double naive = pp::reduce_parallel(data, threads, false);
            const double kahan = pp::reduce_parallel(data, threads, true);
            if (threads == 1) {
                CHECK_EQ(naive, sequential);
            }
            CHECK(std::abs(kahan - exact) <= 2.0);
        }
        CHECK_EQ(sequential, n == 0 ? 0.0 : 1e16);
        CHECK_EQ(exact, n == 0 ? 0.0 : 1e16 + static_cast<double>(n - 1));
    }
}

TEST("reduce-float: наивный результат зависит от разбиения") {
    const auto data = pp::make_float_data(1000000);
    const double one = pp::reduce_parallel(data, 1, false);
    const double eight = pp::reduce_parallel(data, 8, false);
    CHECK(one != eight);
    CHECK_EQ(one, 1e16);
    CHECK(std::abs(eight - (1e16 + 875000.0)) <= 2.0);
}

TEST("scan: оба режима и поэлементная сверка на полной матрице") {
    for (const std::size_t n : sizes) {
        const auto data = pp::make_integer_data(n);
        for (const pp::ScanMode mode :
             {pp::ScanMode::Inclusive, pp::ScanMode::Exclusive}) {
            std::vector<std::uint64_t> expected(n);
            std::uint64_t running = 0;
            for (std::size_t i = 0; i < n; ++i) {
                if (mode == pp::ScanMode::Inclusive) {
                    running += data[i];
                    expected[i] = running;
                } else {
                    expected[i] = running;
                    running += data[i];
                }
            }

            for (const std::size_t threads : thread_counts) {
                const pp::ScanResult result =
                    pp::scan_checked(data, threads, mode);
                CHECK_EQ(result.mismatches, 0U);
                CHECK_EQ(result.checksum, pp::sequential_reduce(expected));
                CHECK_EQ(result.values.size(), n);
                for (std::size_t i = 0; i < n; ++i) {
                    CHECK_EQ(result.values[i], expected[i]);
                }
            }
        }
    }
}

TEST("границы: пустой вход, один элемент и потоков больше элементов") {
    const auto empty = pp::make_integer_data(0);
    CHECK_EQ(pp::reduce_parallel(empty, 17), 0U);
    CHECK_EQ(pp::scan_checked(empty, 17, pp::ScanMode::Inclusive)
                 .mismatches,
             0U);
    CHECK_EQ(pp::scan_checked(empty, 17, pp::ScanMode::Exclusive)
                 .mismatches,
             0U);

    const std::array<std::uint64_t, 1> one{42};
    CHECK_EQ(pp::reduce_parallel(one, 17), 42U);
    const auto inclusive =
        pp::scan_checked(one, 17, pp::ScanMode::Inclusive);
    const auto exclusive =
        pp::scan_checked(one, 17, pp::ScanMode::Exclusive);
    CHECK_EQ(inclusive.values[0], 42U);
    CHECK_EQ(exclusive.values[0], 0U);
}

TEST("нулевое число потоков отклоняется всеми операциями") {
    const auto data = pp::make_integer_data(7);
    const auto floats = pp::make_float_data(7);
    std::vector<std::uint64_t> output(data.size());

    CHECK(throws_invalid_argument([&] { pp::reduce_parallel(data, 0); }));
    CHECK(throws_invalid_argument(
        [&] { pp::reduce_parallel(floats, 0, false); }));
    CHECK(throws_invalid_argument(
        [&] { pp::reduce_parallel(floats, 0, true); }));
    CHECK(throws_invalid_argument([&] {
        pp::scan_parallel(data, output, 0, pp::ScanMode::Inclusive);
    }));
    CHECK(throws_invalid_argument(
        [&] { pp::benchmark_reduce(data, 0); }));
    CHECK(throws_invalid_argument([&] { pp::benchmark_scan(data, 0); }));
}

int main() { return mini::run_all(); }
