#include "mini_test.hpp"
#include "pp/solution.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace {

pp::Checksums reference_checksums(const std::vector<std::uint64_t>& data) {
    pp::Checksums result;
    for (const std::uint64_t value : data) {
        result.sum += value;
        result.xor_value ^= value;
    }
    return result;
}

std::vector<std::uint64_t> reference_random(std::size_t n, std::uint64_t seed) {
    std::uint64_t state = seed == 0 ? 0x9E3779B97F4A7C15ULL : seed;
    std::vector<std::uint64_t> data(n);
    for (auto& value : data) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        value = state;
    }
    return data;
}

std::string algorithm_name(pp::Algorithm algorithm) {
    switch (algorithm) {
        case pp::Algorithm::Merge:
            return "merge";
        case pp::Algorithm::Sample:
            return "sample";
        case pp::Algorithm::Sequential:
            return "sequential";
    }
    return "unknown";
}

void verify_sort(std::vector<std::uint64_t> input, pp::Algorithm algorithm,
                 std::size_t threads, std::string_view context) {
    auto reference = input;
    std::sort(reference.begin(), reference.end());
    const pp::Checksums expected = reference_checksums(input);

    auto actual = input;
    const pp::SortReport report = pp::sort_and_check(actual, algorithm, threads);
    if (!report.sorted || !report.checksum_ok) {
        throw std::logic_error(std::string(context) +
                               ": сортировка или контрольные суммы неверны");
    }
    CHECK(report.sorted);
    CHECK(report.checksum_ok);
    CHECK_EQ(report.expected.sum, expected.sum);
    CHECK_EQ(report.expected.xor_value, expected.xor_value);
    CHECK_EQ(report.actual.sum, expected.sum);
    CHECK_EQ(report.actual.xor_value, expected.xor_value);
    CHECK(actual == reference);

    auto baseline = input;
    pp::sort_in_place(baseline, pp::Algorithm::Sequential, threads);
    CHECK(baseline == reference);
    CHECK(reference_checksums(baseline) == expected);

}

void expect_zero_threads_rejected(pp::Algorithm algorithm) {
    std::vector<std::uint64_t> data{3, 1, 2};
    bool rejected = false;
    try {
        pp::sort_in_place(data, algorithm, 0);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    CHECK(rejected);
}

}

TEST("xorshift64 и все пять наборов воспроизводятся точно") {
    const std::vector<std::uint64_t> known{
        0xDC1B77AE0BF34DADULL, 0x64F0EEB9026E6076ULL,
        0x7B07CE91E5906136ULL, 0x305F050C368DCC74ULL,
        0x2CEB16E0A1C54AECULL, 0x97101DCE4E7BFB79ULL,
        0x9AD2E144D6E8F2CFULL, 0xD9AA792E1AF470EAULL};
    CHECK(pp::generate_dataset(known.size(), pp::Dataset::Random, 0) == known);
    CHECK(pp::generate_dataset(1000, pp::Dataset::Random, 777) ==
          reference_random(1000, 777));
    CHECK(pp::generate_dataset(100, pp::Dataset::Random, 0) !=
          pp::generate_dataset(100, pp::Dataset::Random, 1));

    const std::vector<std::uint64_t> few_unique{5, 6, 6, 4, 4, 1, 7, 2};
    CHECK(pp::generate_dataset(8, pp::Dataset::FewUnique, 0) == few_unique);

    std::vector<std::uint64_t> expected(17);
    for (std::size_t index = 0; index < expected.size(); ++index) {
        expected[index] = index;
    }
    CHECK(pp::generate_dataset(17, pp::Dataset::Sorted, 123) == expected);
    for (auto& value : expected) {
        value = 17 - value;
    }
    CHECK(pp::generate_dataset(17, pp::Dataset::Reversed, 123) == expected);
    CHECK(pp::generate_dataset(17, pp::Dataset::Equal, 123) ==
          std::vector<std::uint64_t>(17, 42));
}

TEST("merge и sample: 1/2/3/8/17 потоков, три seed, n=65537") {
    constexpr std::array<std::size_t, 5> thread_counts{1, 2, 3, 8, 17};
    constexpr std::array<std::uint64_t, 3> seeds{
        0, 1, 0x0123456789ABCDEFULL};
    constexpr std::array algorithms{pp::Algorithm::Merge, pp::Algorithm::Sample};

    for (const pp::Algorithm algorithm : algorithms) {
        for (const std::size_t threads : thread_counts) {
            for (const std::uint64_t seed : seeds) {
                auto data = pp::generate_dataset(65537, pp::Dataset::Random, seed);
                try {
                    verify_sort(data, algorithm, threads,
                                algorithm_name(algorithm) + " threads=" +
                                    std::to_string(threads) + " seed=" +
                                    std::to_string(seed));
                } catch (const std::exception& error) {
                    throw std::logic_error(algorithm_name(algorithm) +
                                           " threads=" + std::to_string(threads) +
                                           " seed=" + std::to_string(seed) + ": " +
                                           error.what());
                }
            }
        }
    }
}

TEST("краевые размеры 0/1/2/3/17/1000 при восьми потоках") {
    constexpr std::array<std::size_t, 6> sizes{0, 1, 2, 3, 17, 1000};
    constexpr std::array algorithms{pp::Algorithm::Merge, pp::Algorithm::Sample,
                                    pp::Algorithm::Sequential};
    for (const pp::Algorithm algorithm : algorithms) {
        for (const std::size_t n : sizes) {
            verify_sort(pp::generate_dataset(n, pp::Dataset::Random, 0),
                        algorithm, 8,
                        algorithm_name(algorithm) + " n=" + std::to_string(n));
        }
    }
}

TEST("random/sorted/reversed/equal/few-unique: оба алгоритма и пять чисел потоков") {
    constexpr std::array datasets{pp::Dataset::Random, pp::Dataset::Sorted,
                                  pp::Dataset::Reversed, pp::Dataset::Equal,
                                  pp::Dataset::FewUnique};
    constexpr std::array<std::size_t, 5> thread_counts{1, 2, 3, 8, 17};
    constexpr std::array algorithms{pp::Algorithm::Merge, pp::Algorithm::Sample};

    for (const pp::Dataset dataset : datasets) {
        for (const pp::Algorithm algorithm : algorithms) {
            for (const std::size_t threads : thread_counts) {
                verify_sort(pp::generate_dataset(65537, dataset, 777), algorithm,
                            threads,
                            algorithm_name(algorithm) + " dataset threads=" +
                                std::to_string(threads));
            }
        }
    }
}

TEST("особые наборы на малых размерах и при T больше числа блоков") {
    constexpr std::array datasets{pp::Dataset::Random, pp::Dataset::Sorted,
                                  pp::Dataset::Reversed, pp::Dataset::Equal,
                                  pp::Dataset::FewUnique};
    constexpr std::array<std::size_t, 6> sizes{0, 1, 2, 3, 17, 1000};
    constexpr std::array algorithms{pp::Algorithm::Merge, pp::Algorithm::Sample};

    for (const pp::Dataset dataset : datasets) {
        for (const pp::Algorithm algorithm : algorithms) {
            for (const std::size_t n : sizes) {
                verify_sort(pp::generate_dataset(n, dataset, 777), algorithm, 17,
                            algorithm_name(algorithm) + " small dataset n=" +
                                std::to_string(n));
            }
        }
    }

    verify_sort(std::vector<std::uint64_t>(4099, 42), pp::Algorithm::Sample, 8,
                "equal PSRS single nonempty bucket");
}

TEST("сумма mod 2^64 и XOR сохраняются на крайних uint64") {
    const std::vector<std::uint64_t> input{
        0, std::numeric_limits<std::uint64_t>::max(),
        std::numeric_limits<std::uint64_t>::max(), 1,
        1ULL << 63, (1ULL << 63) - 1, 42, 42, 0};
    const pp::Checksums expected = reference_checksums(input);
    CHECK_EQ(expected.sum, 82ULL);
    CHECK_EQ(expected.xor_value, 0xFFFFFFFFFFFFFFFEULL);

    for (const pp::Algorithm algorithm :
         {pp::Algorithm::Merge, pp::Algorithm::Sample}) {
        verify_sort(input, algorithm, 3, "uint64 overflow " + algorithm_name(algorithm));
    }
}

TEST("повторный stress: случайные входы и оба параллельных алгоритма") {
    constexpr std::array algorithms{pp::Algorithm::Merge, pp::Algorithm::Sample};
    for (std::size_t round = 0; round < 12; ++round) {
        for (const pp::Algorithm algorithm : algorithms) {
            auto data = pp::generate_dataset(8193 + round * 257,
                                             pp::Dataset::Random, round * 7919);
            try {
                verify_sort(data, algorithm, 8,
                            algorithm_name(algorithm) + " stress round=" +
                                std::to_string(round));
            } catch (const std::exception& error) {
                throw std::logic_error("stress round=" + std::to_string(round) +
                                       ": " + error.what());
            }
        }
    }
}

TEST("нулевые потоки отвергаются, порог merge sort находится в тысячах") {
    CHECK(pp::merge_sort_threshold >= 2048);
    CHECK(pp::merge_sort_threshold <= 16384);
    expect_zero_threads_rejected(pp::Algorithm::Merge);
    expect_zero_threads_rejected(pp::Algorithm::Sample);
    expect_zero_threads_rejected(pp::Algorithm::Sequential);
}

TEST("benchmark проверяет каждый прогон и возвращает медиану") {
    const pp::BenchmarkResult result =
        pp::benchmark(4097, 3, pp::Algorithm::Sample, 777, 3);
    CHECK_EQ(result.elements, 4097U);
    CHECK(result.seconds >= 0.0);
    CHECK(result.elements_per_sec >= 0.0);
    CHECK(result.sorted);
    CHECK(result.checksum_ok);

    const pp::BenchmarkResult empty = pp::benchmark(0, 8, pp::Algorithm::Merge);
    CHECK_EQ(empty.elements, 0U);
    CHECK_EQ(empty.elements_per_sec, 0.0);
    CHECK(empty.sorted);
    CHECK(empty.checksum_ok);

    bool rejected = false;
    try {
        static_cast<void>(pp::benchmark(10, 1, pp::Algorithm::Merge, 0, 0));
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    CHECK(rejected);
}

int main() { return mini::run_all(); }
