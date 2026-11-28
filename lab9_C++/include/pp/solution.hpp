#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace pp {

inline constexpr std::size_t merge_sort_threshold = 4096;

enum class Algorithm { Merge, Sample, Sequential };
enum class Dataset { Random, Sorted, Reversed, Equal, FewUnique };

struct Checksums {
    std::uint64_t sum = 0;
    std::uint64_t xor_value = 0;

    bool operator==(const Checksums&) const = default;
};

struct SortReport {
    bool sorted = false;
    bool checksum_ok = false;
    Checksums actual;
    Checksums expected;
};

struct BenchmarkResult {
    std::size_t elements = 0;
    double seconds = 0.0;
    double elements_per_sec = 0.0;
    bool sorted = false;
    bool checksum_ok = false;
};

std::vector<std::uint64_t> generate_dataset(std::size_t n, Dataset dataset,
                                            std::uint64_t seed = 777);

void sort_in_place(std::vector<std::uint64_t>& data, Algorithm algorithm,
                   std::size_t threads);

Checksums checksums(std::span<const std::uint64_t> data) noexcept;
bool is_sorted(std::span<const std::uint64_t> data) noexcept;

SortReport sort_and_check(std::vector<std::uint64_t>& data, Algorithm algorithm,
                          std::size_t threads);

BenchmarkResult benchmark(std::size_t n, std::size_t threads,
                          Algorithm algorithm, std::uint64_t seed = 777,
                          std::size_t repeats = 5);

}
