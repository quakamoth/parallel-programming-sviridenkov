#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace pp {

inline constexpr std::size_t cache_line_size = 64;

enum class ScanMode {
    Inclusive,
    Exclusive,
};

struct ScanResult {
    std::vector<std::uint64_t> values;
    std::uint64_t checksum{0};
    std::uint64_t expected{0};
    std::uint64_t mismatches{0};
};

struct BenchmarkResult {
    double seconds{0.0};
    double elements_per_sec{0.0};
};

std::vector<std::uint64_t> make_integer_data(std::size_t n);
std::vector<double> make_float_data(std::size_t n);

std::uint64_t sequential_reduce(std::span<const std::uint64_t> data);
double sequential_reduce(std::span<const double> data);

std::uint64_t reduce_parallel(std::span<const std::uint64_t> data,
                              std::size_t threads);
double reduce_parallel(std::span<const double> data,
                       std::size_t threads,
                       bool kahan);

double exact_float_sum(std::size_t n);

void scan_parallel(std::span<const std::uint64_t> input,
                   std::span<std::uint64_t> output,
                   std::size_t threads,
                   ScanMode mode);

ScanResult scan_checked(std::span<const std::uint64_t> input,
                        std::size_t threads,
                        ScanMode mode);

BenchmarkResult benchmark_reduce(std::span<const std::uint64_t> data,
                                 std::size_t threads);
BenchmarkResult benchmark_scan(std::span<const std::uint64_t> data,
                               std::size_t threads);

}
