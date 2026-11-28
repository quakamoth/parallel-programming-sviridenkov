#include "pp/solution.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace pp {
namespace {

struct alignas(cache_line_size) U64Slot {
    std::uint64_t value{0};
};

struct alignas(cache_line_size) DoubleSlot {
    double sum{0.0};
    double compensation{0.0};
};

static_assert(alignof(U64Slot) >= 64);
static_assert(alignof(DoubleSlot) >= 64);
static_assert(sizeof(U64Slot) % 64 == 0);
static_assert(sizeof(DoubleSlot) % 64 == 0);

struct Block {
    std::size_t begin{0};
    std::size_t end{0};
};

void require_positive_threads(std::size_t threads) {
    if (threads == 0) {
        throw std::invalid_argument("threads must be positive");
    }
}

std::size_t worker_count(std::size_t n, std::size_t threads) {
    require_positive_threads(threads);
    return n == 0 ? 0 : std::min(n, threads);
}

Block block_range(std::size_t n, std::size_t workers, std::size_t index) {
    const std::size_t base = n / workers;
    const std::size_t remainder = n % workers;
    const std::size_t begin = index * base + std::min(index, remainder);
    const std::size_t end = begin + base + (index < remainder ? 1U : 0U);
    return {begin, end};
}

template <typename Function>
void parallel_blocks(std::size_t n, std::size_t threads, Function function) {
    const std::size_t workers = worker_count(n, threads);
    if (workers == 0) {
        return;
    }
    if (workers == 1) {
        function(0, 0, n);
        return;
    }

    std::vector<std::jthread> pool;
    pool.reserve(workers - 1);
    for (std::size_t i = 1; i < workers; ++i) {
        const Block block = block_range(n, workers, i);
        pool.emplace_back([&, i, block] {
            function(i, block.begin, block.end);
        });
    }

    const Block first = block_range(n, workers, 0);
    function(0, first.begin, first.end);
}

void kahan_add(double& sum, double& compensation, double value) {
    const double adjusted = value - compensation;
    const double next = sum + adjusted;
    compensation = (next - sum) - adjusted;
    sum = next;
}

}

std::vector<std::uint64_t> make_integer_data(std::size_t n) {
    std::vector<std::uint64_t> data(n);
    for (std::size_t i = 0; i < n; ++i) {
        data[i] = static_cast<std::uint64_t>(i % 1000U) + 1U;
    }
    return data;
}

std::vector<double> make_float_data(std::size_t n) {
    std::vector<double> data(n, 1.0);
    if (n != 0) {
        data[0] = 1e16;
    }
    return data;
}

std::uint64_t sequential_reduce(std::span<const std::uint64_t> data) {
    std::uint64_t sum = 0;
    for (const std::uint64_t value : data) {
        sum += value;
    }
    return sum;
}

double sequential_reduce(std::span<const double> data) {
    double sum = 0.0;
    for (const double value : data) {
        sum += value;
    }
    return sum;
}

std::uint64_t reduce_parallel(std::span<const std::uint64_t> data,
                              std::size_t threads) {
    const std::size_t workers = worker_count(data.size(), threads);
    if (workers == 0) {
        return 0;
    }

    std::vector<U64Slot> partials(workers);
    parallel_blocks(data.size(), threads, [&](std::size_t index,
                                               std::size_t begin,
                                               std::size_t end) {
        std::uint64_t local_sum = 0;
        for (std::size_t i = begin; i < end; ++i) {
            local_sum += data[i];
        }
        partials[index].value = local_sum;
    });

    std::uint64_t total = 0;
    for (const U64Slot& partial : partials) {
        total += partial.value;
    }
    return total;
}

double reduce_parallel(std::span<const double> data,
                       std::size_t threads,
                       bool kahan) {
    const std::size_t workers = worker_count(data.size(), threads);
    if (workers == 0) {
        return 0.0;
    }

    if (!kahan) {
        std::vector<DoubleSlot> partials(workers);
        parallel_blocks(data.size(), threads, [&](std::size_t index,
                                                   std::size_t begin,
                                                   std::size_t end) {
            double local_sum = 0.0;
            for (std::size_t i = begin; i < end; ++i) {
                local_sum += data[i];
            }
            partials[index].sum = local_sum;
        });

        double total = 0.0;
        for (const DoubleSlot& partial : partials) {
            total += partial.sum;
        }
        return total;
    }

    std::vector<DoubleSlot> partials(workers);
    parallel_blocks(data.size(), threads, [&](std::size_t index,
                                               std::size_t begin,
                                               std::size_t end) {
        double local_sum = 0.0;
        double local_compensation = 0.0;
        for (std::size_t i = begin; i < end; ++i) {
            kahan_add(local_sum, local_compensation, data[i]);
        }
        partials[index].sum = local_sum;
        partials[index].compensation = local_compensation;
    });

    double total = 0.0;
    double total_compensation = 0.0;
    for (const DoubleSlot& partial : partials) {
        kahan_add(total, total_compensation, partial.sum);
        kahan_add(total, total_compensation, -partial.compensation);
    }
    return total;
}

double exact_float_sum(std::size_t n) {
    return n == 0 ? 0.0 : 1e16 + static_cast<double>(n - 1);
}

void scan_parallel(std::span<const std::uint64_t> input,
                   std::span<std::uint64_t> output,
                   std::size_t threads,
                   ScanMode mode) {
    require_positive_threads(threads);
    if (input.size() != output.size()) {
        throw std::invalid_argument("input and output sizes must match");
    }

    const std::size_t workers = worker_count(input.size(), threads);
    if (workers == 0) {
        return;
    }

    std::vector<U64Slot> partials(workers);
    parallel_blocks(input.size(), threads, [&](std::size_t index,
                                                std::size_t begin,
                                                std::size_t end) {
        std::uint64_t local_sum = 0;
        for (std::size_t i = begin; i < end; ++i) {
            local_sum += input[i];
        }
        partials[index].value = local_sum;
    });

    std::uint64_t offset = 0;
    for (U64Slot& partial : partials) {
        const std::uint64_t block_sum = partial.value;
        partial.value = offset;
        offset += block_sum;
    }

    parallel_blocks(input.size(), threads, [&](std::size_t index,
                                                std::size_t begin,
                                                std::size_t end) {
        std::uint64_t local = partials[index].value;
        if (mode == ScanMode::Inclusive) {
            for (std::size_t i = begin; i < end; ++i) {
                local += input[i];
                output[i] = local;
            }
        } else {
            for (std::size_t i = begin; i < end; ++i) {
                const std::uint64_t value = input[i];
                output[i] = local;
                local += value;
            }
        }
    });
}

ScanResult scan_checked(std::span<const std::uint64_t> input,
                        std::size_t threads,
                        ScanMode mode) {
    ScanResult result;
    result.values.resize(input.size());
    scan_parallel(input, result.values, threads, mode);

    std::uint64_t running = 0;
    for (std::size_t i = 0; i < input.size(); ++i) {
        std::uint64_t expected_value = 0;
        if (mode == ScanMode::Inclusive) {
            running += input[i];
            expected_value = running;
        } else {
            expected_value = running;
            running += input[i];
        }

        result.checksum += result.values[i];
        result.expected += expected_value;
        if (result.values[i] != expected_value) {
            ++result.mismatches;
        }
    }
    return result;
}

BenchmarkResult benchmark_reduce(std::span<const std::uint64_t> data,
                                 std::size_t threads) {
    require_positive_threads(threads);
    constexpr std::size_t measured_runs = 7;
    volatile std::uint64_t sink = 0;

    sink = sink ^ reduce_parallel(data, threads);
    std::array<double, measured_runs> samples{};
    for (std::size_t run = 0; run < measured_runs; ++run) {
        const auto start = std::chrono::steady_clock::now();
        const std::uint64_t value = reduce_parallel(data, threads);
        const auto finish = std::chrono::steady_clock::now();
        sink = sink ^ value;
        samples[run] = std::chrono::duration<double>(finish - start).count();
    }
    (void)sink;

    std::sort(samples.begin(), samples.end());
    BenchmarkResult result;
    result.seconds = samples[measured_runs / 2];
    result.elements_per_sec = result.seconds > 0.0
                                  ? static_cast<double>(data.size()) / result.seconds
                                  : 0.0;
    return result;
}

BenchmarkResult benchmark_scan(std::span<const std::uint64_t> data,
                               std::size_t threads) {
    require_positive_threads(threads);
    constexpr std::size_t measured_runs = 7;
    std::vector<std::uint64_t> output(data.size());
    volatile std::uint64_t sink = 0;

    scan_parallel(data, output, threads, ScanMode::Inclusive);
    std::array<double, measured_runs> samples{};
    for (std::size_t run = 0; run < measured_runs; ++run) {
        const auto start = std::chrono::steady_clock::now();
        scan_parallel(data, output, threads, ScanMode::Inclusive);
        const auto finish = std::chrono::steady_clock::now();
        sink = sink ^ (output.empty() ? 0U : output[output.size() / 2]);
        samples[run] = std::chrono::duration<double>(finish - start).count();
    }
    (void)sink;

    std::sort(samples.begin(), samples.end());
    BenchmarkResult result;
    result.seconds = samples[measured_runs / 2];
    result.elements_per_sec = result.seconds > 0.0
                                  ? static_cast<double>(data.size()) / result.seconds
                                  : 0.0;
    return result;
}

}
