#include "pp/solution.hpp"

#include <algorithm>
#include <chrono>
#include <limits>
#include <stdexcept>
#include <thread>
#include <utility>

namespace pp {
namespace {

class XorShift64 {
public:
    explicit XorShift64(std::uint64_t seed)
        : state_(seed == 0 ? 0x9E3779B97F4A7C15ULL : seed) {}

    std::uint64_t next() noexcept {
        state_ ^= state_ << 13;
        state_ ^= state_ >> 7;
        state_ ^= state_ << 17;
        return state_;
    }

private:
    std::uint64_t state_;
};

unsigned spawn_depth(std::size_t threads) noexcept {
    unsigned depth = 0;
    std::size_t leaves = 1;
    while (leaves <= threads / 2) {
        leaves *= 2;
        ++depth;
    }
    return depth;
}

void merge_sort_range(std::span<std::uint64_t> data,
                      std::span<std::uint64_t> buffer, unsigned depth,
                      unsigned max_depth) {
    if (data.size() <= merge_sort_threshold || depth == max_depth) {
        std::sort(data.begin(), data.end());
        return;
    }

    const std::size_t middle = data.size() / 2;
    const auto left = data.first(middle);
    const auto right = data.subspan(middle);
    const auto left_buffer = buffer.first(middle);
    const auto right_buffer = buffer.subspan(middle);

    std::jthread worker([left, left_buffer, depth, max_depth] {
        merge_sort_range(left, left_buffer, depth + 1, max_depth);
    });
    merge_sort_range(right, right_buffer, depth + 1, max_depth);
    worker.join();

    std::size_t i = 0;
    std::size_t j = 0;
    std::size_t out = 0;
    while (i < left.size() && j < right.size()) {
        if (left[i] <= right[j]) {
            buffer[out++] = left[i++];
        } else {
            buffer[out++] = right[j++];
        }
    }
    while (i < left.size()) {
        buffer[out++] = left[i++];
    }
    while (j < right.size()) {
        buffer[out++] = right[j++];
    }
    std::copy(buffer.begin(), buffer.end(), data.begin());
}

void merge_sort(std::vector<std::uint64_t>& data, std::size_t threads) {
    if (threads <= 1 || data.size() <= merge_sort_threshold) {
        std::sort(data.begin(), data.end());
        return;
    }

    std::vector<std::uint64_t> buffer(data.size());
    merge_sort_range(data, buffer, 0, spawn_depth(threads));
}

template <typename Function>
void parallel_for(std::size_t count, Function&& function) {
    if (count == 0) {
        return;
    }
    if (count == 1) {
        function(0);
        return;
    }

    std::vector<std::jthread> workers;
    workers.reserve(count - 1);
    for (std::size_t index = 1; index < count; ++index) {
        workers.emplace_back([&function, index] { function(index); });
    }
    function(0);
}

void sample_sort(std::vector<std::uint64_t>& data, std::size_t threads) {
    if (data.size() <= 1 || threads <= 1) {
        std::sort(data.begin(), data.end());
        return;
    }

    const std::size_t count = std::min(threads, data.size());
    const std::size_t base = data.size() / count;
    const std::size_t remainder = data.size() % count;

    std::vector<std::size_t> block_offsets(count + 1, 0);
    for (std::size_t block = 0; block < count; ++block) {
        const std::size_t length = base + (block < remainder ? 1U : 0U);
        block_offsets[block + 1] = block_offsets[block] + length;
    }

    parallel_for(count, [&](std::size_t block) {
        const auto first = data.begin() +
                           static_cast<std::ptrdiff_t>(block_offsets[block]);
        const auto last = data.begin() +
                          static_cast<std::ptrdiff_t>(block_offsets[block + 1]);
        std::sort(first, last);
    });

    if (count > std::numeric_limits<std::size_t>::max() / count) {
        throw std::length_error("слишком большое число потоков для выборки PSRS");
    }
    const std::size_t sample_count = count * count;

    std::vector<std::uint64_t> samples;
    samples.reserve(sample_count);
    for (std::size_t block = 0; block < count; ++block) {
        const std::size_t length = block_offsets[block + 1] - block_offsets[block];
        for (std::size_t index = 0; index < count; ++index) {
            const std::size_t position = (index * length + length / 2) / count;
            samples.push_back(data[block_offsets[block] + position]);
        }
    }
    std::sort(samples.begin(), samples.end());

    std::vector<std::uint64_t> splitters(count - 1);
    for (std::size_t index = 0; index < splitters.size(); ++index) {
        const std::size_t step = index + 1;
        splitters[index] = samples[step * count - 1];
    }

    std::vector<std::vector<std::size_t>> boundaries(
        count, std::vector<std::size_t>(count + 1));
    parallel_for(count, [&](std::size_t block) {
        auto& row = boundaries[block];
        row[0] = block_offsets[block];
        row[count] = block_offsets[block + 1];
        const auto block_end =
            data.begin() + static_cast<std::ptrdiff_t>(block_offsets[block + 1]);
        for (std::size_t bucket = 1; bucket < count; ++bucket) {
            const auto first =
                data.begin() + static_cast<std::ptrdiff_t>(row[bucket - 1]);
            row[bucket] = static_cast<std::size_t>(
                std::upper_bound(first, block_end, splitters[bucket - 1]) -
                data.begin());
        }
    });

    std::vector<std::size_t> bucket_offsets(count + 1, 0);
    for (std::size_t bucket = 0; bucket < count; ++bucket) {
        std::size_t length = 0;
        for (std::size_t block = 0; block < count; ++block) {
            length += boundaries[block][bucket + 1] - boundaries[block][bucket];
        }
        bucket_offsets[bucket + 1] = bucket_offsets[bucket] + length;
    }
    if (bucket_offsets[count] != data.size()) {
        throw std::logic_error("PSRS потерял элементы при разбиении");
    }

    std::vector<std::uint64_t> output(data.size());
    parallel_for(count, [&](std::size_t bucket) {
        std::size_t destination = bucket_offsets[bucket];
        for (std::size_t block = 0; block < count; ++block) {
            const std::size_t first = boundaries[block][bucket];
            const std::size_t last = boundaries[block][bucket + 1];
            const std::size_t length = last - first;
            std::copy_n(data.begin() + static_cast<std::ptrdiff_t>(first), length,
                        output.begin() +
                            static_cast<std::ptrdiff_t>(destination));
            destination += length;
        }
        std::sort(output.begin() +
                      static_cast<std::ptrdiff_t>(bucket_offsets[bucket]),
                  output.begin() +
                      static_cast<std::ptrdiff_t>(bucket_offsets[bucket + 1]));
    });

    data.swap(output);
}

}

std::vector<std::uint64_t> generate_dataset(std::size_t n, Dataset dataset,
                                            std::uint64_t seed) {
    std::vector<std::uint64_t> data(n);
    XorShift64 random(seed);
    for (std::size_t index = 0; index < n; ++index) {
        switch (dataset) {
            case Dataset::Random:
                data[index] = random.next();
                break;
            case Dataset::Sorted:
                data[index] = static_cast<std::uint64_t>(index);
                break;
            case Dataset::Reversed:
                data[index] = static_cast<std::uint64_t>(n - index);
                break;
            case Dataset::Equal:
                data[index] = 42;
                break;
            case Dataset::FewUnique:
                data[index] = random.next() % 8;
                break;
        }
    }
    return data;
}

void sort_in_place(std::vector<std::uint64_t>& data, Algorithm algorithm,
                   std::size_t threads) {
    if (threads == 0) {
        throw std::invalid_argument("число потоков должно быть положительным");
    }

    switch (algorithm) {
        case Algorithm::Merge:
            merge_sort(data, threads);
            break;
        case Algorithm::Sample:
            sample_sort(data, threads);
            break;
        case Algorithm::Sequential:
            std::sort(data.begin(), data.end());
            break;
    }
}

Checksums checksums(std::span<const std::uint64_t> data) noexcept {
    Checksums result;
    for (const std::uint64_t value : data) {
        result.sum += value;
        result.xor_value ^= value;
    }
    return result;
}

bool is_sorted(std::span<const std::uint64_t> data) noexcept {
    return std::is_sorted(data.begin(), data.end());
}

SortReport sort_and_check(std::vector<std::uint64_t>& data, Algorithm algorithm,
                          std::size_t threads) {
    SortReport report;
    report.expected = checksums(data);
    sort_in_place(data, algorithm, threads);
    report.actual = checksums(data);
    report.sorted = is_sorted(data);
    report.checksum_ok = report.actual == report.expected;
    return report;
}

BenchmarkResult benchmark(std::size_t n, std::size_t threads,
                          Algorithm algorithm, std::uint64_t seed,
                          std::size_t repeats) {
    if (threads == 0) {
        throw std::invalid_argument("число потоков должно быть положительным");
    }
    if (repeats == 0) {
        throw std::invalid_argument("число повторов должно быть положительным");
    }

    const auto original = generate_dataset(n, Dataset::Random, seed);
    const Checksums expected = checksums(original);

    auto warmup = original;
    const SortReport warmed = sort_and_check(warmup, algorithm, threads);
    if (!warmed.sorted || !warmed.checksum_ok) {
        throw std::logic_error("прогрев benchmark дал неверный результат");
    }

    std::vector<double> measurements;
    measurements.reserve(repeats);
    BenchmarkResult result;
    result.elements = n;

    for (std::size_t repeat = 0; repeat < repeats; ++repeat) {
        auto data = original;
        const auto start = std::chrono::steady_clock::now();
        sort_in_place(data, algorithm, threads);
        const auto finish = std::chrono::steady_clock::now();
        measurements.push_back(
            std::chrono::duration<double>(finish - start).count());

        result.sorted = is_sorted(data);
        result.checksum_ok = checksums(data) == expected;
        if (!result.sorted || !result.checksum_ok) {
            throw std::logic_error("benchmark дал неверный результат");
        }
    }

    std::sort(measurements.begin(), measurements.end());
    if (repeats % 2 == 1) {
        result.seconds = measurements[repeats / 2];
    } else {
        result.seconds =
            (measurements[repeats / 2 - 1] + measurements[repeats / 2]) / 2.0;
    }
    result.elements_per_sec =
        result.seconds > 0.0 ? static_cast<double>(n) / result.seconds : 0.0;
    return result;
}

}
