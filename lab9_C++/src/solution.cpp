#include "pp/solution.hpp"

#include <algorithm>
#include <bit>
#include <chrono>
#include <limits>
#include <ranges>
#include <stdexcept>
#include <thread>
#include <vector>

namespace pp {
namespace {

std::uint64_t next_xorshift64(std::uint64_t& state) noexcept {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    return state;
}

template <typename Fn>
void parallel_for(std::size_t count, Fn&& fn) {
    if (count == 0) {
        return;
    }
    if (count == 1) {
        fn(0);
        return;
    }
    std::vector<std::jthread> workers;
    workers.reserve(count - 1);
    for (std::size_t i = 1; i < count; ++i) {
        workers.emplace_back([&fn, i] { fn(i); });
    }
    fn(0);
}

void merge_sort_range(std::span<std::uint64_t> data, std::span<std::uint64_t> buf,
                      unsigned depth, unsigned max_depth) {
    if (data.size() <= merge_sort_threshold || depth == max_depth) {
        std::ranges::sort(data);
        return;
    }
    const std::size_t mid = data.size() / 2;
    auto left = data.first(mid);
    auto right = data.subspan(mid);
    auto lbuf = buf.first(mid);
    auto rbuf = buf.subspan(mid);

    {
        std::jthread worker([left, lbuf, depth, max_depth] {
            merge_sort_range(left, lbuf, depth + 1, max_depth);
        });
        merge_sort_range(right, rbuf, depth + 1, max_depth);
    }

    std::ranges::merge(left, right, buf.begin());
    std::ranges::copy(buf, data.begin());
}

void sample_sort(std::vector<std::uint64_t>& data, std::size_t threads) {
    if (data.size() <= 1 || threads <= 1) {
        std::ranges::sort(data);
        return;
    }

    const std::size_t count = std::min(threads, data.size());
    const std::size_t base = data.size() / count;
    const std::size_t rem = data.size() % count;

    std::vector<std::size_t> offsets(count + 1, 0);
    for (std::size_t b = 0; b < count; ++b) {
        offsets[b + 1] = offsets[b] + base + (b < rem ? 1U : 0U);
    }

    std::span<std::uint64_t> span(data);
    parallel_for(count, [&](std::size_t b) {
        std::ranges::sort(span.subspan(offsets[b], offsets[b + 1] - offsets[b]));
    });

    if (count > std::numeric_limits<std::size_t>::max() / count) {
        throw std::length_error("слишком много потоков для выборки PSRS");
    }

    std::vector<std::uint64_t> samples;
    samples.reserve(count * count);
    for (std::size_t b = 0; b < count; ++b) {
        const std::size_t len = offsets[b + 1] - offsets[b];
        for (std::size_t i = 0; i < count; ++i) {
            samples.push_back(data[offsets[b] + (i * len + len / 2) / count]);
        }
    }
    std::ranges::sort(samples);

    std::vector<std::uint64_t> splitters(count - 1);
    for (std::size_t i = 0; i < splitters.size(); ++i) {
        splitters[i] = samples[(i + 1) * count - 1];
    }

    std::vector<std::vector<std::size_t>> bounds(count, std::vector<std::size_t>(count + 1));
    parallel_for(count, [&](std::size_t b) {
        auto& row = bounds[b];
        row[0] = offsets[b];
        row[count] = offsets[b + 1];
        for (std::size_t k = 1; k < count; ++k) {
            auto sub = span.subspan(row[k - 1], offsets[b + 1] - row[k - 1]);
            row[k] = row[k - 1] + static_cast<std::size_t>(
                std::ranges::upper_bound(sub, splitters[k - 1]) - sub.begin());
        }
    });

    std::vector<std::size_t> bucket_offsets(count + 1, 0);
    for (std::size_t k = 0; k < count; ++k) {
        std::size_t len = 0;
        for (std::size_t b = 0; b < count; ++b) {
            len += bounds[b][k + 1] - bounds[b][k];
        }
        bucket_offsets[k + 1] = bucket_offsets[k] + len;
    }

    std::vector<std::uint64_t> out(data.size());
    std::span<std::uint64_t> out_span(out);
    parallel_for(count, [&](std::size_t k) {
        auto dst_bucket = out_span.subspan(bucket_offsets[k], bucket_offsets[k + 1] - bucket_offsets[k]);
        std::size_t pos = 0;
        for (std::size_t b = 0; b < count; ++b) {
            auto src = span.subspan(bounds[b][k], bounds[b][k + 1] - bounds[b][k]);
            std::ranges::copy(src, dst_bucket.begin() + static_cast<std::ptrdiff_t>(pos));
            pos += src.size();
        }
        std::ranges::sort(dst_bucket);
    });

    data.swap(out);
}

}  // namespace

std::vector<std::uint64_t> generate_dataset(std::size_t n, Dataset dataset, std::uint64_t seed) {
    std::vector<std::uint64_t> data(n);
    std::uint64_t state = seed == 0 ? 0x9E3779B97F4A7C15ULL : seed;
    for (std::size_t i = 0; i < n; ++i) {
        switch (dataset) {
            case Dataset::Random:
                data[i] = next_xorshift64(state);
                break;
            case Dataset::Sorted:
                data[i] = i;
                break;
            case Dataset::Reversed:
                data[i] = n - i;
                break;
            case Dataset::Equal:
                data[i] = 42;
                break;
            case Dataset::FewUnique:
                data[i] = next_xorshift64(state) % 8;
                break;
        }
    }
    return data;
}

void sort_in_place(std::vector<std::uint64_t>& data, Algorithm algorithm, std::size_t threads) {
    if (threads == 0) {
        throw std::invalid_argument("число потоков должно быть больше нуля");
    }
    if (algorithm == Algorithm::Sequential || threads == 1) {
        std::ranges::sort(data);
        return;
    }
    if (algorithm == Algorithm::Merge) {
        if (data.size() <= merge_sort_threshold) {
            std::ranges::sort(data);
            return;
        }
        std::vector<std::uint64_t> buf(data.size());
        const unsigned max_depth = static_cast<unsigned>(std::bit_width(threads) - 1);
        merge_sort_range(data, buf, 0, max_depth);
        return;
    }
    sample_sort(data, threads);
}

Checksums checksums(std::span<const std::uint64_t> data) noexcept {
    Checksums r;
    for (std::uint64_t v : data) {
        r.sum += v;
        r.xor_value ^= v;
    }
    return r;
}

bool is_sorted(std::span<const std::uint64_t> data) noexcept {
    return std::ranges::is_sorted(data);
}

SortReport sort_and_check(std::vector<std::uint64_t>& data, Algorithm algorithm, std::size_t threads) {
    const Checksums exp = checksums(data);
    sort_in_place(data, algorithm, threads);
    const Checksums act = checksums(data);
    return {is_sorted(data), act == exp, act, exp};
}

BenchmarkResult benchmark(std::size_t n, std::size_t threads, Algorithm algorithm,
                          std::uint64_t seed, std::size_t repeats) {
    if (threads == 0 || repeats == 0) {
        throw std::invalid_argument("число потоков и повторов должно быть больше нуля");
    }
    const auto orig = generate_dataset(n, Dataset::Random, seed);
    const Checksums exp = checksums(orig);

    auto warm = orig;
    if (const auto w = sort_and_check(warm, algorithm, threads); !w.sorted || !w.checksum_ok) {
        throw std::logic_error("прогрев бенчмарка завершился с ошибкой");
    }

    std::vector<double> times;
    times.reserve(repeats);
    for (std::size_t r = 0; r < repeats; ++r) {
        auto data = orig;
        const auto t0 = std::chrono::steady_clock::now();
        sort_in_place(data, algorithm, threads);
        times.push_back(std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count());
        if (!is_sorted(data) || checksums(data) != exp) {
            throw std::logic_error("проверка результата бенчмарка не прошла");
        }
    }

    std::ranges::sort(times);
    const double sec = repeats % 2 == 1 ? times[repeats / 2]
                                        : (times[repeats / 2 - 1] + times[repeats / 2]) / 2.0;
    return {n, sec, sec > 0.0 ? static_cast<double>(n) / sec : 0.0, true, true};
}

}  // namespace pp
