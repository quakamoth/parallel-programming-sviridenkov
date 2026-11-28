#include "pp/solution.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <limits>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

namespace pp {
namespace {

constexpr std::uint64_t kGolden = 0x9E3779B97F4A7C15ULL;
constexpr std::uint64_t kMix1 = 0xBF58476D1CE4E5B9ULL;
constexpr std::uint64_t kMix2 = 0x94D049BB133111EBULL;

struct alignas(kCacheLine) WorkerStats {
    std::uint64_t checksum = 0;
    std::size_t items = 0;
};
static_assert(sizeof(WorkerStats) == kCacheLine);

std::size_t checked_size(std::size_t value, std::size_t max_value,
                         std::string_view name) {
    if (value > max_value) {
        throw std::invalid_argument(std::string(name) + " слишком велик");
    }
    return value;
}

template <bool Skew>
std::uint64_t rounds_for(std::size_t i, std::size_t n) {
    if constexpr (!Skew) {
        return 16;
    } else {
        return 1 + (63ULL * static_cast<std::uint64_t>(i)) /
                       static_cast<std::uint64_t>(n);
    }
}

std::uint64_t mix(std::uint64_t value, std::uint64_t rounds) {
    std::uint64_t state = value;
    for (std::uint64_t round = 0; round < rounds; ++round) {
        state += kGolden;
        std::uint64_t z = state;
        z = (z ^ (z >> 30)) * kMix1;
        z = (z ^ (z >> 27)) * kMix2;
        state = z ^ (z >> 31);
    }
    return state;
}

template <bool Skew>
void process_range(std::uint64_t* output, std::size_t begin, std::size_t end,
                   std::size_t n, WorkerStats& stats) {
    std::uint64_t sum = 0;
    for (std::size_t i = begin; i < end; ++i) {
        const auto value = mix(static_cast<std::uint64_t>(i) + 1,
                               rounds_for<Skew>(i, n));
        output[i] = value;
        sum += value;
    }
    stats.checksum += sum;
    stats.items += end - begin;
}

template <bool Skew>
void dynamic_worker(std::uint64_t* output, std::size_t n,
                    std::atomic<std::size_t>& cursor, bool guided,
                    std::size_t threads, WorkerStats& stats) {
    for (;;) {
        std::size_t begin = 0;
        std::size_t chunk = kMinChunk;
        if (guided) {
            begin = cursor.load(std::memory_order_relaxed);
            for (;;) {
                if (begin >= n) {
                    return;
                }
                chunk = std::max(kMinChunk, (n - begin) / threads / 2);
                const std::size_t next = begin + std::min(n - begin, chunk);
                if (cursor.compare_exchange_weak(begin, next,
                                                 std::memory_order_relaxed,
                                                 std::memory_order_relaxed)) {
                    chunk = next - begin;
                    break;
                }
            }
        } else {
            begin = cursor.fetch_add(chunk, std::memory_order_relaxed);
            if (begin >= n) {
                break;
            }
        }
        const std::size_t end = begin + std::min(n - begin, chunk);
        process_range<Skew>(output, begin, end, n, stats);
    }
}

template <bool Skew>
void run_workers(std::size_t n, std::size_t threads, Schedule schedule,
                 std::uint64_t* output, std::vector<WorkerStats>& stats) {
    alignas(kCacheLine) std::atomic<std::size_t> cursor{0};
    auto worker = [&, n, threads, schedule](std::size_t id) {
        if (schedule == Schedule::Static) {
            const std::size_t base = n / threads;
            const std::size_t remainder = n % threads;
            const std::size_t begin = id * base + std::min(id, remainder);
            const std::size_t end = begin + base + (id < remainder ? 1 : 0);
            process_range<Skew>(output, begin, end, n, stats[id]);
        } else {
            dynamic_worker<Skew>(output, n, cursor,
                                 schedule == Schedule::Guided, threads,
                                 stats[id]);
        }
    };

    if (threads == 1) {
        worker(0);
        return;
    }

    std::vector<std::thread> workers;
    workers.reserve(threads - 1);
    try {
        for (std::size_t id = 1; id < threads; ++id) {
            workers.emplace_back(worker, id);
        }
    } catch (...) {
        for (auto& thread : workers) {
            thread.join();
        }
        throw;
    }
    worker(0);
    for (auto& thread : workers) {
        thread.join();
    }
}

RunResult execute(std::size_t n, std::size_t threads, Schedule schedule,
                  bool skew) {
    if (threads == 0) {
        throw std::invalid_argument("число потоков должно быть больше нуля");
    }
    checked_size(threads, std::vector<WorkerStats>().max_size(), "threads");
    const std::size_t max_n = std::min(
        std::vector<std::uint64_t>().max_size(),
        std::numeric_limits<std::size_t>::max() / 63);
    checked_size(n, max_n, "n");

    RunResult result;
    result.values.resize(n);
    result.items.resize(threads, 0);
    std::vector<WorkerStats> stats(threads);

    if (n == 0) {
        result.min_items = 0;
        result.max_items = 0;
        result.seconds = 0.0;
        return result;
    }

    const auto start = std::chrono::steady_clock::now();
    if (skew) {
        run_workers<true>(n, threads, schedule, result.values.data(), stats);
    } else {
        run_workers<false>(n, threads, schedule, result.values.data(), stats);
    }
    const auto finish = std::chrono::steady_clock::now();
    result.seconds = std::chrono::duration<double>(finish - start).count();

    for (std::size_t id = 0; id < threads; ++id) {
        result.items[id] = stats[id].items;
        result.checksum += stats[id].checksum;
    }
    const auto [min_it, max_it] =
        std::minmax_element(result.items.begin(), result.items.end());
    result.min_items = *min_it;
    result.max_items = *max_it;
    const std::size_t total = std::accumulate(result.items.begin(),
                                              result.items.end(),
                                              std::size_t{0});
    if (total != n) {
        throw std::logic_error("расписание потеряло или повторило элементы");
    }
    return result;
}

double median(std::vector<double> samples) {
    std::sort(samples.begin(), samples.end());
    return samples[samples.size() / 2];
}

}

std::string_view schedule_name(Schedule schedule) {
    switch (schedule) {
        case Schedule::Static: return "static";
        case Schedule::Dynamic: return "dynamic";
        case Schedule::Guided: return "guided";
    }
    throw std::invalid_argument("неизвестная стратегия");
}

Schedule parse_schedule(std::string_view name) {
    if (name == "static") return Schedule::Static;
    if (name == "dynamic") return Schedule::Dynamic;
    if (name == "guided") return Schedule::Guided;
    throw std::invalid_argument("неизвестная стратегия: " + std::string(name));
}

std::uint64_t reference_checksum(std::size_t n, bool skew) {
    checked_size(n, std::numeric_limits<std::size_t>::max() / 63, "n");
    std::uint64_t checksum = 0;
    for (std::size_t i = 0; i < n; ++i) {
        const std::uint64_t rounds = skew ? rounds_for<true>(i, n) : 16;
        checksum += mix(static_cast<std::uint64_t>(i) + 1, rounds);
    }
    return checksum;
}

RunResult parallel_map(std::size_t n, std::size_t threads, Schedule schedule,
                       bool skew) {
    return execute(n, threads, schedule, skew);
}

Measurement measure_median(std::size_t n, std::size_t threads,
                           Schedule schedule, bool skew,
                           std::size_t repetitions) {
    if (repetitions == 0) {
        throw std::invalid_argument("число повторов должно быть больше нуля");
    }
    RunResult warmup = execute(n, threads, schedule, skew);
    std::vector<double> samples;
    samples.reserve(repetitions);
    Measurement result{warmup.checksum, 0.0};
    for (std::size_t i = 0; i < repetitions; ++i) {
        RunResult run = execute(n, threads, schedule, skew);
        if (run.checksum != result.checksum) {
            throw std::logic_error("checksum изменился между прогонами");
        }
        samples.push_back(run.seconds);
    }
    result.seconds = median(std::move(samples));
    return result;
}

}
