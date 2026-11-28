#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

namespace pp {

enum class Schedule { Static, Dynamic, Guided };

inline constexpr std::size_t kMinChunk = 256;
inline constexpr std::size_t kCacheLine = 64;

struct RunResult {
    std::vector<std::uint64_t> values;
    std::vector<std::size_t> items;
    std::uint64_t checksum = 0;
    double seconds = 0.0;
    std::size_t min_items = 0;
    std::size_t max_items = 0;
};

struct Measurement {
    std::uint64_t checksum = 0;
    double seconds = 0.0;
};

std::string_view schedule_name(Schedule schedule);
Schedule parse_schedule(std::string_view name);

std::uint64_t reference_checksum(std::size_t n, bool skew = false);

RunResult parallel_map(std::size_t n, std::size_t threads, Schedule schedule,
                       bool skew = false);

Measurement measure_median(std::size_t n, std::size_t threads,
                           Schedule schedule, bool skew = false,
                           std::size_t repetitions = 5);

}
