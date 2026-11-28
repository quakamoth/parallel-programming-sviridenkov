#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>

namespace pp::lab06 {

inline constexpr std::size_t kCacheLineSize = 64;

std::size_t round_capacity(std::size_t requested);

class BoundedMpmcQueue {
public:
    explicit BoundedMpmcQueue(std::size_t requested);

    bool try_push(std::uint64_t value) noexcept;
    bool try_pop(std::uint64_t& value) noexcept;
    std::size_t capacity() const noexcept { return mask_ + 1; }

private:
    struct alignas(kCacheLineSize) Cell {
        std::atomic<std::size_t> sequence{0};
        std::uint64_t value{0};
    };

    struct alignas(kCacheLineSize) EnqueuePosition {
        std::atomic<std::size_t> value{0};
    };

    struct alignas(kCacheLineSize) DequeuePosition {
        std::atomic<std::size_t> value{0};
    };

    const std::size_t mask_;
    EnqueuePosition enqueue_{};
    DequeuePosition dequeue_{};
    std::unique_ptr<Cell[]> cells_;
};

struct QueueResult {
    std::uint64_t produced{};
    std::uint64_t consumed{};
    std::uint64_t push_sum{};
    std::uint64_t pop_sum{};
    std::uint64_t remaining_sum{};
    std::uint64_t push_retries{};
    std::uint64_t pop_retries{};
    std::size_t capacity{};
};

struct BoundsResult {
    std::size_t requested{};
    std::size_t capacity{};
    std::size_t accepted{};
    bool full_push_refused{};
    bool empty_pop_refused{};
};

struct FifoResult {
    std::uint64_t items{};
    bool fifo{};
};

struct BenchResult {
    std::uint64_t items{};
    double seconds{};
    double items_per_sec{};
};

QueueResult run_queue(std::size_t producers, std::size_t consumers,
                      std::uint64_t items, std::size_t capacity);
QueueResult run_stress(std::size_t producers, std::size_t consumers,
                       std::uint64_t items);
BoundsResult run_bounds(std::size_t requested);
FifoResult run_fifo(std::uint64_t items, std::size_t capacity);
BenchResult run_bench(std::string_view algorithm, std::size_t producers,
                      std::size_t consumers, std::uint64_t items,
                      std::size_t capacity);

}
