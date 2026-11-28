#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>

namespace pp::lab06 {

class BoundedMutexQueue {
public:
    explicit BoundedMutexQueue(std::size_t requested);

    bool try_push(std::uint64_t value);
    bool try_pop(std::uint64_t& value);
    std::size_t capacity() const noexcept { return mask_ + 1; }

private:
    mutable std::mutex mutex_;
    const std::size_t mask_;
    std::unique_ptr<std::uint64_t[]> cells_;
    std::size_t head_{0};
    std::size_t tail_{0};
};

}
