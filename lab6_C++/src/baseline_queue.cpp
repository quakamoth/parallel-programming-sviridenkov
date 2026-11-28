#include "pp/baseline_queue.hpp"
#include "pp/solution.hpp"

namespace pp::lab06 {

BoundedMutexQueue::BoundedMutexQueue(std::size_t requested)
    : mask_(round_capacity(requested) - 1),
      cells_(std::make_unique<std::uint64_t[]>(mask_ + 1)) {}

bool BoundedMutexQueue::try_push(std::uint64_t value) {
    std::lock_guard<std::mutex> guard(mutex_);
    if (tail_ - head_ == mask_ + 1) {
        return false;
    }
    cells_[tail_ & mask_] = value;
    ++tail_;
    return true;
}

bool BoundedMutexQueue::try_pop(std::uint64_t& value) {
    std::lock_guard<std::mutex> guard(mutex_);
    if (head_ == tail_) {
        return false;
    }
    value = cells_[head_ & mask_];
    ++head_;
    return true;
}

}
