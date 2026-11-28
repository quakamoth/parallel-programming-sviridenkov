#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <vector>

namespace pp::lab05 {

struct Node {
    int value{0};
    Node* next{nullptr};
};

class NodePool {
public:
    NodePool() = default;
    ~NodePool();

    NodePool(const NodePool&) = delete;
    NodePool& operator=(const NodePool&) = delete;

    Node* allocate(int value);
    void deallocate(Node* node);

    void clear_free_list();

    uint64_t allocated() const { return allocated_.load(std::memory_order_relaxed); }
    uint64_t freed() const { return freed_.load(std::memory_order_relaxed); }
    size_t free_count() const;

private:
    mutable std::mutex mutex_;
    std::deque<Node*> free_;
    std::vector<Node*> owned_;
    std::atomic<uint64_t> allocated_{0};
    std::atomic<uint64_t> freed_{0};
};

}
