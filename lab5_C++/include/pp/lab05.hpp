#pragma once

#include "pp/node_pool.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <vector>

namespace pp::lab05 {

class HazardRegistry {
public:
    static constexpr int kMaxSlots = 256;

    HazardRegistry();

    int acquire_slot();
    void release_slot(int slot);

    void announce(int slot, Node* node);
    void clear(int slot);
    Node* hazard(int slot) const;

    bool is_protected(Node* node) const;

private:
    struct alignas(64) Slot {
        std::atomic<Node*> hazard{nullptr};
        std::atomic<bool> used{false};
    };

    Slot slots_[kMaxSlots];
};

class StackNaive {
public:
    StackNaive() = default;

    void push(int value);
    std::optional<int> pop();

    std::optional<int> pop_with_hook(const std::function<void()>& hook);

    bool empty() const { return head_.load(std::memory_order_acquire) == nullptr; }
    NodePool& pool() { return pool_; }

private:
    std::atomic<Node*> head_{nullptr};
    NodePool pool_;
};

class StackGuarded {
public:
    static constexpr size_t kRetireThreshold = 2 * static_cast<size_t>(HazardRegistry::kMaxSlots);

    StackGuarded();
    ~StackGuarded();

    StackGuarded(const StackGuarded&) = delete;
    StackGuarded& operator=(const StackGuarded&) = delete;

    void push(int value);
    std::optional<int> pop();
    std::optional<int> pop_with_hook(const std::function<void()>& hook);

    bool empty() const { return head_.load(std::memory_order_acquire) == nullptr; }
    NodePool& pool() { return pool_; }

    void clear();
    size_t pending_count() const;

private:
    void retire(Node* node, int slot);
    void scan(int slot);

    std::atomic<Node*> head_{nullptr};
    NodePool pool_;
    HazardRegistry hazards_;

    struct alignas(64) RetiredSlot {
        std::vector<Node*> nodes;
    };
    RetiredSlot retired_[HazardRegistry::kMaxSlots];
};

struct StackResult {
    uint64_t pushed{0};
    uint64_t popped{0};
    int64_t push_sum{0};
    int64_t pop_sum{0};
    int64_t remaining_sum{0};
    uint64_t allocated{0};
    uint64_t freed{0};
};

struct AbaResult {
    std::string mode;
    bool reproduced{false};
    int64_t pushed_sum{0};
    int64_t popped_sum{0};
    int64_t remaining_sum{0};
};

struct DrainResult {
    uint64_t popped{0};
    bool lifo{true};
    bool empty_pop_failed{true};
};

StackResult run_stack(uint32_t threads, uint64_t ops, bool naive);
AbaResult run_aba(bool naive);
DrainResult run_drain(uint64_t items);

}
