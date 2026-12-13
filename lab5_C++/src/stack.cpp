#include "pp/lab05.hpp"

#include <thread>

namespace pp::lab05 {

namespace {

void push_node(std::atomic<Node*>& head_slot, Node* node) noexcept {
    Node* head = head_slot.load(std::memory_order_relaxed);
    do {
        node->next = head;
    } while (!head_slot.compare_exchange_weak(head, node, std::memory_order_release,
                                               std::memory_order_relaxed));
}

}  // namespace

void StackNaive::push(int value) {
    push_node(head_, pool_.allocate(value));
}

std::optional<int> StackNaive::pop() {
    return pop_with_hook({});
}

std::optional<int> StackNaive::pop_with_hook(const std::function<void()>& hook) {
    for (;;) {
        Node* head = head_.load(std::memory_order_acquire);
        if (head == nullptr) {
            return std::nullopt;
        }

        Node* next = head->next;
        if (hook) {
            hook();
        }

        if (head_.compare_exchange_weak(head, next, std::memory_order_acq_rel,
                                        std::memory_order_acquire)) {
            const int value = head->value;
            pool_.deallocate(head);
            return value;
        }
    }
}

StackGuarded::StackGuarded() = default;
StackGuarded::~StackGuarded() {
    clear();
}

void StackGuarded::push(int value) {
    push_node(head_, pool_.allocate(value));
}

std::optional<int> StackGuarded::pop() {
    return pop_with_hook({});
}

std::optional<int> StackGuarded::pop_with_hook(const std::function<void()>& hook) {
    const int slot = hazards_.acquire_slot();
    if (slot < 0) {
        return std::nullopt;
    }
    struct SlotRelease {
        HazardRegistry& registry;
        int slot;
        ~SlotRelease() { registry.release_slot(slot); }
    } slot_release{hazards_, slot};

    for (;;) {
        Node* head = head_.load(std::memory_order_acquire);

        // Публикуем указатель в hazard-слот (SeqCst) и перепроверяем вершину стека:
        // если head не сменился, узел не будет возвращён в пул до снятия защиты.
        hazards_.announce(slot, head);

        if (head_.load(std::memory_order_seq_cst) != head) {
            continue;
        }

        if (head == nullptr) {
            hazards_.clear(slot);
            return std::nullopt;
        }

        Node* next = head->next;
        if (hook) {
            hook();
        }

        if (head_.compare_exchange_weak(head, next, std::memory_order_seq_cst,
                                        std::memory_order_acquire)) {
            const int value = head->value;
            hazards_.clear(slot);
            retire(head, slot);
            return value;
        }
    }
}

void StackGuarded::retire(Node* node, int slot) {
    retired_[slot].nodes.push_back(node);
    if (retired_[slot].nodes.size() >= kRetireThreshold) {
        scan(slot);
    }
}

void StackGuarded::scan(int slot) {
    std::vector<Node*>& pending = retired_[slot].nodes;

    size_t keep = 0;
    for (size_t i = 0; i < pending.size(); ++i) {
        Node* node = pending[i];
        if (hazards_.is_protected(node)) {
            pending[keep++] = node;
        } else {
            pool_.deallocate(node);
        }
    }
    pending.resize(keep);
}

size_t StackGuarded::pending_count() const {
    size_t count = 0;
    for (const auto& pending : retired_) {
        count += pending.nodes.size();
    }
    return count;
}

void StackGuarded::clear() {
    while (pop()) {
    }
    for (int slot = 0; slot < HazardRegistry::kMaxSlots; ++slot) {
        scan(slot);
    }
}

}
