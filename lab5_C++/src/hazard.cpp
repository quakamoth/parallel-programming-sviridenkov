#include "pp/lab05.hpp"

namespace pp::lab05 {

HazardRegistry::HazardRegistry() = default;

int HazardRegistry::acquire_slot() {
    for (int i = 0; i < kMaxSlots; ++i) {
        bool expected = false;
        if (slots_[i].used.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            slots_[i].hazard.store(nullptr, std::memory_order_relaxed);
            return i;
        }
    }
    return -1;
}

void HazardRegistry::release_slot(int slot) {
    if (slot < 0 || slot >= kMaxSlots) {
        return;
    }
    slots_[slot].hazard.store(nullptr, std::memory_order_release);
    slots_[slot].used.store(false, std::memory_order_release);
}

void HazardRegistry::announce(int slot, Node* node) {
    if (slot < 0 || slot >= kMaxSlots) {
        return;
    }
    slots_[slot].hazard.store(node, std::memory_order_seq_cst);
}

void HazardRegistry::clear(int slot) {
    if (slot < 0 || slot >= kMaxSlots) {
        return;
    }
    slots_[slot].hazard.store(nullptr, std::memory_order_seq_cst);
}

Node* HazardRegistry::hazard(int slot) const {
    if (slot < 0 || slot >= kMaxSlots) {
        return nullptr;
    }
    return slots_[slot].hazard.load(std::memory_order_seq_cst);
}

bool HazardRegistry::is_protected(Node* node) const {
    if (node == nullptr) {
        return false;
    }
    for (int i = 0; i < kMaxSlots; ++i) {
        if (slots_[i].hazard.load(std::memory_order_seq_cst) == node) {
            return true;
        }
    }
    return false;
}

}
