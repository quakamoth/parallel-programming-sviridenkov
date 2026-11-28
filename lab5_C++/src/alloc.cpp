#include "pp/lab05.hpp"

namespace pp::lab05 {

NodePool::~NodePool() {
    std::lock_guard<std::mutex> guard(mutex_);
    for (Node* node : owned_) {
        delete node;
    }
}

Node* NodePool::allocate(int value) {
    std::lock_guard<std::mutex> guard(mutex_);

    Node* node = nullptr;
    if (!free_.empty()) {
        node = free_.front();
        free_.pop_front();
    } else {
        node = new Node{};
        owned_.push_back(node);
        allocated_.fetch_add(1, std::memory_order_relaxed);
    }

    node->value = value;
    node->next = nullptr;
    return node;
}

void NodePool::deallocate(Node* node) {
    if (node == nullptr) {
        return;
    }
    std::lock_guard<std::mutex> guard(mutex_);
    free_.push_back(node);
    freed_.fetch_add(1, std::memory_order_relaxed);
}

void NodePool::clear_free_list() {
    std::lock_guard<std::mutex> guard(mutex_);
    free_.clear();
}

size_t NodePool::free_count() const {
    std::lock_guard<std::mutex> guard(mutex_);
    return free_.size();
}

}
