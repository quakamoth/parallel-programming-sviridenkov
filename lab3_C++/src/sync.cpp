#include "pp/lab03.hpp"

namespace pp::lab03 {

void CondVar::wait(MutexGuard& guard) {
    // Регистрируем ожидающего до освобождения мьютекса, иначе notify_one/notify_all
    // между unlock() и wait() мог бы потеряться.
    std::shared_ptr<Waiter> waiter;
    uint64_t observed_generation = 0;
    {
        MutexGuard queue_guard(queue_mutex_);
        observed_generation = generation_.load(std::memory_order_acquire);
        waiter = std::make_shared<Waiter>(observed_generation);
        queue_.push_back(waiter);
        waiters_.fetch_add(1, std::memory_order_seq_cst);
    }

    guard.unlock();

    while (waiter->generation.load(std::memory_order_acquire) == observed_generation) {
        waiter->generation.wait(observed_generation, std::memory_order_relaxed);
    }

    {
        MutexGuard queue_guard(queue_mutex_);
        for (auto it = queue_.begin(); it != queue_.end(); ++it) {
            if (it->get() == waiter.get()) {
                queue_.erase(it);
                break;
            }
        }
        waiters_.fetch_sub(1, std::memory_order_seq_cst);
    }

    guard.lock();
}

void CondVar::notify_one() {
    notifications_.fetch_add(1, std::memory_order_relaxed);
    std::shared_ptr<Waiter> target;
    {
        MutexGuard queue_guard(queue_mutex_);
        const uint64_t next = generation_.fetch_add(1, std::memory_order_release) + 1;
        if (!queue_.empty()) {
            target = std::move(queue_.front());
            queue_.erase(queue_.begin());
            target->generation.store(next, std::memory_order_release);
        }
    }

    if (target) {
        target->generation.notify_all();
    }
}

void CondVar::notify_all() {
    notifications_.fetch_add(1, std::memory_order_relaxed);
    std::vector<std::shared_ptr<Waiter>> targets;
    uint64_t next = 0;
    {
        MutexGuard queue_guard(queue_mutex_);
        next = generation_.fetch_add(1, std::memory_order_release) + 1;
        targets.swap(queue_);
    }

    for (const auto& waiter : targets) {
        waiter->generation.store(next, std::memory_order_release);
        waiter->generation.notify_all();
    }
}

Semaphore::Semaphore(uint32_t permits) : permits_(permits) {}

void Semaphore::acquire() {
    for (;;) {
        uint32_t current = permits_.load(std::memory_order_acquire);

        while (current > 0) {
            if (permits_.compare_exchange_weak(current, current - 1, std::memory_order_acquire,
                                               std::memory_order_relaxed)) {
                return;
            }
        }

        waiters_.fetch_add(1, std::memory_order_seq_cst);
        permits_.wait(0, std::memory_order_relaxed);
        waiters_.fetch_sub(1, std::memory_order_seq_cst);
    }
}

bool Semaphore::try_acquire() {
    uint32_t current = permits_.load(std::memory_order_acquire);
    while (current > 0) {
        if (permits_.compare_exchange_weak(current, current - 1, std::memory_order_acquire,
                                           std::memory_order_relaxed)) {
            return true;
        }
    }
    return false;
}

void Semaphore::release(uint32_t n) {
    if (n == 0) {
        return;
    }
    permits_.fetch_add(n, std::memory_order_release);
    if (n == 1) {
        permits_.notify_one();
    } else {
        permits_.notify_all();
    }
}

Barrier::Barrier(uint32_t parties) : parties_(parties == 0 ? 1u : parties) {}

bool Barrier::arrive_and_wait() {
    MutexGuard phase_guard(phase_mutex_);
    // Generation отличает следующую фазу барьера от текущей и защищает от ложного пробуждения.
    const uint32_t generation = generation_.load(std::memory_order_acquire);
    const uint32_t arrived = arrived_.fetch_add(1, std::memory_order_acq_rel) + 1;

    if (arrived == parties_) {
        arrived_.store(0, std::memory_order_relaxed);
        generation_.fetch_add(1, std::memory_order_release);
        generation_.notify_all();
        return true;
    }

    phase_guard.unlock();
    while (generation_.load(std::memory_order_acquire) == generation) {
        generation_.wait(generation, std::memory_order_relaxed);
    }
    return false;
}

Latch::Latch(uint32_t count) : remaining_(count) {}

void Latch::count_down(uint32_t n) {
    if (n == 0) {
        return;
    }
    uint32_t current = remaining_.load(std::memory_order_acquire);
    for (;;) {
        if (current == 0) {
            return;
        }
        const uint32_t next = current > n ? current - n : 0;
        if (remaining_.compare_exchange_weak(current, next, std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
            if (next == 0) {
                remaining_.notify_all();
            }
            return;
        }
    }
}

void Latch::wait() {
    for (;;) {
        const uint32_t current = remaining_.load(std::memory_order_acquire);
        if (current == 0) {
            return;
        }
        remaining_.wait(current, std::memory_order_relaxed);
        if (remaining_.load(std::memory_order_acquire) != 0) {
            premature_.fetch_add(1, std::memory_order_relaxed);
        }
    }
}

bool Latch::try_wait() const {
    return remaining_.load(std::memory_order_acquire) == 0;
}

}
