#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace pp {

inline constexpr std::size_t kMaxStages = 128;
inline constexpr std::size_t kMaxWorkers = 256;

// Ограниченный многопоточный канал поверх мьютекса, двух условных переменных и кольцевого буфера.
// Поддерживает capacity == 0 (синхронное рандеву) и capacity >= 1 (буферизованный канал).
template <typename T>
class BoundedChannel {
public:
    explicit BoundedChannel(std::size_t capacity)
        : capacity_(capacity), buffer_(capacity) {}

    BoundedChannel(const BoundedChannel&) = delete;
    BoundedChannel& operator=(const BoundedChannel&) = delete;

    bool send(T value) {
        std::unique_lock<std::mutex> lock(mutex_);
        if (capacity_ == 0) {
            while ((rendezvous_active_ || !closed_) &&
                   (rendezvous_active_ && !closed_)) {
                ++waiting_senders_;
                not_full_.wait(lock);
                --waiting_senders_;
            }
            if (closed_) {
                return false;
            }
            rendezvous_active_ = true;
            rendezvous_taken_ = false;
            rendezvous_item_.emplace(std::move(value));
            ++send_blocks_;
            if (waiting_receivers_ > 0) {
                not_empty_.notify_one();
            }
            while (!rendezvous_taken_ && !closed_) {
                ++waiting_senders_;
                not_full_.wait(lock);
                --waiting_senders_;
            }
            const bool delivered = rendezvous_taken_;
            rendezvous_item_.reset();
            rendezvous_active_ = false;
            rendezvous_taken_ = false;
            if (waiting_senders_ > 0) {
                not_full_.notify_one();
            }
            return delivered;
        }

        while (size_ == capacity_ && !closed_) {
            ++send_blocks_;
            ++waiting_senders_;
            not_full_.wait(lock);
            --waiting_senders_;
        }
        if (closed_) {
            return false;
        }
        buffer_[tail_].emplace(std::move(value));
        tail_ = (tail_ + 1) % capacity_;
        ++size_;
        if (waiting_receivers_ > 0) {
            not_empty_.notify_one();
        }
        return true;
    }

    bool try_send(T value) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_) {
            return false;
        }
        if (capacity_ == 0) {
            if (rendezvous_active_ || waiting_receivers_ == 0) {
                return false;
            }
            rendezvous_active_ = true;
            rendezvous_taken_ = false;
            rendezvous_item_.emplace(std::move(value));
            not_empty_.notify_one();
            return true;
        }
        if (size_ == capacity_) {
            return false;
        }
        buffer_[tail_].emplace(std::move(value));
        tail_ = (tail_ + 1) % capacity_;
        ++size_;
        if (waiting_receivers_ > 0) {
            not_empty_.notify_one();
        }
        return true;
    }

    std::optional<T> receive() {
        std::unique_lock<std::mutex> lock(mutex_);
        if (capacity_ == 0) {
            while (!rendezvous_item_.has_value() && !closed_) {
                ++waiting_receivers_;
                not_empty_.wait(lock);
                --waiting_receivers_;
            }
            if (!rendezvous_item_.has_value()) {
                return std::nullopt;
            }
            T out = std::move(*rendezvous_item_);
            rendezvous_item_.reset();
            rendezvous_taken_ = true;
            not_full_.notify_all();
            return out;
        }

        // Сначала ждём появления данных или закрытия канала.
        while (size_ == 0 && !closed_) {
            ++waiting_receivers_;
            not_empty_.wait(lock);
            --waiting_receivers_;
        }
        // КРИТИЧНО: сначала проверяем наличие данных, и только потом признак закрытия!
        if (size_ > 0) {
            T out = std::move(*buffer_[head_]);
            buffer_[head_].reset();
            head_ = (head_ + 1) % capacity_;
            --size_;
            if (waiting_senders_ > 0) {
                not_full_.notify_one();
            }
            return out;
        }
        return std::nullopt;
    }

    std::optional<T> try_receive() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (capacity_ == 0) {
            if (!rendezvous_item_.has_value()) {
                return std::nullopt;
            }
            T out = std::move(*rendezvous_item_);
            rendezvous_item_.reset();
            rendezvous_taken_ = true;
            not_full_.notify_all();
            return out;
        }
        if (size_ == 0) {
            return std::nullopt;
        }
        T out = std::move(*buffer_[head_]);
        buffer_[head_].reset();
        head_ = (head_ + 1) % capacity_;
        --size_;
        if (waiting_senders_ > 0) {
            not_full_.notify_one();
        }
        return out;
    }

    void close() {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_ = true;
        not_empty_.notify_all();
        not_full_.notify_all();
    }

    std::size_t capacity() const noexcept { return capacity_; }

    std::size_t send_blocks() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return send_blocks_;
    }

    bool is_closed() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return closed_;
    }

    std::size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return size_;
    }

private:
    const std::size_t capacity_;
    mutable std::mutex mutex_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
    std::vector<std::optional<T>> buffer_;
    std::size_t head_{0};
    std::size_t tail_{0};
    std::size_t size_{0};
    std::size_t waiting_senders_{0};
    std::size_t waiting_receivers_{0};
    std::size_t send_blocks_{0};
    bool closed_{false};

    bool rendezvous_active_{false};
    bool rendezvous_taken_{false};
    std::optional<T> rendezvous_item_;
};

// Область структурной конкурентности: ни один потомок не может пережить TaskScope.
class TaskScope {
public:
    TaskScope() = default;
    ~TaskScope();

    TaskScope(const TaskScope&) = delete;
    TaskScope& operator=(const TaskScope&) = delete;

    std::stop_token token() const noexcept { return stop_source_.get_token(); }
    std::size_t spawned() const noexcept { return spawned_.load(std::memory_order_acquire); }
    std::size_t completed() const noexcept { return completed_.load(std::memory_order_acquire); }

    void on_cancel(std::function<void()> hook);
    void cancel();

    template <typename F>
    void spawn(F fn) {
        spawned_.fetch_add(1, std::memory_order_acq_rel);
        std::stop_token tok = stop_source_.get_token();
        workers_.emplace_back([this, fn = std::move(fn), tok](std::stop_token) mutable {
            try {
                fn(tok);
            } catch (const std::exception& exc) {
                record_error(std::current_exception(), exc.what());
            } catch (...) {
                record_error(std::current_exception(), "неизвестная ошибка потомка");
            }
            completed_.fetch_add(1, std::memory_order_acq_rel);
        });
    }

    void join();
    std::optional<std::string> join_nothrow();

private:
    void record_error(std::exception_ptr err, std::string message);

    std::stop_source stop_source_;
    mutable std::mutex mutex_;
    std::exception_ptr first_error_;
    std::string first_error_message_;
    std::vector<std::function<void()>> cancel_hooks_;
    std::atomic<std::size_t> spawned_{0};
    std::atomic<std::size_t> completed_{0};
    // Объявляем последним, чтобы деструктор при любом сценарии дождался потоков.
    std::vector<std::jthread> workers_;
};

std::uint64_t stage_transform(std::uint64_t value, std::size_t stage);
std::uint64_t expected_pipeline_checksum(std::uint64_t items, std::size_t stages);

struct ChannelReport {
    std::uint64_t sent{0};
    std::uint64_t received{0};
    std::uint64_t sum{0};
    std::uint64_t expected_sum{0};
    std::uint64_t xor_value{0};
    std::uint64_t expected_xor{0};
    std::size_t send_blocks{0};
    bool send_after_close_refused{false};
    bool receive_after_close_drains{false};
    std::string json() const;
};

struct PipelineReport {
    std::uint64_t items{0};
    std::size_t stages{0};
    std::uint64_t checksum{0};
    std::uint64_t expected{0};
    std::uint64_t received{0};
    std::string json() const;
};

struct CancelReport {
    double elapsed_ms{0.0};
    std::uint64_t processed{0};
    std::size_t spawned{0};
    std::size_t completed{0};
    bool all_joined{false};
    std::string json() const;
};

struct ScopeReport {
    std::size_t spawned{0};
    std::size_t completed{0};
    bool error_propagated{false};
    std::string message;
    std::string json() const;
};

struct BenchReport {
    std::uint64_t items{0};
    double seconds{0.0};
    double items_per_sec{0.0};
    bool correct{false};
    std::string json() const;
};

ChannelReport run_channel_scenario(std::size_t cap, std::uint64_t items,
                                   std::size_t senders, std::size_t receivers);
PipelineReport run_pipeline_scenario(std::uint64_t items, std::size_t stages, std::size_t cap);
CancelReport run_cancel_scenario(std::size_t stages, std::size_t hold_ms);
ScopeReport run_scope_scenario(std::size_t children, bool fail);
BenchReport run_bench_scenario(std::uint64_t items, std::size_t stages, std::size_t cap);

}  // namespace pp
