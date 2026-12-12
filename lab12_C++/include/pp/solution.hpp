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

template <typename T>
class BoundedChannel {
public:
    explicit BoundedChannel(std::size_t capacity)
        : capacity_(capacity), buffer_(capacity) {}

    BoundedChannel(const BoundedChannel&) = delete;
    BoundedChannel& operator=(const BoundedChannel&) = delete;

    bool send(T value) {
        std::unique_lock lock(mutex_);
        if (capacity_ == 0) {
            return send_rendezvous(lock, std::move(value));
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
        push_buffered(std::move(value));
        return true;
    }

    bool try_send(T value) {
        std::lock_guard lock(mutex_);
        if (closed_) {
            return false;
        }
        if (capacity_ == 0) {
            if (rv_busy_ || rv_item_.has_value() || waiting_receivers_ == 0) {
                return false;
            }
            rv_item_.emplace(std::move(value));
            not_empty_.notify_one();
            return true;
        }
        if (size_ == capacity_) {
            return false;
        }
        push_buffered(std::move(value));
        return true;
    }

    std::optional<T> receive() {
        std::unique_lock lock(mutex_);
        if (capacity_ == 0) {
            while (!rv_item_.has_value() && !closed_) {
                ++waiting_receivers_;
                not_empty_.wait(lock);
                --waiting_receivers_;
            }
            return pop_locked();
        }
        while (size_ == 0 && !closed_) {
            ++waiting_receivers_;
            not_empty_.wait(lock);
            --waiting_receivers_;
        }
        // Сначала забираем остаток буфера, даже если канал уже закрыт.
        return pop_locked();
    }

    std::optional<T> try_receive() {
        std::lock_guard lock(mutex_);
        return pop_locked();
    }

    void close() {
        std::lock_guard lock(mutex_);
        closed_ = true;
        not_empty_.notify_all();
        not_full_.notify_all();
    }

    std::size_t capacity() const noexcept { return capacity_; }

    std::size_t send_blocks() const {
        std::lock_guard lock(mutex_);
        return send_blocks_;
    }

    bool is_closed() const {
        std::lock_guard lock(mutex_);
        return closed_;
    }

private:
    bool send_rendezvous(std::unique_lock<std::mutex>& lock, T value) {
        while ((rv_busy_ || rv_item_.has_value()) && !closed_) {
            ++waiting_senders_;
            not_full_.wait(lock);
            --waiting_senders_;
        }
        if (closed_) {
            return false;
        }
        rv_busy_ = true;
        rv_item_.emplace(std::move(value));
        ++send_blocks_;
        if (waiting_receivers_ > 0) {
            not_empty_.notify_one();
        }
        while (rv_item_.has_value() && !closed_) {
            ++waiting_senders_;
            not_full_.wait(lock);
            --waiting_senders_;
        }
        const bool delivered = !rv_item_.has_value();
        rv_item_.reset();
        rv_busy_ = false;
        if (waiting_senders_ > 0) {
            not_full_.notify_one();
        }
        return delivered;
    }

    void push_buffered(T value) {
        buffer_[tail_].emplace(std::move(value));
        tail_ = (tail_ + 1) % capacity_;
        ++size_;
        if (waiting_receivers_ > 0) {
            not_empty_.notify_one();
        }
    }

    std::optional<T> pop_locked() {
        if (capacity_ == 0) {
            if (!rv_item_.has_value()) {
                return std::nullopt;
            }
            T out = std::move(*rv_item_);
            rv_item_.reset();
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

    bool rv_busy_{false};
    std::optional<T> rv_item_;
};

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
        workers_.emplace_back([this, fn = std::move(fn)]() mutable {
            try {
                fn(stop_source_.get_token());
            } catch (const std::exception& exc) {
                record_error(std::current_exception(), exc.what());
            } catch (...) {
                record_error(std::current_exception(), "unknown child error");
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
    // Объявляем последним, чтобы при выходе из области сначала дождаться потоков.
    std::vector<std::jthread> workers_;
};

struct ChannelCheck {
    std::uint64_t sent{0};
    std::uint64_t received{0};
    std::uint64_t sum{0};
    std::uint64_t expected_sum{0};
    std::uint64_t xor_value{0};
    std::uint64_t expected_xor{0};
    std::size_t send_blocks{0};
    bool send_after_close_refused{false};
    bool receive_after_close_drains{false};
};

struct PipelineResult {
    std::uint64_t items{0};
    std::size_t stages{0};
    std::uint64_t checksum{0};
    std::uint64_t expected{0};
    std::uint64_t received{0};
};

struct CancelResult {
    double elapsed_ms{0.0};
    std::uint64_t processed{0};
    std::size_t spawned{0};
    std::size_t completed{0};
    bool all_joined{false};
};

struct ScopeCheck {
    std::size_t spawned{0};
    std::size_t completed{0};
    bool error_propagated{false};
    std::string message;
};

struct BenchResult {
    std::uint64_t items{0};
    double seconds{0.0};
    double items_per_sec{0.0};
    bool correct{false};
};

std::uint64_t stage_transform(std::uint64_t value, std::size_t stage);
std::uint64_t expected_pipeline_checksum(std::uint64_t items, std::size_t stages);

ChannelCheck check_channel(std::size_t cap, std::uint64_t items,
                           std::size_t senders, std::size_t receivers);
PipelineResult run_pipeline(std::uint64_t items, std::size_t stages, std::size_t cap);
CancelResult run_cancel(std::size_t stages, std::size_t hold_ms);
ScopeCheck check_scope(std::size_t children, bool fail);
BenchResult bench_pipeline(std::uint64_t items, std::size_t stages, std::size_t cap);

}  // namespace pp
