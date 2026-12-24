#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace pp::lab04 {

class FutureStateBase;

namespace detail {

class FutureRegistry {
public:
    void add(const std::shared_ptr<FutureStateBase>& state);
    void remove(const FutureStateBase* state);
    std::vector<std::shared_ptr<FutureStateBase>> drain();

private:
    std::mutex mutex_;
    std::unordered_map<const FutureStateBase*, std::weak_ptr<FutureStateBase>> states_;
};

}

class FutureStateBase {
public:
    virtual ~FutureStateBase();

    virtual void abandon() = 0;
    virtual bool ready() = 0;

private:
    friend class detail::FutureRegistry;
    friend class ThreadPool;
    std::weak_ptr<detail::FutureRegistry> registry_;
};

template <typename T>
class Future {
public:
    struct State : FutureStateBase {
        void set(T value) {
            {
                std::lock_guard<std::mutex> guard(mutex);
                value_.emplace(std::move(value));
                done_ = true;
            }
            cv.notify_all();
        }

        void fail(std::exception_ptr error) {
            {
                std::lock_guard<std::mutex> guard(mutex);
                error_ = std::move(error);
                done_ = true;
            }
            cv.notify_all();
        }

        void abandon() override {
            bool notify = false;
            {
                std::lock_guard<std::mutex> guard(mutex);
                if (!done_) {
                    done_ = true;
                    abandoned_ = true;
                    notify = true;
                }
            }
            if (notify) {
                cv.notify_all();
            }
        }

        bool ready() override {
            std::lock_guard<std::mutex> guard(mutex);
            return done_;
        }

        bool abandoned() {
            std::lock_guard<std::mutex> guard(mutex);
            return abandoned_;
        }

        std::mutex mutex;
        std::condition_variable cv;
        std::optional<T> value_;
        std::exception_ptr error_;
        bool done_{false};
        bool abandoned_{false};
    };

    explicit Future(std::shared_ptr<State> state) : state_(std::move(state)) {}

    std::optional<T> get() {
        std::unique_lock<std::mutex> lock(state_->mutex);
        state_->cv.wait(lock, [this]() { return state_->done_; });
        if (state_->abandoned_) {
            return std::nullopt;
        }
        if (state_->error_) {
            std::rethrow_exception(state_->error_);
        }
        return std::move(state_->value_);
    }

    bool abandoned() { return state_->abandoned(); }
    bool ready() { return state_->ready(); }

private:
    std::shared_ptr<State> state_;
};

class ThreadPool {
public:
    using Task = std::function<void(std::stop_token)>;

    explicit ThreadPool(std::size_t workers);
    ~ThreadPool();

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    bool submit(Task task);

    template <typename F>
    Future<std::invoke_result_t<F&, std::stop_token>> submit_value(F function) {
        using Result = std::invoke_result_t<F&, std::stop_token>;
        auto state = std::make_shared<typename Future<Result>::State>();
        Future<Result> future(state);
        register_state(state);

        struct AbandonOnDrop {
            explicit AbandonOnDrop(std::shared_ptr<typename Future<Result>::State> s)
                : state(std::move(s)) {}
            AbandonOnDrop(const AbandonOnDrop&) = delete;
            AbandonOnDrop& operator=(const AbandonOnDrop&) = delete;
            ~AbandonOnDrop() {
                if (state) {
                    state->abandon();
                }
            }
            std::shared_ptr<typename Future<Result>::State> state;
        };
        auto on_drop = std::make_shared<AbandonOnDrop>(state);

        Task wrapper = [function = std::move(function), state,
                        on_drop = std::move(on_drop)](std::stop_token token) mutable {
            try {
                state->set(function(token));
            } catch (...) {
                state->fail(std::current_exception());
            }
            on_drop->state.reset();
        };

        if (!submit(std::move(wrapper))) {
            state->abandon();
            unregister_state(state);
        }
        return future;
    }

    void shutdown(bool wait_for_tasks = true);

    bool stopped() const;
    std::size_t workers() const { return worker_count_; }
    uint64_t rejected() const { return rejected_.load(std::memory_order_relaxed); }

private:
    void worker_loop();
    void register_state(std::shared_ptr<FutureStateBase> state);
    void unregister_state(const std::shared_ptr<FutureStateBase>& state);
    void abandon_pending();

    const std::size_t worker_count_;
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<Task> queue_;
    bool accepting_{true};
    bool stopping_{false};
    bool joined_{false};
    std::size_t waiting_workers_{0};
    std::vector<std::jthread> threads_;
    std::atomic<uint64_t> rejected_{0};
    std::stop_source cancel_;
    std::once_flag shutdown_once_;
    std::shared_ptr<detail::FutureRegistry> futures_registry_;
};

struct SumResult {
    uint64_t completed{0};
    uint64_t total{0};
    uint64_t expected{0};
    uint64_t rejected{0};
};

struct FuturesResult {
    int64_t sum{0};
    int64_t expected{0};
    uint64_t abandoned{0};
};

struct ShutdownResult {
    uint64_t submitted{0};
    uint64_t completed{0};
    double elapsed_ms{0.0};
};

struct RejectResult {
    uint64_t accepted_before{0};
    uint64_t accepted_after{0};
    bool rejected{false};
};

struct NestedResult {
    uint64_t completed{0};
    uint64_t expected{0};
};

inline constexpr uint32_t max_nested_depth = 20;

SumResult run_sum(uint32_t workers, uint64_t tasks);
FuturesResult run_futures(uint32_t workers, uint64_t tasks);
ShutdownResult run_shutdown(uint32_t workers, uint64_t tasks, uint32_t task_ms, bool wait_for_tasks);
RejectResult run_reject(uint32_t workers);
NestedResult run_nested(uint32_t workers, uint64_t depth);

}
