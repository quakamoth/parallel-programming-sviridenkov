#pragma once

#include <atomic>
#include <condition_variable>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace pp {

inline constexpr std::size_t kMaxThreads = 256;

class BrokenPromiseError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

class PromiseAlreadySatisfiedError : public std::logic_error {
public:
    using std::logic_error::logic_error;
};

class CoroutineExecutor;

namespace detail {

template <typename T>
using ValueSlot = std::conditional_t<std::is_void_v<T>, std::monostate, T>;

struct AwaiterEntry {
    CoroutineExecutor* executor{nullptr};
    std::coroutine_handle<> handle;
};

template <typename T>
struct SharedState {
    std::mutex mutex;
    std::condition_variable cv;
    bool ready{false};
    std::optional<ValueSlot<T>> value;
    std::exception_ptr error;
    std::vector<AwaiterEntry> awaiters;
};

}  // namespace detail

class CoroutineExecutor {
public:
    explicit CoroutineExecutor(std::size_t threads);
    ~CoroutineExecutor();

    CoroutineExecutor(const CoroutineExecutor&) = delete;
    CoroutineExecutor& operator=(const CoroutineExecutor&) = delete;

    void schedule(std::coroutine_handle<> handle);
    void schedule_batch(std::span<const std::coroutine_handle<>> handles);
    std::size_t worker_count() const noexcept { return workers_.size(); }

    struct ScheduleAwaiter {
        CoroutineExecutor* executor;
        bool await_ready() const noexcept { return false; }
        void await_suspend(std::coroutine_handle<> handle) const { executor->schedule(handle); }
        void await_resume() const noexcept {}
    };

    ScheduleAwaiter schedule() noexcept { return {this}; }

private:
    void worker_loop();

    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<std::coroutine_handle<>> queue_;
    std::size_t idle_workers_{0};
    bool stopping_{false};
    std::vector<std::jthread> workers_;
};

template <typename T>
class SharedFuture {
public:
    SharedFuture() = default;
    explicit SharedFuture(std::shared_ptr<detail::SharedState<T>> state)
        : state_(std::move(state)) {}

    bool is_ready() const {
        if (!state_) {
            return false;
        }
        std::lock_guard lock(state_->mutex);
        return state_->ready;
    }

    T get() const {
        if (!state_) {
            throw BrokenPromiseError("empty future");
        }
        std::unique_lock lock(state_->mutex);
        state_->cv.wait(lock, [this] { return state_->ready; });
        if (state_->error) {
            std::rethrow_exception(state_->error);
        }
        if constexpr (!std::is_void_v<T>) {
            return *state_->value;
        }
    }

    struct CoAwaiter {
        std::shared_ptr<detail::SharedState<T>> state;
        CoroutineExecutor* executor{nullptr};

        bool await_ready() const {
            if (!state) {
                throw BrokenPromiseError("empty future");
            }
            std::lock_guard lock(state->mutex);
            return state->ready;
        }

        bool await_suspend(std::coroutine_handle<> handle) const {
            if (!state) {
                throw BrokenPromiseError("empty future");
            }
            std::lock_guard lock(state->mutex);
            if (state->ready) {
                return false;
            }
            state->awaiters.push_back({executor, handle});
            return true;
        }

        T await_resume() const {
            if (!state) {
                throw BrokenPromiseError("empty future");
            }
            std::lock_guard lock(state->mutex);
            if (state->error) {
                std::rethrow_exception(state->error);
            }
            if constexpr (!std::is_void_v<T>) {
                return *state->value;
            }
        }
    };

    CoAwaiter operator co_await() const { return {state_, nullptr}; }
    CoAwaiter resume_on(CoroutineExecutor& executor) const { return {state_, &executor}; }

private:
    std::shared_ptr<detail::SharedState<T>> state_;
};

template <typename T>
class Promise {
public:
    Promise() : state_(std::make_shared<detail::SharedState<T>>()) {}
    Promise(const Promise&) = delete;
    Promise& operator=(const Promise&) = delete;

    Promise(Promise&& other) noexcept
        : state_(std::move(other.state_)),
          satisfied_(std::exchange(other.satisfied_, true)) {}

    Promise& operator=(Promise&& other) noexcept {
        if (this != &other) {
            abandon();
            state_ = std::move(other.state_);
            satisfied_ = std::exchange(other.satisfied_, true);
        }
        return *this;
    }

    ~Promise() { abandon(); }

    SharedFuture<T> get_future() const { return SharedFuture<T>(state_); }

    template <typename U = T>
        requires (!std::is_void_v<U>)
    bool try_set_value(U value) {
        return finish_with([&](detail::SharedState<T>& st) {
            st.value.emplace(std::move(value));
        });
    }

    template <typename U = T>
        requires (std::is_void_v<U>)
    bool try_set_value() {
        return finish_with([](detail::SharedState<T>& st) {
            st.value.emplace(std::monostate{});
        });
    }

    template <typename U = T>
        requires (!std::is_void_v<U>)
    void set_value(U value) {
        if (!try_set_value(std::move(value))) {
            throw PromiseAlreadySatisfiedError("promise уже завершён");
        }
    }

    template <typename U = T>
        requires (std::is_void_v<U>)
    void set_value() {
        if (!try_set_value()) {
            throw PromiseAlreadySatisfiedError("promise уже завершён");
        }
    }

    bool try_set_exception(std::exception_ptr error) {
        return finish_with([&](detail::SharedState<T>& st) {
            st.error = std::move(error);
        });
    }

    void set_exception(std::exception_ptr error) {
        if (!try_set_exception(std::move(error))) {
            throw PromiseAlreadySatisfiedError("promise уже завершён");
        }
    }

private:
    template <typename Fn>
    bool finish_with(Fn&& fill) {
        if (!state_) {
            return false;
        }
        std::vector<detail::AwaiterEntry> awaiters;
        {
            std::lock_guard lock(state_->mutex);
            if (state_->ready) {
                satisfied_ = true;
                return false;
            }
            fill(*state_);
            state_->ready = true;
            satisfied_ = true;
            awaiters.swap(state_->awaiters);
        }
        state_->cv.notify_all();
        for (const auto& entry : awaiters) {
            if (entry.executor) {
                entry.executor->schedule(entry.handle);
            } else if (entry.handle) {
                entry.handle.resume();
            }
        }
        return true;
    }

    void abandon() noexcept {
        if (!satisfied_ && state_) {
            try {
                try_set_exception(std::make_exception_ptr(BrokenPromiseError("promise уничтожен без значения")));
            } catch (...) {
            }
        }
    }

    std::shared_ptr<detail::SharedState<T>> state_;
    bool satisfied_{false};
};

namespace detail {

struct TaskPromiseBase {
    struct FinalAwaiter {
        bool await_ready() const noexcept { return false; }

        template <typename P>
        std::coroutine_handle<> await_suspend(std::coroutine_handle<P> h) const noexcept {
            // Симметричная передача управления не даёт кадрам стека копиться на длинных цепочках.
            auto cont = h.promise().continuation;
            return cont ? cont : std::noop_coroutine();
        }

        void await_resume() const noexcept {}
    };

    std::suspend_always initial_suspend() noexcept { return {}; }
    FinalAwaiter final_suspend() noexcept { return {}; }
    void unhandled_exception() noexcept { error = std::current_exception(); }

    std::exception_ptr error;
    std::coroutine_handle<> continuation{nullptr};
};

template <typename T>
struct TaskPromise : TaskPromiseBase {
    auto get_return_object() noexcept;
    void return_value(T v) noexcept(std::is_nothrow_move_constructible_v<T>) {
        value.emplace(std::move(v));
    }
    std::optional<T> value;
};

template <>
struct TaskPromise<void> : TaskPromiseBase {
    auto get_return_object() noexcept;
    void return_void() noexcept {}
};

}  // namespace detail

template <typename T = void>
class Task {
public:
    using promise_type = detail::TaskPromise<T>;
    using handle_type = std::coroutine_handle<promise_type>;

    Task() noexcept = default;
    explicit Task(handle_type handle) noexcept : handle_(handle) {}
    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    Task(Task&& other) noexcept : handle_(std::exchange(other.handle_, nullptr)) {}
    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            if (handle_) {
                handle_.destroy();
            }
            handle_ = std::exchange(other.handle_, nullptr);
        }
        return *this;
    }

    ~Task() {
        if (handle_) {
            handle_.destroy();
        }
    }

    struct Awaiter {
        handle_type handle;
        bool await_ready() const noexcept { return !handle || handle.done(); }

        std::coroutine_handle<> await_suspend(std::coroutine_handle<> awaiting) const noexcept {
            handle.promise().continuation = awaiting;
            return handle;
        }

        T await_resume() {
            if (!handle) {
                throw std::logic_error("пустая задача");
            }
            if (handle.promise().error) {
                std::rethrow_exception(handle.promise().error);
            }
            if constexpr (!std::is_void_v<T>) {
                return std::move(*handle.promise().value);
            }
        }
    };

    Awaiter operator co_await() && noexcept { return {handle_}; }
    Awaiter operator co_await() & noexcept { return {handle_}; }

    T sync_wait() {
        if (!handle_) {
            throw std::logic_error("пустая задача");
        }
        if (!handle_.done()) {
            handle_.resume();
        }
        if (handle_.promise().error) {
            std::rethrow_exception(handle_.promise().error);
        }
        if constexpr (!std::is_void_v<T>) {
            return std::move(*handle_.promise().value);
        }
    }

private:
    handle_type handle_{nullptr};
};

namespace detail {

template <typename T>
auto TaskPromise<T>::get_return_object() noexcept {
    return Task<T>{std::coroutine_handle<TaskPromise<T>>::from_promise(*this)};
}

inline auto TaskPromise<void>::get_return_object() noexcept {
    return Task<void>{std::coroutine_handle<TaskPromise<void>>::from_promise(*this)};
}

struct DetachedJob {
    struct promise_type {
        DetachedJob get_return_object() noexcept {
            return {std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_never final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::terminate(); }
    };
    std::coroutine_handle<promise_type> handle;
};

template <typename T>
DetachedJob make_spawned_job(Task<T> task, Promise<T> promise) {
    try {
        if constexpr (std::is_void_v<T>) {
            co_await std::move(task);
            promise.try_set_value();
        } else {
            promise.try_set_value(co_await std::move(task));
        }
    } catch (...) {
        promise.try_set_exception(std::current_exception());
    }
}

}  // namespace detail

template <typename T>
SharedFuture<T> spawn(CoroutineExecutor& executor, Task<T> task) {
    Promise<T> promise;
    auto future = promise.get_future();
    auto job = detail::make_spawned_job(std::move(task), std::move(promise));
    executor.schedule(job.handle);
    return future;
}

template <typename T>
std::vector<SharedFuture<T>> spawn_batch(CoroutineExecutor& executor,
                                         std::vector<Task<T>>& tasks) {
    std::vector<SharedFuture<T>> futures;
    std::vector<std::coroutine_handle<>> handles;
    futures.reserve(tasks.size());
    handles.reserve(tasks.size());
    for (auto& task : tasks) {
        Promise<T> promise;
        futures.push_back(promise.get_future());
        handles.push_back(detail::make_spawned_job(std::move(task), std::move(promise)).handle);
    }
    executor.schedule_batch(handles);
    return futures;
}

struct FutureCheck {
    std::size_t waiters{0};
    std::size_t expected_waiters{0};
    bool all_got_value{false};
    bool second_set_refused{false};
    bool error_propagated{false};
};

struct ChainResult {
    std::uint64_t result{0};
    std::uint64_t expected{0};
    std::size_t depth{0};
    double seconds{0.0};
};

struct ParallelResult {
    std::uint64_t sum{0};
    std::uint64_t expected{0};
    std::uint64_t tasks{0};
    std::size_t peak_concurrency{0};
    std::size_t threads{0};
    double seconds{0.0};
};

struct ErrorCheck {
    bool propagated{false};
    std::size_t depth{0};
    std::string message;
};

struct BenchResult {
    std::uint64_t tasks{0};
    double seconds{0.0};
    double tasks_per_sec{0.0};
    bool correct{false};
};

std::uint64_t mix64_task(std::uint64_t index);
std::uint64_t expected_parallel_sum(std::uint64_t tasks);
Task<std::uint64_t> build_chain(std::size_t depth);
Task<std::uint64_t> build_error_chain(std::size_t depth, std::string message);

FutureCheck check_future_promise(std::size_t waiters);
ChainResult measure_chain(std::size_t depth);
ParallelResult run_parallel_tasks(std::uint64_t tasks, std::size_t threads);
ErrorCheck check_error_chain(std::size_t depth);
BenchResult bench_executor(std::uint64_t tasks, std::size_t threads);

}  // namespace pp
