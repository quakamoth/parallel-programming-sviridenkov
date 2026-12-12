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

template <typename T>
class SharedFuture;

namespace detail {

template <typename T>
using ValueStorage = std::conditional_t<std::is_void_v<T>, std::monostate, T>;

template <typename T>
struct SharedState {
    struct AwaiterEntry {
        CoroutineExecutor* executor{nullptr};
        std::coroutine_handle<> handle;
    };

    std::mutex mutex;
    std::condition_variable cv;
    bool ready{false};
    std::size_t waiting_threads{0};
    std::optional<ValueStorage<T>> value;
    std::exception_ptr error;
    std::vector<AwaiterEntry> awaiters;
};

}  // namespace detail

// Асинхронный пул потоков, возобновляющий дескрипторы корутин.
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
        void await_suspend(std::coroutine_handle<> handle) const {
            executor->schedule(handle);
        }
        void await_resume() const noexcept {}
    };

    ScheduleAwaiter schedule() noexcept { return ScheduleAwaiter{this}; }

private:
    void worker_loop();

    std::mutex mutex_;
    std::condition_variable cv_;
    std::condition_variable ready_cv_;
    std::deque<std::coroutine_handle<>> queue_;
    std::size_t started_workers_{0};
    std::size_t idle_workers_{0};
    bool stopping_{false};
    std::vector<std::thread> workers_;
};

namespace detail {

template <typename T>
void notify_awaiters(std::vector<typename SharedState<T>::AwaiterEntry>& awaiters) {
    for (const auto& entry : awaiters) {
        if (entry.executor != nullptr) {
            entry.executor->schedule(entry.handle);
        } else if (entry.handle) {
            entry.handle.resume();
        }
    }
}

}  // namespace detail

// Читающая сторона пары promise/future. Может ожидаться многократно из разных потоков и корутин.
template <typename T>
class SharedFuture {
public:
    explicit SharedFuture(std::shared_ptr<detail::SharedState<T>> state)
        : state_(std::move(state)) {}

    bool is_ready() const {
        if (!state_) {
            return false;
        }
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->ready;
    }

    T get() const {
        if (!state_) {
            throw BrokenPromiseError("пустое состояние future");
        }
        std::unique_lock<std::mutex> lock(state_->mutex);
        if (!state_->ready) {
            ++state_->waiting_threads;
            state_->cv.wait(lock, [this]() { return state_->ready; });
            --state_->waiting_threads;
        }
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
            std::lock_guard<std::mutex> lock(state->mutex);
            return state->ready;
        }

        bool await_suspend(std::coroutine_handle<> handle) const {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (state->ready) {
                return false;
            }
            state->awaiters.push_back({executor, handle});
            return true;
        }

        T await_resume() const {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (state->error) {
                std::rethrow_exception(state->error);
            }
            if constexpr (!std::is_void_v<T>) {
                return *state->value;
            }
        }
    };

    CoAwaiter operator co_await() const {
        return CoAwaiter{state_, nullptr};
    }

    CoAwaiter resume_on(CoroutineExecutor& executor) const {
        return CoAwaiter{state_, &executor};
    }

private:
    std::shared_ptr<detail::SharedState<T>> state_;
};

// Пишущая сторона пары promise/future. Выполняется ровно один раз и будит всех ожидающих.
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
            abandon_if_needed();
            state_ = std::move(other.state_);
            satisfied_ = std::exchange(other.satisfied_, true);
        }
        return *this;
    }

    ~Promise() {
        abandon_if_needed();
    }

    SharedFuture<T> get_future() const { return SharedFuture<T>(state_); }

    template <typename U = T>
        requires (!std::is_void_v<U>)
    bool try_set_value(U value) {
        if (!state_) {
            return false;
        }
        std::vector<typename detail::SharedState<T>::AwaiterEntry> awaiters;
        bool has_waiters = false;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            if (state_->ready) {
                satisfied_ = true;
                return false;
            }
            state_->value.emplace(std::move(value));
            state_->ready = true;
            satisfied_ = true;
            has_waiters = state_->waiting_threads > 0;
            awaiters.swap(state_->awaiters);
        }
        if (has_waiters) {
            state_->cv.notify_all();
        }
        detail::notify_awaiters<T>(awaiters);
        return true;
    }

    template <typename U = T>
        requires (std::is_void_v<U>)
    bool try_set_value() {
        if (!state_) {
            return false;
        }
        std::vector<typename detail::SharedState<T>::AwaiterEntry> awaiters;
        bool has_waiters = false;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            if (state_->ready) {
                satisfied_ = true;
                return false;
            }
            state_->value.emplace(std::monostate{});
            state_->ready = true;
            satisfied_ = true;
            has_waiters = state_->waiting_threads > 0;
            awaiters.swap(state_->awaiters);
        }
        if (has_waiters) {
            state_->cv.notify_all();
        }
        detail::notify_awaiters<T>(awaiters);
        return true;
    }

    template <typename U = T>
        requires (!std::is_void_v<U>)
    void set_value(U value) {
        if (!try_set_value(std::move(value))) {
            throw PromiseAlreadySatisfiedError("повторная установка значения в promise");
        }
    }

    template <typename U = T>
        requires (std::is_void_v<U>)
    void set_value() {
        if (!try_set_value()) {
            throw PromiseAlreadySatisfiedError("повторная установка значения в promise");
        }
    }

    bool try_set_exception(std::exception_ptr error) {
        if (!state_) {
            return false;
        }
        std::vector<typename detail::SharedState<T>::AwaiterEntry> awaiters;
        bool has_waiters = false;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            if (state_->ready) {
                satisfied_ = true;
                return false;
            }
            state_->error = std::move(error);
            state_->ready = true;
            satisfied_ = true;
            has_waiters = state_->waiting_threads > 0;
            awaiters.swap(state_->awaiters);
        }
        if (has_waiters) {
            state_->cv.notify_all();
        }
        detail::notify_awaiters<T>(awaiters);
        return true;
    }

    void set_exception(std::exception_ptr error) {
        if (!try_set_exception(std::move(error))) {
            throw PromiseAlreadySatisfiedError("повторная установка ошибки в promise");
        }
    }

private:
    void abandon_if_needed() noexcept {
        if (state_ && !satisfied_) {
            try {
                try_set_exception(
                    std::make_exception_ptr(BrokenPromiseError("обещание уничтожено без результата")));
            } catch (...) {
            }
        }
    }

    std::shared_ptr<detail::SharedState<T>> state_;
    bool satisfied_{false};
};

// Ленивая корутина с симметричной передачей управления (без роста стека на цепочках).
template <typename T = void>
class Task {
public:
    struct promise_type;
    using handle_type = std::coroutine_handle<promise_type>;

    struct FinalAwaiter {
        bool await_ready() const noexcept { return false; }

        std::coroutine_handle<> await_suspend(handle_type handle) const noexcept {
            auto continuation = handle.promise().continuation;
            return continuation ? continuation : std::noop_coroutine();
        }

        void await_resume() const noexcept {}
    };

    struct promise_type {
        std::coroutine_handle<> continuation{nullptr};
        std::variant<std::monostate, T, std::exception_ptr> outcome;

        Task get_return_object() noexcept {
            return Task{handle_type::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        FinalAwaiter final_suspend() noexcept { return {}; }

        void return_value(T value) noexcept(std::is_nothrow_move_constructible_v<T>) {
            outcome.template emplace<1>(std::move(value));
        }
        void unhandled_exception() noexcept {
            outcome.template emplace<2>(std::current_exception());
        }
    };

    Task() noexcept = default;
    explicit Task(handle_type handle) noexcept : handle_(handle) {}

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

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    ~Task() {
        if (handle_) {
            handle_.destroy();
        }
    }

    struct Awaiter {
        handle_type handle;

        bool await_ready() const noexcept {
            return !handle || handle.done();
        }

        std::coroutine_handle<> await_suspend(std::coroutine_handle<> awaiting) const noexcept {
            handle.promise().continuation = awaiting;
            return handle;
        }

        T await_resume() {
            auto& outcome = handle.promise().outcome;
            if (outcome.index() == 2) {
                std::rethrow_exception(std::get<2>(outcome));
            }
            return std::move(std::get<1>(outcome));
        }
    };

    Awaiter operator co_await() && noexcept {
        return Awaiter{handle_};
    }

    Awaiter operator co_await() & noexcept {
        return Awaiter{handle_};
    }

    T sync_wait() {
        if (!handle_) {
            throw std::logic_error("попытка ожидания пустой задачи");
        }
        if (!handle_.done()) {
            handle_.resume();
        }
        auto& outcome = handle_.promise().outcome;
        if (outcome.index() == 2) {
            std::rethrow_exception(std::get<2>(outcome));
        }
        return std::move(std::get<1>(outcome));
    }

    handle_type handle() const noexcept { return handle_; }

private:
    handle_type handle_{nullptr};
};

template <>
class Task<void> {
public:
    struct promise_type;
    using handle_type = std::coroutine_handle<promise_type>;

    struct FinalAwaiter {
        bool await_ready() const noexcept { return false; }

        std::coroutine_handle<> await_suspend(handle_type handle) const noexcept {
            auto continuation = handle.promise().continuation;
            return continuation ? continuation : std::noop_coroutine();
        }

        void await_resume() const noexcept {}
    };

    struct promise_type {
        std::coroutine_handle<> continuation{nullptr};
        std::exception_ptr error;

        Task get_return_object() noexcept {
            return Task{handle_type::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        FinalAwaiter final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { error = std::current_exception(); }
    };

    Task() noexcept = default;
    explicit Task(handle_type handle) noexcept : handle_(handle) {}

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

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    ~Task() {
        if (handle_) {
            handle_.destroy();
        }
    }

    struct Awaiter {
        handle_type handle;

        bool await_ready() const noexcept {
            return !handle || handle.done();
        }

        std::coroutine_handle<> await_suspend(std::coroutine_handle<> awaiting) const noexcept {
            handle.promise().continuation = awaiting;
            return handle;
        }

        void await_resume() {
            if (handle.promise().error) {
                std::rethrow_exception(handle.promise().error);
            }
        }
    };

    Awaiter operator co_await() && noexcept {
        return Awaiter{handle_};
    }

    Awaiter operator co_await() & noexcept {
        return Awaiter{handle_};
    }

    void sync_wait() {
        if (!handle_) {
            throw std::logic_error("попытка ожидания пустой задачи");
        }
        if (!handle_.done()) {
            handle_.resume();
        }
        if (handle_.promise().error) {
            std::rethrow_exception(handle_.promise().error);
        }
    }

private:
    handle_type handle_{nullptr};
};

namespace detail {

struct DetachedJob {
    struct promise_type {
        DetachedJob get_return_object() noexcept {
            return DetachedJob{std::coroutine_handle<promise_type>::from_promise(*this)};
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
            T result = co_await std::move(task);
            promise.try_set_value(std::move(result));
        }
    } catch (...) {
        promise.try_set_exception(std::current_exception());
    }
}

}  // namespace detail

// Передаёт ленивую корутину в очередь исполнителя без блокировки вызывающего потока.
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
        auto job = detail::make_spawned_job(std::move(task), std::move(promise));
        handles.push_back(job.handle);
    }
    executor.schedule_batch(handles);
    return futures;
}

std::uint64_t splitmix64_task(std::uint64_t index);
std::uint64_t expected_parallel_sum(std::uint64_t tasks);
Task<std::uint64_t> build_chain(std::size_t depth);
Task<std::uint64_t> build_error_chain(std::size_t depth, std::string message);

struct FutureReport {
    std::size_t waiters{0};
    std::size_t expected_waiters{0};
    bool all_got_value{false};
    bool second_set_refused{false};
    bool error_propagated{false};
    std::string json() const;
};

struct ChainReport {
    std::uint64_t result{0};
    std::uint64_t expected{0};
    std::size_t depth{0};
    double seconds{0.0};
    std::string json() const;
};

struct ParallelReport {
    std::uint64_t sum{0};
    std::uint64_t expected{0};
    std::uint64_t tasks{0};
    std::size_t peak_concurrency{0};
    std::size_t threads{0};
    double seconds{0.0};
    std::string json() const;
};

struct ErrorReport {
    bool propagated{false};
    std::size_t depth{0};
    std::string message;
    std::string json() const;
};

struct BenchReport {
    std::uint64_t tasks{0};
    double seconds{0.0};
    double tasks_per_sec{0.0};
    bool correct{false};
    std::string json() const;
};

FutureReport run_future_scenario(std::size_t waiters);
ChainReport run_chain_scenario(std::size_t depth);
ParallelReport run_parallel_scenario(std::uint64_t tasks, std::size_t threads);
ErrorReport run_error_scenario(std::size_t depth);
BenchReport run_bench_scenario(std::uint64_t tasks, std::size_t threads);

}  // namespace pp
