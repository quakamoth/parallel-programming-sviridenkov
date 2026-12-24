#include "pp/lab04.hpp"

#include <iostream>

namespace pp::lab04 {

namespace detail {

void FutureRegistry::add(const std::shared_ptr<FutureStateBase>& state) {
    std::lock_guard<std::mutex> guard(mutex_);
    states_.emplace(state.get(), state);
}

void FutureRegistry::remove(const FutureStateBase* state) {
    std::lock_guard<std::mutex> guard(mutex_);
    states_.erase(state);
}

std::vector<std::shared_ptr<FutureStateBase>> FutureRegistry::drain() {
    std::vector<std::shared_ptr<FutureStateBase>> pending;
    std::lock_guard<std::mutex> guard(mutex_);
    pending.reserve(states_.size());
    for (const auto& entry : states_) {
        if (auto state = entry.second.lock()) {
            pending.push_back(std::move(state));
        }
    }
    states_.clear();
    return pending;
}

}

FutureStateBase::~FutureStateBase() {
    if (auto registry = registry_.lock()) {
        registry->remove(this);
    }
}

ThreadPool::ThreadPool(std::size_t workers)
    : worker_count_(workers == 0 ? 1 : workers),
      futures_registry_(std::make_shared<detail::FutureRegistry>()) {
    threads_.reserve(worker_count_);
    for (std::size_t i = 0; i < worker_count_; ++i) {
        threads_.emplace_back([this]() { worker_loop(); });
    }
}

ThreadPool::~ThreadPool() {
    shutdown(true);
}

bool ThreadPool::submit(Task task) {
    bool woke_worker = false;
    {
        std::lock_guard<std::mutex> guard(mutex_);
        if (!accepting_) {
            rejected_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        woke_worker = waiting_workers_ > 0;
        queue_.push_back(std::move(task));
    }
    if (woke_worker) {
        cv_.notify_one();
    }
    return true;
}

void ThreadPool::worker_loop() {
    const std::stop_token token = cancel_.get_token();

    for (;;) {
        Task task;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            while (!stopping_ && queue_.empty()) {
                ++waiting_workers_;
                cv_.wait(lock);
                --waiting_workers_;
            }

            if (queue_.empty()) {
                if (stopping_) {
                    return;
                }
                continue;
            }

            task = std::move(queue_.front());
            queue_.pop_front();
        }

        try {
            task(token);
        } catch (...) {
            std::cerr << "lab4: исключение в задаче; рабочий поток продолжает работу\n";
        }
    }
}

void ThreadPool::shutdown(bool wait_for_tasks) {
    std::call_once(shutdown_once_, [this, wait_for_tasks]() {
        std::deque<Task> dropped;
        {
            std::lock_guard<std::mutex> guard(mutex_);
            accepting_ = false;
            stopping_ = true;
            if (!wait_for_tasks) {
                dropped.swap(queue_);
                cancel_.request_stop();
            }
        }
        dropped.clear();
        cv_.notify_all();

        {
            std::vector<std::jthread> workers;
            {
                std::lock_guard<std::mutex> guard(mutex_);
                workers.swap(threads_);
            }
            // Уничтожение jthread вне lock автоматически вызывает join().
        }

        abandon_pending();

        {
            std::lock_guard<std::mutex> guard(mutex_);
            joined_ = true;
        }
    });
}

bool ThreadPool::stopped() const {
    std::lock_guard<std::mutex> guard(mutex_);
    return joined_;
}

void ThreadPool::register_state(std::shared_ptr<FutureStateBase> state) {
    state->registry_ = futures_registry_;
    futures_registry_->add(state);
}

void ThreadPool::unregister_state(const std::shared_ptr<FutureStateBase>& state) {
    if (auto registry = state->registry_.lock()) {
        registry->remove(state.get());
    }
    state->registry_.reset();
}

void ThreadPool::abandon_pending() {
    auto states = futures_registry_->drain();
    for (auto& state : states) {
        state->abandon();
    }
}

}
