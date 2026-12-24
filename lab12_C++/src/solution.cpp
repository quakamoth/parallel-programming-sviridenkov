#include "pp/solution.hpp"

#include <algorithm>
#include <chrono>
#include <memory>
#include <stdexcept>

namespace pp {
namespace {

using ChannelVec = std::vector<std::shared_ptr<BoundedChannel<std::uint64_t>>>;

ChannelVec make_stage_channels(std::size_t stages, std::size_t cap, TaskScope& scope) {
    if (stages > kMaxStages) {
        throw std::invalid_argument("число стадий должно быть в [0, 128]");
    }
    ChannelVec channels;
    channels.reserve(stages + 1);
    for (std::size_t i = 0; i <= stages; ++i) {
        auto ch = std::make_shared<BoundedChannel<std::uint64_t>>(cap);
        scope.on_cancel([ch] { ch->close(); });
        channels.push_back(std::move(ch));
    }
    return channels;
}

std::pair<std::uint64_t, std::uint64_t> run_pipeline_raw(std::uint64_t items,
                                                         std::size_t stages,
                                                         std::size_t cap) {
    TaskScope scope;
    auto channels = make_stage_channels(stages, cap, scope);

    scope.spawn([items, in = channels[0]](std::stop_token tok) {
        for (std::uint64_t v = 1; v <= items; ++v) {
            if (tok.stop_requested() || !in->send(v)) {
                break;
            }
        }
        in->close();
    });

    for (std::size_t s = 0; s < stages; ++s) {
        scope.spawn([s, in = channels[s], out = channels[s + 1]](std::stop_token tok) {
            while (!tok.stop_requested()) {
                auto val = in->receive();
                if (!val) {
                    break;
                }
                if (!out->send(stage_transform(*val, s))) {
                    break;
                }
            }
            out->close();
        });
    }

    std::uint64_t checksum = 0;
    std::uint64_t received = 0;
    while (auto val = channels[stages]->receive()) {
        checksum += *val;
        ++received;
    }

    scope.join();
    return {checksum, received};
}

}  // namespace

TaskScope::~TaskScope() {
    if (std::uncaught_exceptions() > 0) {
        cancel();
    }
    for (auto& w : workers_) {
        if (w.joinable()) {
            w.join();
        }
    }
}

void TaskScope::on_cancel(std::function<void()> hook) {
    {
        std::lock_guard lock(mutex_);
        if (!stop_source_.stop_requested()) {
            cancel_hooks_.push_back(std::move(hook));
            return;
        }
    }
    if (hook) {
        hook();
    }
}

void TaskScope::cancel() {
    stop_source_.request_stop();
    std::vector<std::function<void()>> hooks;
    {
        std::lock_guard lock(mutex_);
        hooks = cancel_hooks_;
    }
    for (const auto& hook : hooks) {
        if (hook) {
            hook();
        }
    }
}

void TaskScope::record_error(std::exception_ptr err, std::string message) {
    {
        std::lock_guard lock(mutex_);
        if (!first_error_) {
            first_error_ = std::move(err);
            first_error_message_ = std::move(message);
        }
    }
    cancel();
}

std::optional<std::string> TaskScope::join_nothrow() {
    for (auto& w : workers_) {
        if (w.joinable()) {
            w.join();
        }
    }
    std::lock_guard lock(mutex_);
    if (first_error_) {
        return first_error_message_;
    }
    return std::nullopt;
}

void TaskScope::join() {
    for (auto& w : workers_) {
        if (w.joinable()) {
            w.join();
        }
    }
    std::exception_ptr err;
    {
        std::lock_guard lock(mutex_);
        err = first_error_;
    }
    if (err) {
        std::rethrow_exception(err);
    }
}

std::uint64_t stage_transform(std::uint64_t value, std::size_t stage) {
    std::uint64_t state = value + static_cast<std::uint64_t>(stage) + 1ULL;
    state ^= state >> 33;
    state *= 0xFF51AFD7ED558CCDULL;
    state ^= state >> 33;
    return state;
}

std::uint64_t expected_pipeline_checksum(std::uint64_t items, std::size_t stages) {
    std::uint64_t sum = 0;
    for (std::uint64_t v = 1; v <= items; ++v) {
        std::uint64_t cur = v;
        for (std::size_t s = 0; s < stages; ++s) {
            cur = stage_transform(cur, s);
        }
        sum += cur;
    }
    return sum;
}

ChannelCheck check_channel(std::size_t cap, std::uint64_t items,
                           std::size_t senders, std::size_t receivers) {
    if (senders > kMaxWorkers || receivers > kMaxWorkers) {
        throw std::invalid_argument("число потоков не должно превышать 256");
    }
    if (senders > 0 && items > 0 && receivers == 0) {
        throw std::invalid_argument("нужен хотя бы один получатель");
    }

    BoundedChannel<std::uint64_t> ch(cap);
    std::atomic<std::uint64_t> sent_count{0};
    std::atomic<std::size_t> active_senders{senders};

    struct alignas(64) Acc {
        std::uint64_t count{0};
        std::uint64_t sum{0};
        std::uint64_t xr{0};
    };
    std::vector<Acc> acc(receivers);

    {
        std::vector<std::jthread> recv_threads;
        std::vector<std::jthread> send_threads;
        recv_threads.reserve(receivers);
        send_threads.reserve(senders);

        for (std::size_t r = 0; r < receivers; ++r) {
            recv_threads.emplace_back([&, r] {
                std::uint64_t cnt = 0, sum = 0, xv = 0;
                while (auto v = ch.receive()) {
                    ++cnt;
                    sum += *v;
                    xv ^= *v;
                }
                acc[r] = {cnt, sum, xv};
            });
        }

        if (senders == 0) {
            ch.close();
        } else {
            for (std::size_t s = 0; s < senders; ++s) {
                send_threads.emplace_back([&, s] {
                    const std::uint64_t base = static_cast<std::uint64_t>(s) * items;
                    std::uint64_t local_sent = 0;
                    for (std::uint64_t k = 1; k <= items; ++k) {
                        if (ch.send(base + k)) {
                            ++local_sent;
                        }
                    }
                    sent_count.fetch_add(local_sent, std::memory_order_relaxed);
                    if (active_senders.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                        ch.close();
                    }
                });
            }
        }
    }

    std::uint64_t got = 0, sum = 0, xr = 0;
    for (const auto& a : acc) {
        got += a.count;
        sum += a.sum;
        xr ^= a.xr;
    }

    const std::uint64_t total = static_cast<std::uint64_t>(senders) * items;
    const std::uint64_t exp_sum = (total % 2 == 0) ? (total / 2) * (total + 1) : ((total + 1) / 2) * total;
    std::uint64_t exp_xor = 0;
    switch (total & 3) {
        case 0: exp_xor = total; break;
        case 1: exp_xor = 1; break;
        case 2: exp_xor = total + 1; break;
    }

    const bool refused = !ch.try_send(999) && !ch.send(999);

    BoundedChannel<std::uint64_t> drain_ch(4);
    bool drain_ok = drain_ch.try_send(10) && drain_ch.try_send(20) && drain_ch.try_send(30);
    drain_ch.close();
    drain_ok = drain_ok && drain_ch.receive() == 10 && drain_ch.receive() == 20 &&
               drain_ch.receive() == 30 && !drain_ch.receive().has_value();

    return {
        sent_count.load(std::memory_order_relaxed),
        got,
        sum,
        exp_sum,
        xr,
        exp_xor,
        ch.send_blocks(),
        refused,
        drain_ok,
    };
}

PipelineResult run_pipeline(std::uint64_t items, std::size_t stages, std::size_t cap) {
    const auto [checksum, received] = run_pipeline_raw(items, stages, cap);
    return {items, stages, checksum, expected_pipeline_checksum(items, stages), received};
}

CancelResult run_cancel(std::size_t stages, std::size_t hold_ms) {
    TaskScope scope;
    auto channels = make_stage_channels(stages, 8, scope);

    scope.spawn([in = channels[0]](std::stop_token tok) {
        std::uint64_t seq = 1;
        while (!tok.stop_requested() && in->send(seq++)) {
        }
        in->close();
    });

    for (std::size_t s = 0; s < stages; ++s) {
        scope.spawn([s, hold_ms, in = channels[s], out = channels[s + 1]](std::stop_token tok) {
            while (!tok.stop_requested()) {
                auto val = in->receive();
                if (!val) {
                    break;
                }
                for (std::size_t ms = 0; ms < hold_ms; ++ms) {
                    if (tok.stop_requested()) {
                        return;
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                if (tok.stop_requested() || !out->send(stage_transform(*val, s))) {
                    break;
                }
            }
            out->close();
        });
    }

    std::uint64_t processed = 0;
    const auto& tail = channels[stages];
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(20);
    while (std::chrono::steady_clock::now() < deadline) {
        while (tail->try_receive()) {
            ++processed;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    const auto t0 = std::chrono::steady_clock::now();
    // Сначала stop_token, затем закрытие каналов через cancel-хуки, затем join.
    scope.cancel();
    (void)scope.join_nothrow();
    const double elapsed_ms =
        std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();

    while (tail->try_receive()) {
        ++processed;
    }

    const std::size_t spawned = scope.spawned();
    const std::size_t completed = scope.completed();
    return {elapsed_ms, processed, spawned, completed, spawned == completed};
}

ScopeCheck check_scope(std::size_t children, bool fail) {
    if (children > kMaxWorkers) {
        throw std::invalid_argument("число дочерних задач не должно превышать 256");
    }
    TaskScope scope;
    for (std::size_t i = 0; i < children; ++i) {
        scope.spawn([i, fail](std::stop_token tok) {
            if (fail && i == 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
                throw std::runtime_error("child task failed");
            }
            for (int step = 0; step < 50; ++step) {
                if (tok.stop_requested() || (!fail && step >= 2)) {
                    return;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
    }

    const auto err = scope.join_nothrow();
    return {scope.spawned(), scope.completed(), err.has_value(), err.value_or("")};
}

BenchResult bench_pipeline(std::uint64_t items, std::size_t stages, std::size_t cap) {
    const std::uint64_t expected = expected_pipeline_checksum(items, stages);
    const auto warm = run_pipeline_raw(items, stages, cap);
    bool correct = (warm.first == expected && warm.second == items);

    double samples[5];
    for (double& s : samples) {
        const auto t0 = std::chrono::steady_clock::now();
        const auto res = run_pipeline_raw(items, stages, cap);
        s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
        if (res.first != expected || res.second != items) {
            correct = false;
        }
    }
    std::sort(std::begin(samples), std::end(samples));
    const double median = std::max(samples[2], 1e-9);
    return {items, median, static_cast<double>(items) / median, correct};
}

}  // namespace pp
