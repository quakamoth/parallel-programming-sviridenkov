#include "pp/solution.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <memory>
#include <sstream>
#include <stdexcept>

namespace pp {
namespace {

std::string json_escape(std::string_view input) {
    std::string out;
    out.reserve(input.size());
    for (unsigned char ch : input) {
        switch (ch) {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if (ch < 0x20) {
                    char buf[7];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", ch);
                    out += buf;
                } else {
                    out += static_cast<char>(ch);
                }
                break;
        }
    }
    return out;
}

std::string format_fixed(double value) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%.6f", value);
    return std::string(buf);
}

std::string format_ms(double value) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%.3f", value);
    return std::string(buf);
}

struct PipelineResult {
    std::uint64_t checksum{0};
    std::uint64_t received{0};
};

PipelineResult execute_pipeline(std::uint64_t items, std::size_t stages, std::size_t cap) {
    if (stages > kMaxStages) {
        throw std::invalid_argument("stages не должен превышать 128");
    }

    std::vector<std::shared_ptr<BoundedChannel<std::uint64_t>>> channels;
    channels.reserve(stages + 1);
    for (std::size_t i = 0; i <= stages; ++i) {
        channels.push_back(std::make_shared<BoundedChannel<std::uint64_t>>(cap));
    }

    TaskScope scope;
    for (const auto& ch : channels) {
        scope.on_cancel([ch]() { ch->close(); });
    }

    scope.spawn([items, in_ch = channels[0]](std::stop_token tok) {
        for (std::uint64_t v = 1; v <= items; ++v) {
            if (tok.stop_requested() || !in_ch->send(v)) {
                break;
            }
        }
        in_ch->close();
    });

    for (std::size_t s = 0; s < stages; ++s) {
        scope.spawn([s, in_ch = channels[s], out_ch = channels[s + 1]](std::stop_token tok) {
            while (!tok.stop_requested()) {
                auto val = in_ch->receive();
                if (!val.has_value()) {
                    break;
                }
                const std::uint64_t out = stage_transform(*val, s);
                if (!out_ch->send(out)) {
                    break;
                }
            }
            out_ch->close();
        });
    }

    std::uint64_t checksum = 0;
    std::uint64_t received = 0;
    const auto& tail = channels[stages];
    while (auto val = tail->receive()) {
        checksum += *val;
        ++received;
    }

    scope.join();
    return PipelineResult{.checksum = checksum, .received = received};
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
    bool already_stopped = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        already_stopped = stop_source_.stop_requested();
        if (!already_stopped) {
            cancel_hooks_.push_back(std::move(hook));
            return;
        }
    }
    if (already_stopped && hook) {
        hook();
    }
}

void TaskScope::cancel() {
    stop_source_.request_stop();
    std::vector<std::function<void()>> hooks;
    {
        std::lock_guard<std::mutex> lock(mutex_);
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
        std::lock_guard<std::mutex> lock(mutex_);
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
    std::lock_guard<std::mutex> lock(mutex_);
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
        std::lock_guard<std::mutex> lock(mutex_);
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

std::string ChannelReport::json() const {
    std::ostringstream oss;
    oss << "{\"sent\":" << sent
        << ",\"received\":" << received
        << ",\"sum\":" << sum
        << ",\"expected_sum\":" << expected_sum
        << ",\"xor\":" << xor_value
        << ",\"expected_xor\":" << expected_xor
        << ",\"send_blocks\":" << send_blocks
        << ",\"send_after_close_refused\":" << (send_after_close_refused ? "true" : "false")
        << ",\"receive_after_close_drains\":" << (receive_after_close_drains ? "true" : "false")
        << "}";
    return oss.str();
}

std::string PipelineReport::json() const {
    std::ostringstream oss;
    oss << "{\"items\":" << items
        << ",\"stages\":" << stages
        << ",\"checksum\":" << checksum
        << ",\"expected\":" << expected
        << ",\"received\":" << received
        << "}";
    return oss.str();
}

std::string CancelReport::json() const {
    std::ostringstream oss;
    oss << "{\"elapsed_ms\":" << format_ms(elapsed_ms)
        << ",\"processed\":" << processed
        << ",\"spawned\":" << spawned
        << ",\"completed\":" << completed
        << ",\"all_joined\":" << (all_joined ? "true" : "false")
        << "}";
    return oss.str();
}

std::string ScopeReport::json() const {
    std::ostringstream oss;
    oss << "{\"spawned\":" << spawned
        << ",\"completed\":" << completed
        << ",\"error_propagated\":" << (error_propagated ? "true" : "false")
        << ",\"message\":\"" << json_escape(message) << "\""
        << "}";
    return oss.str();
}

std::string BenchReport::json() const {
    std::ostringstream oss;
    oss << "{\"items\":" << items
        << ",\"seconds\":" << format_fixed(seconds)
        << ",\"items_per_sec\":" << format_fixed(items_per_sec)
        << ",\"correct\":" << (correct ? "true" : "false")
        << "}";
    return oss.str();
}

ChannelReport run_channel_scenario(std::size_t cap, std::uint64_t items,
                                   std::size_t senders, std::size_t receivers) {
    if (senders > kMaxWorkers || receivers > kMaxWorkers) {
        throw std::invalid_argument("число потоков не должно превышать 256");
    }
    if (senders > 0 && items > 0 && receivers == 0) {
        throw std::invalid_argument("при ненулевых отправителях и элементах нужен хотя бы 1 получатель");
    }

    auto ch = std::make_shared<BoundedChannel<std::uint64_t>>(cap);
    std::atomic<std::uint64_t> sent_count{0};
    std::atomic<std::size_t> active_senders{senders};

    struct alignas(64) ReceiverAccum {
        std::uint64_t count{0};
        std::uint64_t sum{0};
        std::uint64_t xor_val{0};
    };
    std::vector<ReceiverAccum> accums(receivers);

    std::vector<std::jthread> sender_threads;
    sender_threads.reserve(senders);
    std::vector<std::jthread> receiver_threads;
    receiver_threads.reserve(receivers);

    for (std::size_t r = 0; r < receivers; ++r) {
        receiver_threads.emplace_back([&, r]() {
            std::uint64_t cnt = 0;
            std::uint64_t sum = 0;
            std::uint64_t xv = 0;
            while (auto val = ch->receive()) {
                ++cnt;
                sum += *val;
                xv ^= *val;
            }
            accums[r].count = cnt;
            accums[r].sum = sum;
            accums[r].xor_val = xv;
        });
    }

    if (senders == 0) {
        ch->close();
    } else {
        for (std::size_t s = 0; s < senders; ++s) {
            sender_threads.emplace_back([&, s]() {
                const std::uint64_t base = static_cast<std::uint64_t>(s) * items;
                std::uint64_t local_sent = 0;
                for (std::uint64_t k = 1; k <= items; ++k) {
                    if (ch->send(base + k)) {
                        ++local_sent;
                    }
                }
                sent_count.fetch_add(local_sent, std::memory_order_relaxed);
                if (active_senders.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                    ch->close();
                }
            });
        }
    }

    for (auto& t : sender_threads) {
        t.join();
    }
    for (auto& t : receiver_threads) {
        t.join();
    }

    std::uint64_t total_received = 0;
    std::uint64_t total_sum = 0;
    std::uint64_t total_xor = 0;
    for (const auto& a : accums) {
        total_received += a.count;
        total_sum += a.sum;
        total_xor ^= a.xor_val;
    }

    const std::uint64_t total_items = static_cast<std::uint64_t>(senders) * items;
    std::uint64_t expected_sum = 0;
    std::uint64_t expected_xor = 0;
    for (std::uint64_t v = 1; v <= total_items; ++v) {
        expected_sum += v;
        expected_xor ^= v;
    }

    const bool refused = !ch->try_send(999) && !ch->send(999);

    // Проверяем дренирование: закрытый, но непустой канал обязан отдать весь остаток.
    BoundedChannel<std::uint64_t> drain_ch(4);
    bool drain_ok = drain_ch.try_send(10) && drain_ch.try_send(20) && drain_ch.try_send(30);
    drain_ch.close();
    const auto d1 = drain_ch.receive();
    const auto d2 = drain_ch.receive();
    const auto d3 = drain_ch.receive();
    const auto d4 = drain_ch.receive();
    drain_ok = drain_ok && d1 == 10 && d2 == 20 && d3 == 30 && !d4.has_value();

    return ChannelReport{
        .sent = sent_count.load(std::memory_order_relaxed),
        .received = total_received,
        .sum = total_sum,
        .expected_sum = expected_sum,
        .xor_value = total_xor,
        .expected_xor = expected_xor,
        .send_blocks = ch->send_blocks(),
        .send_after_close_refused = refused,
        .receive_after_close_drains = drain_ok,
    };
}

PipelineReport run_pipeline_scenario(std::uint64_t items, std::size_t stages, std::size_t cap) {
    const auto res = execute_pipeline(items, stages, cap);
    const std::uint64_t expected = expected_pipeline_checksum(items, stages);
    return PipelineReport{
        .items = items,
        .stages = stages,
        .checksum = res.checksum,
        .expected = expected,
        .received = res.received,
    };
}

CancelReport run_cancel_scenario(std::size_t stages, std::size_t hold_ms) {
    if (stages > kMaxStages) {
        throw std::invalid_argument("stages не должен превышать 128");
    }

    constexpr std::size_t kCap = 8;
    std::vector<std::shared_ptr<BoundedChannel<std::uint64_t>>> channels;
    channels.reserve(stages + 1);
    for (std::size_t i = 0; i <= stages; ++i) {
        channels.push_back(std::make_shared<BoundedChannel<std::uint64_t>>(kCap));
    }

    TaskScope scope;
    for (const auto& ch : channels) {
        scope.on_cancel([ch]() { ch->close(); });
    }

    scope.spawn([in_ch = channels[0]](std::stop_token tok) {
        std::uint64_t seq = 1;
        while (!tok.stop_requested()) {
            if (!in_ch->send(seq++)) {
                break;
            }
        }
        in_ch->close();
    });

    for (std::size_t s = 0; s < stages; ++s) {
        scope.spawn([s, hold_ms, in_ch = channels[s], out_ch = channels[s + 1]](std::stop_token tok) {
            while (!tok.stop_requested()) {
                auto val = in_ch->receive();
                if (!val.has_value()) {
                    break;
                }
                // Нарезаем длительную обработку на миллисекундные куски с проверкой отмены.
                for (std::size_t ms = 0; ms < hold_ms; ++ms) {
                    if (tok.stop_requested()) {
                        return;
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                if (tok.stop_requested()) {
                    return;
                }
                if (!out_ch->send(stage_transform(*val, s))) {
                    break;
                }
            }
            out_ch->close();
        });
    }

    std::uint64_t processed = 0;
    const auto& tail = channels[stages];
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(20);
    while (std::chrono::steady_clock::now() < deadline) {
        while (tail->try_receive().has_value()) {
            ++processed;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    const auto cancel_t0 = std::chrono::steady_clock::now();
    scope.cancel();
    (void)scope.join_nothrow();
    const auto cancel_t1 = std::chrono::steady_clock::now();

    while (tail->try_receive().has_value()) {
        ++processed;
    }

    const double elapsed_ms =
        std::chrono::duration<double, std::milli>(cancel_t1 - cancel_t0).count();
    const std::size_t spawned = scope.spawned();
    const std::size_t completed = scope.completed();

    return CancelReport{
        .elapsed_ms = elapsed_ms,
        .processed = processed,
        .spawned = spawned,
        .completed = completed,
        .all_joined = (spawned == completed),
    };
}

ScopeReport run_scope_scenario(std::size_t children, bool fail) {
    if (children > kMaxWorkers) {
        throw std::invalid_argument("children не должен превышать 256");
    }
    TaskScope scope;
    for (std::size_t i = 0; i < children; ++i) {
        scope.spawn([i, fail](std::stop_token tok) {
            if (fail && i == 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
                throw std::runtime_error("child task failed");
            }
            for (int step = 0; step < 50; ++step) {
                if (tok.stop_requested()) {
                    return;
                }
                if (!fail && step >= 2) {
                    return;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
    }

    const auto err_msg = scope.join_nothrow();
    return ScopeReport{
        .spawned = scope.spawned(),
        .completed = scope.completed(),
        .error_propagated = err_msg.has_value(),
        .message = err_msg.value_or(""),
    };
}

BenchReport run_bench_scenario(std::uint64_t items, std::size_t stages, std::size_t cap) {
    const std::uint64_t expected = expected_pipeline_checksum(items, stages);
    const auto warm = execute_pipeline(items, stages, cap);
    bool correct = (warm.checksum == expected && warm.received == items);

    constexpr int kRuns = 5;
    std::vector<double> samples;
    samples.reserve(kRuns);
    for (int r = 0; r < kRuns; ++r) {
        const auto t0 = std::chrono::steady_clock::now();
        const auto res = execute_pipeline(items, stages, cap);
        const auto t1 = std::chrono::steady_clock::now();
        if (res.checksum != expected || res.received != items) {
            correct = false;
        }
        samples.push_back(std::chrono::duration<double>(t1 - t0).count());
    }
    std::sort(samples.begin(), samples.end());
    const double median = std::max(samples[kRuns / 2], 1e-9);
    const double ips = static_cast<double>(items) / median;
    return BenchReport{
        .items = items,
        .seconds = median,
        .items_per_sec = ips,
        .correct = correct,
    };
}

}  // namespace pp
