#include "pp/solution.hpp"

#include <charconv>
#include <exception>
#include <iomanip>
#include <iostream>
#include <limits>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace {

std::uint64_t to_u64(std::string_view text) {
    std::uint64_t value = 0;
    const auto* first = text.data();
    const auto* last = first + text.size();
    const auto res = std::from_chars(first, last, value);
    if (res.ec != std::errc{} || res.ptr != last) {
        throw std::invalid_argument("ожидалось целое число: " + std::string(text));
    }
    return value;
}

std::size_t to_size(std::string_view text) {
    const auto v = to_u64(text);
    if (v > std::numeric_limits<std::size_t>::max()) {
        throw std::invalid_argument("слишком большое число");
    }
    return static_cast<std::size_t>(v);
}

std::uint32_t to_u32(std::string_view text) {
    const auto v = to_u64(text);
    if (v > std::numeric_limits<std::uint32_t>::max()) {
        throw std::invalid_argument("слишком большое число для uint32");
    }
    return static_cast<std::uint32_t>(v);
}

pp::SchedulerMode parse_mode(std::string_view text) {
    if (text == "ws") {
        return pp::SchedulerMode::WorkStealing;
    }
    if (text == "shared") {
        return pp::SchedulerMode::Shared;
    }
    throw std::invalid_argument("режим: ожидалось ws или shared");
}

void need(std::size_t actual, std::size_t expected, std::string_view usage) {
    if (actual != expected) {
        throw std::invalid_argument("использование: " + std::string(usage));
    }
}

void print_fib(const pp::FibResult& r) {
    std::cout << "{\"result\":" << r.result
              << ",\"expected\":" << r.expected
              << ",\"tasks\":" << r.tasks
              << ",\"expected_tasks\":" << r.expected_tasks
              << ",\"steals\":" << r.steals
              << ",\"aborts\":" << r.aborts
              << ",\"attempts\":" << r.attempts
              << ",\"pending\":" << r.pending
              << ",\"max_per_worker\":" << r.max_per_worker
              << ",\"min_per_worker\":" << r.min_per_worker
              << ",\"threads\":" << r.threads
              << ",\"mode\":\"" << (r.mode == pp::SchedulerMode::WorkStealing ? "ws" : "shared")
              << "\",\"per_worker\":[";
    for (std::size_t i = 0; i < r.per_worker.size(); ++i) {
        if (i != 0) {
            std::cout << ',';
        }
        std::cout << r.per_worker[i];
    }
    std::cout << "],\"correct\":" << (r.correct ? "true" : "false") << "}\n";
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        std::cerr << "команда не указана; см. info\n";
        return 2;
    }
    const std::string_view cmd = args[0];

    if (cmd == "info") {
        need(args.size(), 1, "info");
        std::cout << "{\"lab\":10,\"language\":\"C++23\",\"deque\":\"Chase-Lev\"}\n";
        return 0;
    }
    if (cmd == "deque") {
        need(args.size(), 2, "deque <operations>");
        const auto r = pp::check_deque(to_size(args[1]));
        std::cout << "{\"lifo\":" << (r.lifo ? "true" : "false")
                  << ",\"empty_pop_null\":" << (r.empty_pop_null ? "true" : "false")
                  << ",\"grew\":" << (r.grew ? "true" : "false")
                  << ",\"popped\":" << r.popped
                  << ",\"initial_capacity\":" << r.initial_capacity
                  << ",\"final_capacity\":" << r.final_capacity
                  << ",\"retained_buffers\":" << r.retained_buffers << "}\n";
        return 0;
    }
    if (cmd == "steal") {
        need(args.size(), 3, "steal <thieves> <items>");
        const auto r = pp::check_steal(to_size(args[1]), to_size(args[2]));
        std::cout << "{\"pushed\":" << r.pushed
                  << ",\"retrieved\":" << r.retrieved
                  << ",\"sum\":" << r.sum
                  << ",\"expected_sum\":" << r.expected_sum
                  << ",\"xor\":" << r.xor_value
                  << ",\"expected_xor\":" << r.expected_xor
                  << ",\"steals\":" << r.steals
                  << ",\"aborts\":" << r.aborts
                  << ",\"attempts\":" << r.attempts
                  << ",\"unique\":" << r.unique
                  << ",\"duplicates\":" << r.duplicates
                  << ",\"thieves\":" << r.thieves
                  << ",\"correct\":" << (r.correct ? "true" : "false") << "}\n";
        return 0;
    }
    if (cmd == "fib" || cmd == "stress") {
        if (cmd == "stress") {
            need(args.size(), 3, "stress <n> <threads>");
        } else if (args.size() != 3 && args.size() != 4) {
            throw std::invalid_argument("использование: fib <n> <threads> [ws|shared]");
        }
        const auto mode = args.size() == 4 ? parse_mode(args[3]) : pp::SchedulerMode::WorkStealing;
        print_fib(pp::run_fib(to_u32(args[1]), to_size(args[2]), mode));
        return 0;
    }
    if (cmd == "bench") {
        if (args.size() != 3 && args.size() != 4) {
            throw std::invalid_argument("использование: bench <n> <threads> [ws|shared]");
        }
        const auto mode = args.size() == 4 ? parse_mode(args[3]) : pp::SchedulerMode::WorkStealing;
        const auto r = pp::bench_fib(to_u32(args[1]), to_size(args[2]), mode);
        std::cout << std::setprecision(17)
                  << "{\"tasks\":" << r.tasks
                  << ",\"seconds\":" << r.seconds
                  << ",\"tasks_per_sec\":" << r.tasks_per_sec
                  << ",\"correct\":" << (r.correct ? "true" : "false")
                  << ",\"steals\":" << r.steals
                  << ",\"threads\":" << r.threads
                  << ",\"mode\":\"" << (r.mode == pp::SchedulerMode::WorkStealing ? "ws" : "shared")
                  << "\"}\n";
        return 0;
    }

    std::cerr << "неизвестная команда: " << cmd << '\n';
    return 2;
}

}  // namespace

int main(int argc, char** argv) {
    std::ios::sync_with_stdio(false);
    const std::vector<std::string_view> args(argv + 1, argv + argc);
    try {
        return run(args);
    } catch (const std::exception& error) {
        std::cerr << "ошибка: " << error.what() << '\n';
        return 2;
    }
}
