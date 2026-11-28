#include "pp/bench.hpp"
#include "pp/lab04.hpp"

#include <charconv>
#include <exception>
#include <iomanip>
#include <iostream>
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
    const auto result = std::from_chars(first, last, value);
    if (result.ec != std::errc{} || result.ptr != last) {
        throw std::invalid_argument("ожидалось целое число, получено: " + std::string(text));
    }
    return value;
}

void print_shutdown(const pp::lab04::ShutdownResult& result) {
    std::cout << std::fixed << std::setprecision(3)
              << "{\"submitted\":" << result.submitted
              << ",\"completed\":" << result.completed
              << ",\"elapsed_ms\":" << result.elapsed_ms << "}\n";
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        std::cerr << "команда не указана; см. info\n";
        return 2;
    }
    const std::string_view command = args[0];

    if (command == "info") {
        std::cout << "{\"lab\":4,\"language\":\"cpp\",\"cancellation\":\"stop_token\"}\n";
        return 0;
    }

    if (command == "sum" || command == "stress") {
        if (args.size() < 3) {
            std::cerr << "использование: " << command << " <W> <tasks>\n";
            return 2;
        }
        const auto workers = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto tasks = to_u64(args[2]);
        const auto result = pp::lab04::run_sum(workers, tasks);
        std::cout << "{\"completed\":" << result.completed
                  << ",\"total\":" << result.total
                  << ",\"expected\":" << result.expected
                  << ",\"rejected\":" << result.rejected << "}\n";
        return 0;
    }

    if (command == "futures") {
        if (args.size() < 3) {
            std::cerr << "использование: futures <W> <tasks>\n";
            return 2;
        }
        const auto workers = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto tasks = to_u64(args[2]);
        const auto result = pp::lab04::run_futures(workers, tasks);
        std::cout << "{\"sum\":" << result.sum
                  << ",\"expected\":" << result.expected
                  << ",\"abandoned\":" << result.abandoned << "}\n";
        return 0;
    }

    if (command == "shutdown-wait" || command == "shutdown-now") {
        if (args.size() < 4) {
            std::cerr << "использование: " << command << " <W> <tasks> <task_ms>\n";
            return 2;
        }
        const auto workers = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto tasks = to_u64(args[2]);
        const auto task_ms = static_cast<std::uint32_t>(to_u64(args[3]));
        const bool wait_for_tasks = (command == "shutdown-wait");
        print_shutdown(pp::lab04::run_shutdown(workers, tasks, task_ms, wait_for_tasks));
        return 0;
    }

    if (command == "reject") {
        if (args.size() < 2) {
            std::cerr << "использование: reject <W>\n";
            return 2;
        }
        const auto workers = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto result = pp::lab04::run_reject(workers);
        std::cout << "{\"accepted_before\":" << result.accepted_before
                  << ",\"accepted_after\":" << result.accepted_after
                  << ",\"rejected\":" << (result.rejected ? "true" : "false") << "}\n";
        return 0;
    }

    if (command == "nested") {
        if (args.size() < 3) {
            std::cerr << "использование: nested <W> <depth>\n";
            return 2;
        }
        const auto workers = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto depth = to_u64(args[2]);
        const auto result = pp::lab04::run_nested(workers, depth);
        std::cout << "{\"completed\":" << result.completed
                  << ",\"expected\":" << result.expected << "}\n";
        return 0;
    }

    if (command == "bench") {
        if (args.size() < 3) {
            std::cerr << "использование: bench <W> <tasks>\n";
            return 2;
        }
        const auto workers = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto tasks = to_u64(args[2]);
        const auto result = pp::lab04::run_bench(workers, tasks);
        std::cout << std::fixed << std::setprecision(6)
                  << "{\"tasks\":" << result.tasks
                  << ",\"seconds\":" << result.seconds
                  << ",\"tasks_per_sec\":" << std::setprecision(2) << result.tasks_per_sec
                  << "}\n";
        return 0;
    }

    std::cerr << "неизвестная команда: " << command << '\n';
    return 2;
}

}

int main(int argc, char** argv) {
    std::ios::sync_with_stdio(false);
    std::vector<std::string_view> args(argv + 1, argv + argc);
    try {
        return run(args);
    } catch (const std::exception& error) {
        std::cerr << "ошибка: " << error.what() << '\n';
        return 2;
    }
}
