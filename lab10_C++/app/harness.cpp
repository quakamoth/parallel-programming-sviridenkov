#include "pp/solution.hpp"

#include <charconv>
#include <exception>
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
    const auto result = std::from_chars(first, last, value);
    if (result.ec != std::errc{} || result.ptr != last) {
        throw std::invalid_argument("ожидалось целое неотрицательное число: " +
                                    std::string(text));
    }
    return value;
}

std::size_t to_size(std::string_view text) {
    const auto value = to_u64(text);
    if (value > std::numeric_limits<std::size_t>::max()) {
        throw std::invalid_argument("число слишком велико для этой платформы");
    }
    return static_cast<std::size_t>(value);
}

std::uint32_t to_u32(std::string_view text) {
    const auto value = to_u64(text);
    if (value > std::numeric_limits<std::uint32_t>::max()) {
        throw std::invalid_argument("число не помещается в uint32");
    }
    return static_cast<std::uint32_t>(value);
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

void require_count(std::size_t actual, std::size_t expected,
                   std::string_view usage) {
    if (actual != expected) {
        throw std::invalid_argument("использование: " + std::string(usage));
    }
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        std::cerr << "команда не указана; доступно: info, fib, deque, steal, stress, bench\n";
        return 2;
    }
    const std::string_view command = args[0];

    if (command == "info") {
        require_count(args.size(), 1, "info");
        std::cout << "{\"lab\":10,\"language\":\"C++23\",\"deque\":\"Chase-Lev\"}\n";
        return 0;
    }
    if (command == "fib") {
        if (args.size() != 3 && args.size() != 4) {
            throw std::invalid_argument(
                "использование: fib <n> <threads> [ws|shared]");
        }
        const auto mode = args.size() == 4 ? parse_mode(args[3])
                                           : pp::SchedulerMode::WorkStealing;
        std::cout << pp::run_fib(to_u32(args[1]), to_size(args[2]), mode).json()
                  << '\n';
        return 0;
    }
    if (command == "deque") {
        require_count(args.size(), 2, "deque <operations>");
        std::cout << pp::run_deque(to_size(args[1])).json() << '\n';
        return 0;
    }
    if (command == "steal") {
        require_count(args.size(), 3, "steal <thieves> <items>");
        std::cout << pp::run_steal(to_size(args[1]), to_size(args[2])).json()
                  << '\n';
        return 0;
    }
    if (command == "stress") {
        require_count(args.size(), 3, "stress <n> <threads>");
        std::cout << pp::run_fib(to_u32(args[1]), to_size(args[2]),
                                 pp::SchedulerMode::WorkStealing)
                         .json()
                  << '\n';
        return 0;
    }
    if (command == "bench") {
        if (args.size() != 3 && args.size() != 4) {
            throw std::invalid_argument(
                "использование: bench <n> <threads> [ws|shared]");
        }
        const auto mode = args.size() == 4 ? parse_mode(args[3])
                                           : pp::SchedulerMode::WorkStealing;
        std::cout << pp::benchmark_fib(to_u32(args[1]), to_size(args[2]), mode)
                         .json()
                  << '\n';
        return 0;
    }

    std::cerr << "неизвестная команда: " << command << '\n';
    return 2;
}

}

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
