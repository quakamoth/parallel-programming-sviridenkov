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

void require_count(std::size_t actual, std::size_t expected,
                   std::string_view usage) {
    if (actual != expected) {
        throw std::invalid_argument("использование: " + std::string(usage));
    }
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        std::cerr << "команда не указана; доступно: info, future, chain, parallel, error, stress, bench\n";
        return 2;
    }
    const std::string_view command = args[0];

    if (command == "info") {
        require_count(args.size(), 1, "info");
        std::cout << "{\"lab\":11,\"language\":\"C++23\",\"model\":\"coroutines\"}\n";
        return 0;
    }
    if (command == "future") {
        require_count(args.size(), 2, "future <waiters>");
        std::cout << pp::run_future_scenario(to_size(args[1])).json() << '\n';
        return 0;
    }
    if (command == "chain") {
        require_count(args.size(), 2, "chain <depth>");
        std::cout << pp::run_chain_scenario(to_size(args[1])).json() << '\n';
        return 0;
    }
    if (command == "parallel" || command == "stress") {
        require_count(args.size(), 3, std::string(command) + " <tasks> <threads>");
        std::cout << pp::run_parallel_scenario(to_u64(args[1]), to_size(args[2])).json()
                  << '\n';
        return 0;
    }
    if (command == "error") {
        require_count(args.size(), 2, "error <depth>");
        std::cout << pp::run_error_scenario(to_size(args[1])).json() << '\n';
        return 0;
    }
    if (command == "bench") {
        require_count(args.size(), 3, "bench <tasks> <threads>");
        std::cout << pp::run_bench_scenario(to_u64(args[1]), to_size(args[2])).json()
                  << '\n';
        return 0;
    }

    std::cerr << "неизвестная команда: " << command << '\n';
    return 2;
}

}  // namespace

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
