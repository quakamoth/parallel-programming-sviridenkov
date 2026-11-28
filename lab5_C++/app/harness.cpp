#include "pp/bench.hpp"
#include "pp/lab05.hpp"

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

std::uint32_t parse_threads(std::string_view text) {
    const auto value = to_u64(text);
    if (value == 0 || value > static_cast<std::uint64_t>(pp::lab05::HazardRegistry::kMaxSlots)) {
        throw std::invalid_argument("threads должен быть в диапазоне 1.." +
                                     std::to_string(pp::lab05::HazardRegistry::kMaxSlots));
    }
    return static_cast<std::uint32_t>(value);
}

bool parse_naive(std::span<const std::string_view> args) {
    if (args.size() > 4) {
        throw std::invalid_argument("лишние аргументы команды");
    }
    if (args.size() == 4 && args[3] != "naive") {
        throw std::invalid_argument("режим должен быть naive");
    }
    return args.size() == 4;
}

void print_stack(const pp::lab05::StackResult& result) {
    std::cout << "{\"pushed\":" << result.pushed
              << ",\"popped\":" << result.popped
              << ",\"push_sum\":" << result.push_sum
              << ",\"pop_sum\":" << result.pop_sum
              << ",\"remaining_sum\":" << result.remaining_sum
              << ",\"allocated\":" << result.allocated
              << ",\"freed\":" << result.freed << "}\n";
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        std::cerr << "команда не указана; см. info\n";
        return 2;
    }
    const std::string_view command = args[0];

    if (command == "info") {
        std::cout << "{\"lab\":5,\"language\":\"cpp\",\"reclamation\":\"hazard_pointers\"}\n";
        return 0;
    }

    if (command == "stack" || command == "stress") {
        if (args.size() < 3) {
            std::cerr << "использование: " << command << " <T> <ops> [naive]\n";
            return 2;
        }
        const auto threads = parse_threads(args[1]);
        const auto ops = to_u64(args[2]);
        const bool naive = parse_naive(args);
        print_stack(pp::lab05::run_stack(threads, ops, naive));
        return 0;
    }

    if (command == "aba") {
        if (args.size() < 2) {
            std::cerr << "использование: aba <naive|guarded>\n";
            return 2;
        }
        const std::string_view mode = args[1];
        if (mode != "naive" && mode != "guarded") {
            std::cerr << "ожидалось naive|guarded, получено: " << mode << '\n';
            return 2;
        }
        const auto result = pp::lab05::run_aba(mode == "naive");
        std::cout << "{\"mode\":\"" << result.mode << "\""
                  << ",\"reproduced\":" << (result.reproduced ? "true" : "false")
                  << ",\"pushed_sum\":" << result.pushed_sum
                  << ",\"popped_sum\":" << result.popped_sum
                  << ",\"remaining_sum\":" << result.remaining_sum << "}\n";
        return 0;
    }

    if (command == "drain") {
        if (args.size() < 2) {
            std::cerr << "использование: drain <items>\n";
            return 2;
        }
        const auto items = to_u64(args[1]);
        const auto result = pp::lab05::run_drain(items);
        std::cout << "{\"popped\":" << result.popped
                  << ",\"lifo\":" << (result.lifo ? "true" : "false")
                  << ",\"empty_pop_failed\":" << (result.empty_pop_failed ? "true" : "false")
                  << "}\n";
        return 0;
    }

    if (command == "bench") {
        if (args.size() < 3) {
            std::cerr << "использование: bench <T> <ops> [naive]\n";
            return 2;
        }
        const auto threads = parse_threads(args[1]);
        const auto ops = to_u64(args[2]);
        const bool naive = parse_naive(args);
        const auto result = pp::lab05::run_bench(threads, ops, naive);
        std::cout << std::fixed << std::setprecision(6)
                  << "{\"operations\":" << result.operations
                  << ",\"seconds\":" << result.seconds
                  << ",\"ops_per_sec\":" << std::setprecision(2) << result.ops_per_sec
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
