#include "pp/solution.hpp"

#include <charconv>
#include <cstddef>
#include <cstdint>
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
    const auto result = std::from_chars(first, last, value);
    if (result.ec != std::errc{} || result.ptr != last) {
        throw std::invalid_argument("ожидалось целое число, получено: " + std::string(text));
    }
    return value;
}

std::size_t to_size(std::string_view text) {
    const auto value = to_u64(text);
    if (value > std::numeric_limits<std::size_t>::max()) {
        throw std::out_of_range("число не помещается в size_t");
    }
    return static_cast<std::size_t>(value);
}

void print_queue(const pp::lab06::QueueResult& result) {
    std::cout << "{\"produced\":" << result.produced
              << ",\"consumed\":" << result.consumed
              << ",\"push_sum\":" << result.push_sum
              << ",\"pop_sum\":" << result.pop_sum
              << ",\"remaining_sum\":" << result.remaining_sum
              << ",\"push_retries\":" << result.push_retries
              << ",\"pop_retries\":" << result.pop_retries
              << ",\"capacity\":" << result.capacity << "}\n";
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        std::cerr << "команда не указана; см. info\n";
        return 2;
    }
    const std::string_view command = args[0];

    if (command == "info") {
        std::cout << "{\"lab\":6,\"language\":\"cpp\",\"algorithm\":\"vyukov-mpmc\"}\n";
        return 0;
    }

    if (command == "queue" || command == "stress") {
        const bool stress = command == "stress";
        if (args.size() != (stress ? 4u : 5u)) {
            std::cerr << (stress ? "использование: stress <P> <C> <items>\n"
                                 : "использование: queue <P> <C> <items> <capacity>\n");
            return 2;
        }
        const auto producers = to_size(args[1]);
        const auto consumers = to_size(args[2]);
        const auto items = to_u64(args[3]);
        const auto result = stress
                                ? pp::lab06::run_stress(producers, consumers, items)
                                : pp::lab06::run_queue(producers, consumers, items,
                                                        to_size(args[4]));
        print_queue(result);
        return 0;
    }

    if (command == "bounds") {
        if (args.size() != 2) {
            std::cerr << "использование: bounds <requested>\n";
            return 2;
        }
        const auto result = pp::lab06::run_bounds(to_size(args[1]));
        std::cout << "{\"requested\":" << result.requested
                  << ",\"capacity\":" << result.capacity
                  << ",\"accepted\":" << result.accepted
                  << ",\"full_push_refused\":"
                  << (result.full_push_refused ? "true" : "false")
                  << ",\"empty_pop_refused\":"
                  << (result.empty_pop_refused ? "true" : "false") << "}\n";
        return 0;
    }

    if (command == "fifo") {
        if (args.size() != 3) {
            std::cerr << "использование: fifo <items> <capacity>\n";
            return 2;
        }
        const auto result = pp::lab06::run_fifo(to_u64(args[1]), to_size(args[2]));
        std::cout << "{\"items\":" << result.items
                  << ",\"fifo\":" << (result.fifo ? "true" : "false") << "}\n";
        return 0;
    }

    if (command == "bench") {
        if (args.size() != 6) {
            std::cerr << "использование: bench <mpmc|mutex> <P> <C> <items> <cap>\n";
            return 2;
        }
        const auto result = pp::lab06::run_bench(
            args[1], to_size(args[2]), to_size(args[3]), to_u64(args[4]), to_size(args[5]));
        std::cout << std::fixed << std::setprecision(6)
                  << "{\"items\":" << result.items
                  << ",\"seconds\":" << result.seconds
                  << ",\"items_per_sec\":" << std::setprecision(2)
                  << result.items_per_sec << "}\n";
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
