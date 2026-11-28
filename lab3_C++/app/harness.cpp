#include "pp/bench.hpp"
#include "pp/lab03.hpp"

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

void print_queue(const pp::lab03::QueueResult& result) {
    std::cout << "{\"produced\":" << result.produced
              << ",\"consumed\":" << result.consumed
              << ",\"sum\":" << result.sum
              << ",\"expected_sum\":" << result.expected_sum << "}\n";
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        std::cerr << "команда не указана; см. info\n";
        return 2;
    }
    const std::string_view command = args[0];

    if (command == "info") {
        std::cout << "{\"lab\":3,\"language\":\"cpp\",\"waiting\":\"atomic_wait\"}\n";
        return 0;
    }

    if (command == "semaphore") {
        if (args.size() < 4) {
            std::cerr << "использование: semaphore <T> <permits> <N>\n";
            return 2;
        }
        const auto threads = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto permits = static_cast<std::uint32_t>(to_u64(args[2]));
        const auto per_thread = to_u64(args[3]);
        const auto result = pp::lab03::run_semaphore(threads, permits, per_thread);
        std::cout << "{\"total\":" << result.total
                  << ",\"expected\":" << result.expected
                  << ",\"max_inside\":" << result.max_inside
                  << ",\"permits\":" << result.permits << "}\n";
        return 0;
    }

    if (command == "queue" || command == "stress") {
        if (command == "queue" && args.size() < 5) {
            std::cerr << "использование: queue <P> <C> <items> <capacity>\n";
            return 2;
        }
        if (command == "stress" && args.size() < 3) {
            std::cerr << "использование: stress <T> <N>\n";
            return 2;
        }

        std::uint32_t producers = 0;
        std::uint32_t consumers = 0;
        std::uint64_t items = 0;
        std::size_t capacity = 16;

        if (command == "stress") {
            producers = static_cast<std::uint32_t>(to_u64(args[1]));
            consumers = producers;
            items = to_u64(args[2]);
        } else {
            producers = static_cast<std::uint32_t>(to_u64(args[1]));
            consumers = static_cast<std::uint32_t>(to_u64(args[2]));
            items = to_u64(args[3]);
            capacity = static_cast<std::size_t>(to_u64(args[4]));
        }

        print_queue(pp::lab03::run_queue(producers, consumers, items, capacity));
        return 0;
    }

    if (command == "barrier") {
        if (args.size() < 3) {
            std::cerr << "использование: barrier <T> <rounds>\n";
            return 2;
        }
        const auto threads = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto rounds = to_u64(args[2]);
        const auto result = pp::lab03::run_barrier(threads, rounds);
        std::cout << "{\"leaders\":" << result.leaders
                  << ",\"violations\":" << result.violations
                  << ",\"rounds\":" << result.rounds
                  << ",\"threads\":" << result.threads
                  << ",\"expected_leaders\":" << result.expected_leaders << "}\n";
        return 0;
    }

    if (command == "latch") {
        if (args.size() < 2) {
            std::cerr << "использование: latch <T>\n";
            return 2;
        }
        const auto threads = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto result = pp::lab03::run_latch(threads);
        std::cout << "{\"threads\":" << result.threads
                  << ",\"completed\":" << result.completed
                  << ",\"premature\":" << result.premature << "}\n";
        return 0;
    }

    if (command == "notify-storm") {
        if (args.size() < 3) {
            std::cerr << "использование: notify-storm <C> <items>\n";
            return 2;
        }
        const auto consumers = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto items = to_u64(args[2]);
        const auto result = pp::lab03::run_notify_storm(consumers, items);
        std::cout << "{\"consumed\":" << result.consumed
                  << ",\"expected\":" << result.expected
                  << ",\"notifications\":" << result.notifications << "}\n";
        return 0;
    }

    if (command == "bench-queue") {
        if (args.size() < 5) {
            std::cerr << "использование: bench-queue <P> <C> <items> <capacity>\n";
            return 2;
        }
        const auto producers = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto consumers = static_cast<std::uint32_t>(to_u64(args[2]));
        const auto items = to_u64(args[3]);
        const auto capacity = static_cast<std::size_t>(to_u64(args[4]));
        const auto result = pp::lab03::run_bench_queue(producers, consumers, items, capacity);
        std::cout << std::fixed << std::setprecision(6)
                  << "{\"items\":" << result.items
                  << ",\"seconds\":" << result.seconds
                  << ",\"items_per_sec\":" << std::setprecision(2) << result.items_per_sec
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
