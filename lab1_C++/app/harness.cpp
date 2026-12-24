#include "pp/solution.hpp"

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
        throw std::invalid_argument("ожидалось целое число, получено: " +
                                    std::string(text));
    }
    return value;
}

bool parse_ordering(std::string_view text, std::memory_order& order) {
    if (text == "relaxed") {
        order = std::memory_order_relaxed;
        return true;
    }
    if (text == "seqcst") {
        order = std::memory_order_seq_cst;
        return true;
    }
    return false;
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        std::cerr << "команда не указана; см. info\n";
        return 2;
    }
    const std::string_view command = args[0];

    if (command == "info") {
        std::cout << "{\"lab\":1,\"language\":\"cpp\",\"cache_line\":64}\n";
        return 0;
    }

    if (command == "counter") {
        if (args.size() < 4) {
            std::cerr << "использование: counter <T> <N> <relaxed|seqcst> [--cas]\n";
            return 2;
        }
        const std::uint64_t threads = to_u64(args[1]);
        const std::uint64_t n = to_u64(args[2]);
        std::memory_order order;
        if (!parse_ordering(args[3], order)) {
            std::cerr << "неизвестный порядок памяти: " << args[3] << '\n';
            return 2;
        }
        bool cas = false;
        if (args.size() > 4) {
            if (args[4] == "--cas") {
                cas = true;
            } else {
                std::cerr << "неизвестный флаг: " << args[4] << '\n';
                return 2;
            }
        }
        const std::uint64_t total = pp::run_counter(threads, n, order, cas);
        const std::uint64_t expected = threads * n;
        std::cout << "{\"total\":" << total
                  << ",\"expected\":" << expected
                  << ",\"ordering\":\"" << args[3] << "\""
                  << ",\"cas\":" << (cas ? "true" : "false") << "}\n";
        return 0;
    }

    if (command == "litmus") {
        if (args.size() < 3) {
            std::cerr << "использование: litmus <N> <relaxed|seqcst>\n";
            return 2;
        }
        const std::uint64_t n = to_u64(args[1]);
        std::memory_order order;
        if (!parse_ordering(args[2], order)) {
            std::cerr << "неизвестный порядок памяти: " << args[2] << '\n';
            return 2;
        }
        const auto res = pp::run_litmus(n, order);
        std::cout << "{\"iterations\":" << res.iterations
                  << ",\"both_zero\":" << res.both_zero
                  << ",\"r1_only\":" << res.r1_only
                  << ",\"r2_only\":" << res.r2_only
                  << ",\"both_one\":" << res.both_one << "}\n";
        return 0;
    }

    if (command == "spsc") {
        if (args.size() < 3) {
            std::cerr << "использование: spsc <capacity> <items>\n";
            return 2;
        }
        const std::uint64_t capacity = to_u64(args[1]);
        const std::uint64_t items = to_u64(args[2]);
        const auto res = pp::run_spsc(static_cast<std::size_t>(capacity), items);
        std::cout << std::fixed << std::setprecision(6)
                  << "{\"popped\":" << res.popped
                  << ",\"sum\":" << res.sum
                  << ",\"ordered\":" << (res.ordered ? "true" : "false")
                  << ",\"capacity\":" << res.capacity
                  << ",\"seconds\":" << res.seconds << "}\n";
        return 0;
    }

    if (command == "bench-counter") {
        if (args.size() < 4) {
            std::cerr << "использование: bench-counter <T> <N> <ordering> [--cas]\n";
            return 2;
        }
        const std::uint64_t threads = to_u64(args[1]);
        const std::uint64_t n = to_u64(args[2]);
        std::memory_order order;
        if (!parse_ordering(args[3], order)) {
            std::cerr << "неизвестный порядок памяти: " << args[3] << '\n';
            return 2;
        }
        bool cas = false;
        if (args.size() > 4) {
            if (args[4] == "--cas") {
                cas = true;
            } else {
                std::cerr << "неизвестный флаг: " << args[4] << '\n';
                return 2;
            }
        }
        const auto res = pp::bench_counter(threads, n, order, cas);
        std::cout << std::fixed << std::setprecision(6)
                  << "{\"ops\":" << res.ops
                  << ",\"seconds\":" << res.seconds
                  << ",\"ops_per_sec\":" << std::setprecision(2) << res.ops_per_sec << "}\n";
        return 0;
    }

    if (command == "bench-spsc") {
        if (args.size() < 3) {
            std::cerr << "использование: bench-spsc <capacity> <items>\n";
            return 2;
        }
        const std::uint64_t capacity = to_u64(args[1]);
        const std::uint64_t items = to_u64(args[2]);
        const auto res = pp::bench_spsc(static_cast<std::size_t>(capacity), items);
        std::cout << std::fixed << std::setprecision(6)
                  << "{\"items\":" << res.items
                  << ",\"seconds\":" << res.seconds
                  << ",\"items_per_sec\":" << std::setprecision(2) << res.items_per_sec << "}\n";
        return 0;
    }

    std::cerr << "неизвестная команда: " << command << '\n';
    return 2;
}

}

int main(int argc, char** argv) {
    std::vector<std::string_view> args(argv + 1, argv + argc);
    try {
        return run(args);
    } catch (const std::exception& error) {
        std::cerr << "ошибка: " << error.what() << '\n';
        return 2;
    }
}
