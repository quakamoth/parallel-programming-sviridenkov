#include "pp/bench.hpp"
#include "pp/lab02.hpp"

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

pp::lab02::Impl parse_impl(std::string_view text) {
    if (text == "mutex") {
        return pp::lab02::Impl::Mutex;
    }
    if (text == "spin") {
        return pp::lab02::Impl::Spin;
    }
    if (text == "std") {
        return pp::lab02::Impl::Std;
    }
    throw std::invalid_argument("ожидалось mutex|spin|std, получено: " + std::string(text));
}

void print_mutex(const pp::lab02::MutexResult& result) {
    std::cout << std::fixed << std::setprecision(6)
              << "{\"total\":" << result.total
              << ",\"expected\":" << result.expected
              << ",\"max_inside\":" << result.max_inside
              << ",\"seconds\":" << result.seconds << "}\n";
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        std::cerr << "команда не указана; см. info\n";
        return 2;
    }
    const std::string_view command = args[0];

    if (command == "info") {
        std::cout << "{\"lab\":2,\"language\":\"cpp\",\"waiting\":\"atomic_wait\"}\n";
        return 0;
    }

    if (command == "mutex" || command == "stress") {
        if (args.size() < 3) {
            std::cerr << "использование: " << command << " <T> <N> [mutex|spin|std]\n";
            return 2;
        }
        const auto threads = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto per_thread = to_u64(args[2]);
        auto impl = pp::lab02::Impl::Mutex;
        if (args.size() > 3) {
            impl = parse_impl(args[3]);
        }
        print_mutex(pp::lab02::run_mutex(impl, threads, per_thread));
        return 0;
    }

    if (command == "trylock") {
        const auto result = pp::lab02::run_trylock();
        std::cout << "{\"ok\":" << (result.ok ? "true" : "false")
                  << ",\"checks\":" << result.checks << "}\n";
        if (!result.ok) {
            std::cerr << "провалена проверка: " << result.failed_at << '\n';
            return 1;
        }
        return 0;
    }

    if (command == "rwlock") {
        if (args.size() < 4) {
            std::cerr << "использование: rwlock <R> <W> <N>\n";
            return 2;
        }
        const auto readers = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto writers = static_cast<std::uint32_t>(to_u64(args[2]));
        const auto per_thread = to_u64(args[3]);
        const auto result = pp::lab02::run_rwlock(readers, writers, per_thread);
        std::cout << "{\"reads\":" << result.reads
                  << ",\"writes\":" << result.writes
                  << ",\"expected_writes\":" << result.expected_writes
                  << ",\"max_readers\":" << result.max_readers
                  << ",\"max_writers\":" << result.max_writers
                  << ",\"violations\":" << result.violations << "}\n";
        return 0;
    }

    if (command == "rw-parallel") {
        if (args.size() < 3) {
            std::cerr << "использование: rw-parallel <R> <hold_us>\n";
            return 2;
        }
        const auto readers = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto hold_us = static_cast<std::uint32_t>(to_u64(args[2]));
        const auto result = pp::lab02::run_rw_parallel(readers, hold_us);
        std::cout << "{\"max_concurrent_readers\":" << result.max_concurrent_readers << "}\n";
        return 0;
    }

    if (command == "rw-nostarve") {
        if (args.size() < 3) {
            std::cerr << "использование: rw-nostarve <R> <duration_ms>\n";
            return 2;
        }
        const auto readers = static_cast<std::uint32_t>(to_u64(args[1]));
        const auto duration_ms = static_cast<std::uint32_t>(to_u64(args[2]));
        const auto result = pp::lab02::run_rw_nostarve(readers, duration_ms);
        std::cout << std::fixed << std::setprecision(3)
                  << "{\"writer_acquisitions\":" << result.writer_acquisitions
                  << ",\"max_wait_ms\":" << result.max_wait_ms
                  << ",\"total_ms\":" << result.total_ms << "}\n";
        return 0;
    }

    if (command == "bench") {
        if (args.size() < 4) {
            std::cerr << "использование: bench <impl> <T> <N>\n";
            return 2;
        }
        const auto impl = parse_impl(args[1]);
        const auto threads = static_cast<std::uint32_t>(to_u64(args[2]));
        const auto per_thread = to_u64(args[3]);
        const auto result = pp::lab02::run_bench(impl, threads, per_thread);
        std::cout << std::fixed << std::setprecision(6)
                  << "{\"ops\":" << result.ops
                  << ",\"seconds\":" << result.seconds
                  << ",\"ops_per_sec\":" << std::setprecision(2) << result.ops_per_sec << "}\n";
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
