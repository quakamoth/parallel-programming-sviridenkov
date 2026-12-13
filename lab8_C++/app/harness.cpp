#include "pp/solution.hpp"

#include <charconv>
#include <cmath>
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

std::size_t to_size(std::string_view text) {
    std::uint64_t value = 0;
    const char* first = text.data();
    const char* last = first + text.size();
    const auto result = std::from_chars(first, last, value);
    if (result.ec != std::errc{} || result.ptr != last ||
        value > std::numeric_limits<std::size_t>::max()) {
        throw std::invalid_argument("ожидалось неотрицательное целое: " +
                                    std::string(text));
    }
    return static_cast<std::size_t>(value);
}

std::size_t to_threads(std::string_view text) {
    const std::size_t value = to_size(text);
    if (value == 0) {
        throw std::invalid_argument("число потоков должно быть больше нуля");
    }
    return value;
}

void require_arity(std::span<const std::string_view> args,
                   std::size_t minimum,
                   std::size_t maximum,
                   std::string_view usage) {
    if (args.size() < minimum || args.size() > maximum) {
        throw std::invalid_argument("использование: " + std::string(usage));
    }
}

pp::ScanMode parse_scan_mode(std::string_view text) {
    if (text == "inclusive") {
        return pp::ScanMode::Inclusive;
    }
    if (text == "exclusive") {
        return pp::ScanMode::Exclusive;
    }
    throw std::invalid_argument("режим scan: ожидалось inclusive или exclusive");
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        throw std::invalid_argument("не указана команда (попробуйте info)");
    }
    const std::string_view command = args[0];

    if (command == "info") {
        require_arity(args, 1, 1, "info");
        std::cout << "{\"lab\":8,\"language\":\"cpp\",\"features\":["
                     "\"reduce\",\"kahan\",\"scan-inclusive\","
                     "\"scan-exclusive\",\"stress\",\"benchmarks\"]}\n";
        return 0;
    }

    if (command == "reduce") {
        require_arity(args, 3, 3, "reduce <n> <threads>");
        const std::size_t n = to_size(args[1]);
        const std::size_t threads = to_threads(args[2]);
        const auto data = pp::make_integer_data(n);
        const std::uint64_t expected = pp::sequential_reduce(data);
        const std::uint64_t sum = pp::reduce_parallel(data, threads);
        std::cout << "{\"sum\":" << sum
                  << ",\"expected\":" << expected
                  << ",\"elements\":" << n
                  << ",\"threads\":" << threads << "}\n";
        return 0;
    }

    if (command == "reduce-float") {
        require_arity(args, 3, 4,
                      "reduce-float <n> <threads> [naive|kahan]");
        const std::size_t n = to_size(args[1]);
        const std::size_t threads = to_threads(args[2]);
        const bool kahan = args.size() == 4 && args[3] == "kahan";
        if (args.size() == 4 && !kahan && args[3] != "naive") {
            throw std::invalid_argument("режим: ожидалось naive или kahan");
        }

        const auto data = pp::make_float_data(n);
        const double parallel = pp::reduce_parallel(data, threads, kahan);
        const double sequential = pp::sequential_reduce(data);
        const double exact = pp::exact_float_sum(n);
        std::cout << "{\"parallel\":" << parallel
                  << ",\"sequential\":" << sequential
                  << ",\"exact\":" << exact
                  << ",\"parallel_error\":"
                  << std::abs(parallel - exact)
                  << ",\"sequential_error\":"
                  << std::abs(sequential - exact)
                  << ",\"kahan\":" << (kahan ? "true" : "false") << "}\n";
        return 0;
    }

    if (command == "scan" || command == "stress") {
        if (command == "scan") {
            require_arity(args, 3, 4,
                          "scan <n> <threads> [inclusive|exclusive]");
        } else {
            require_arity(args, 3, 3, "stress <n> <threads>");
        }
        const std::size_t n = to_size(args[1]);
        const std::size_t threads = to_threads(args[2]);
        const pp::ScanMode mode =
            command == "scan" && args.size() == 4
                ? parse_scan_mode(args[3])
                : pp::ScanMode::Inclusive;
        const auto data = pp::make_integer_data(n);
        const pp::ScanResult result = pp::scan_checked(data, threads, mode);
        std::cout << "{\"checksum\":" << result.checksum
                  << ",\"expected\":" << result.expected
                  << ",\"mismatches\":" << result.mismatches
                  << ",\"mode\":\""
                  << (mode == pp::ScanMode::Inclusive ? "inclusive"
                                                       : "exclusive")
                  << "\"}\n";
        return 0;
    }

    if (command == "bench-reduce") {
        require_arity(args, 3, 3, "bench-reduce <n> <threads>");
        const std::size_t n = to_size(args[1]);
        const std::size_t threads = to_threads(args[2]);
        const auto data = pp::make_integer_data(n);
        const pp::BenchmarkResult result =
            pp::benchmark_reduce(data, threads);
        std::cout << "{\"elements\":" << n
                  << ",\"seconds\":" << result.seconds
                  << ",\"elements_per_sec\":" << result.elements_per_sec
                  << "}\n";
        return 0;
    }

    if (command == "bench-scan") {
        require_arity(args, 3, 3, "bench-scan <n> <threads>");
        const std::size_t n = to_size(args[1]);
        const std::size_t threads = to_threads(args[2]);
        const auto data = pp::make_integer_data(n);
        const pp::BenchmarkResult result = pp::benchmark_scan(data, threads);
        std::cout << "{\"elements\":" << n
                  << ",\"seconds\":" << result.seconds
                  << ",\"elements_per_sec\":" << result.elements_per_sec
                  << "}\n";
        return 0;
    }

    throw std::invalid_argument("неизвестная команда: " +
                                std::string(command));
}

}

int main(int argc, char** argv) {
    std::cout << std::setprecision(std::numeric_limits<double>::max_digits10);
    const std::vector<std::string_view> args(argv + 1, argv + argc);
    try {
        return run(args);
    } catch (const std::exception& error) {
        std::cerr << "ошибка: " << error.what() << '\n';
        return 2;
    }
}
