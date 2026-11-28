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
    const auto result = std::from_chars(first, last, value);
    if (result.ec != std::errc{} || result.ptr != last) {
        throw std::invalid_argument("ожидалось беззнаковое целое число: " +
                                    std::string(text));
    }
    return value;
}

std::size_t to_size(std::string_view text) {
    const std::uint64_t value = to_u64(text);
    if (value > std::numeric_limits<std::size_t>::max()) {
        throw std::invalid_argument("число слишком велико для size_t");
    }
    return static_cast<std::size_t>(value);
}

void require_args(std::span<const std::string_view> args, std::size_t minimum,
                  std::size_t maximum, std::string_view usage) {
    if (args.size() < minimum || args.size() > maximum) {
        throw std::invalid_argument("использование: harness " +
                                    std::string(usage));
    }
}

pp::Algorithm parse_algorithm(std::string_view name) {
    if (name == "merge") {
        return pp::Algorithm::Merge;
    }
    if (name == "sample") {
        return pp::Algorithm::Sample;
    }
    if (name == "sequential") {
        return pp::Algorithm::Sequential;
    }
    throw std::invalid_argument("неизвестный алгоритм: " + std::string(name));
}

pp::Dataset parse_dataset(std::string_view name) {
    if (name == "random") {
        return pp::Dataset::Random;
    }
    if (name == "sorted") {
        return pp::Dataset::Sorted;
    }
    if (name == "reversed") {
        return pp::Dataset::Reversed;
    }
    if (name == "equal") {
        return pp::Dataset::Equal;
    }
    if (name == "few-unique") {
        return pp::Dataset::FewUnique;
    }
    throw std::invalid_argument("неизвестный набор: " + std::string(name));
}

void print_report(const pp::SortReport& report) {
    std::cout << "{\"sorted\":" << (report.sorted ? "true" : "false")
              << ",\"checksum_ok\":" << (report.checksum_ok ? "true" : "false")
              << ",\"sum\":" << report.actual.sum
              << ",\"expected_sum\":" << report.expected.sum
              << ",\"xor\":" << report.actual.xor_value
              << ",\"expected_xor\":" << report.expected.xor_value << "}\n";
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        throw std::invalid_argument("команда не указана; см. info");
    }
    const std::string_view command = args[0];

    if (command == "info") {
        require_args(args, 1, 1, "info");
        std::cout << "{\"lab\":9,\"language\":\"cpp\","
                     "\"algorithms\":[\"merge\",\"sample\",\"sequential\"]}\n";
        return 0;
    }

    if (command == "sort") {
        require_args(args, 4, 5, "sort <n> <threads> <seed> [алгоритм]");
        const std::size_t n = to_size(args[1]);
        const std::size_t threads = to_size(args[2]);
        const std::uint64_t seed = to_u64(args[3]);
        const pp::Algorithm algorithm =
            args.size() == 5 ? parse_algorithm(args[4]) : pp::Algorithm::Merge;
        auto data = pp::generate_dataset(n, pp::Dataset::Random, seed);
        print_report(pp::sort_and_check(data, algorithm, threads));
        return 0;
    }

    if (command == "dataset") {
        require_args(args, 4, 5,
                     "dataset <n> <threads> <набор> [алгоритм]");
        const std::size_t n = to_size(args[1]);
        const std::size_t threads = to_size(args[2]);
        const pp::Dataset dataset = parse_dataset(args[3]);
        const pp::Algorithm algorithm =
            args.size() == 5 ? parse_algorithm(args[4]) : pp::Algorithm::Merge;
        auto data = pp::generate_dataset(n, dataset, 777);
        print_report(pp::sort_and_check(data, algorithm, threads));
        return 0;
    }

    if (command == "stress") {
        require_args(args, 3, 4, "stress <n> <threads> [алгоритм]");
        const std::size_t n = to_size(args[1]);
        const std::size_t threads = to_size(args[2]);
        const pp::Algorithm algorithm =
            args.size() == 4 ? parse_algorithm(args[3]) : pp::Algorithm::Merge;
        auto data = pp::generate_dataset(n, pp::Dataset::Random, 777);
        print_report(pp::sort_and_check(data, algorithm, threads));
        return 0;
    }

    if (command == "bench") {
        require_args(args, 3, 4, "bench <n> <threads> [алгоритм]");
        const std::size_t n = to_size(args[1]);
        const std::size_t threads = to_size(args[2]);
        const pp::Algorithm algorithm =
            args.size() == 4 ? parse_algorithm(args[3]) : pp::Algorithm::Merge;
        const pp::BenchmarkResult result = pp::benchmark(n, threads, algorithm);
        std::cout << std::fixed << std::setprecision(6)
                  << "{\"elements\":" << result.elements
                  << ",\"seconds\":" << result.seconds
                  << ",\"elements_per_sec\":";
        std::cout << std::setprecision(1) << result.elements_per_sec
                  << ",\"sorted\":" << (result.sorted ? "true" : "false")
                  << "}\n";
        return 0;
    }

    throw std::invalid_argument("неизвестная команда: " +
                                std::string(command));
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
