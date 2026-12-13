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
    const auto res = std::from_chars(first, last, value);
    if (res.ec != std::errc{} || res.ptr != last) {
        throw std::invalid_argument("ожидалось целое число: " + std::string(text));
    }
    return value;
}

std::size_t to_size(std::string_view text) {
    const auto v = to_u64(text);
    if (v > std::numeric_limits<std::size_t>::max()) {
        throw std::invalid_argument("слишком большое число");
    }
    return static_cast<std::size_t>(v);
}

void need(std::span<const std::string_view> args, std::size_t lo, std::size_t hi,
          std::string_view usage) {
    if (args.size() < lo || args.size() > hi) {
        throw std::invalid_argument("использование: harness " + std::string(usage));
    }
}

pp::Algorithm parse_alg(std::string_view s) {
    if (s == "merge") return pp::Algorithm::Merge;
    if (s == "sample") return pp::Algorithm::Sample;
    if (s == "sequential") return pp::Algorithm::Sequential;
    throw std::invalid_argument("неизвестный алгоритм: " + std::string(s));
}

pp::Dataset parse_ds(std::string_view s) {
    if (s == "random") return pp::Dataset::Random;
    if (s == "sorted") return pp::Dataset::Sorted;
    if (s == "reversed") return pp::Dataset::Reversed;
    if (s == "equal") return pp::Dataset::Equal;
    if (s == "few-unique") return pp::Dataset::FewUnique;
    throw std::invalid_argument("неизвестный набор: " + std::string(s));
}

void print_sort(std::vector<std::uint64_t>& data, pp::Algorithm alg, std::size_t threads) {
    const auto r = pp::sort_and_check(data, alg, threads);
    std::cout << "{\"sorted\":" << (r.sorted ? "true" : "false")
              << ",\"checksum_ok\":" << (r.checksum_ok ? "true" : "false")
              << ",\"sum\":" << r.actual.sum
              << ",\"expected_sum\":" << r.expected.sum
              << ",\"xor\":" << r.actual.xor_value
              << ",\"expected_xor\":" << r.expected.xor_value << "}\n";
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        throw std::invalid_argument("команда не указана; см. info");
    }
    const auto cmd = args[0];

    if (cmd == "info") {
        need(args, 1, 1, "info");
        std::cout << "{\"lab\":9,\"language\":\"cpp\",\"algorithms\":[\"merge\",\"sample\",\"sequential\"]}\n";
        return 0;
    }
    if (cmd == "sort") {
        need(args, 4, 5, "sort <n> <threads> <seed> [алгоритм]");
        auto data = pp::generate_dataset(to_size(args[1]), pp::Dataset::Random, to_u64(args[3]));
        print_sort(data, args.size() == 5 ? parse_alg(args[4]) : pp::Algorithm::Merge, to_size(args[2]));
        return 0;
    }
    if (cmd == "dataset") {
        need(args, 4, 5, "dataset <n> <threads> <набор> [алгоритм]");
        auto data = pp::generate_dataset(to_size(args[1]), parse_ds(args[3]), 777);
        print_sort(data, args.size() == 5 ? parse_alg(args[4]) : pp::Algorithm::Merge, to_size(args[2]));
        return 0;
    }
    if (cmd == "stress") {
        need(args, 3, 4, "stress <n> <threads> [алгоритм]");
        auto data = pp::generate_dataset(to_size(args[1]), pp::Dataset::Random, 777);
        print_sort(data, args.size() == 4 ? parse_alg(args[3]) : pp::Algorithm::Merge, to_size(args[2]));
        return 0;
    }
    if (cmd == "bench") {
        need(args, 3, 4, "bench <n> <threads> [алгоритм]");
        const auto r = pp::benchmark(to_size(args[1]), to_size(args[2]),
                                     args.size() == 4 ? parse_alg(args[3]) : pp::Algorithm::Merge);
        std::cout << std::fixed << std::setprecision(6)
                  << "{\"elements\":" << r.elements
                  << ",\"seconds\":" << r.seconds
                  << ",\"elements_per_sec\":" << std::setprecision(1) << r.elements_per_sec
                  << ",\"sorted\":" << (r.sorted ? "true" : "false") << "}\n";
        return 0;
    }

    throw std::invalid_argument("неизвестная команда: " + std::string(cmd));
}

}  // namespace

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
