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

std::size_t to_size(std::string_view text) {
    std::size_t value = 0;
    const auto* first = text.data();
    const auto* last = first + text.size();
    const auto result = std::from_chars(first, last, value);
    if (result.ec != std::errc{} || result.ptr != last) {
        throw std::invalid_argument("ожидалось неотрицательное целое число: " +
                                    std::string(text));
    }
    return value;
}

void require_args(std::span<const std::string_view> args, std::size_t min,
                  std::size_t max, std::string_view usage) {
    if (args.size() < min || args.size() > max) {
        throw std::invalid_argument("использование: harness " +
                                    std::string(usage));
    }
}

const char* json_bool(bool value) { return value ? "true" : "false"; }

int print_map(std::span<const std::string_view> args, bool skew,
              bool stress = false) {
    require_args(args, 3, stress ? 3 : 4,
                 stress ? "stress <n> <threads>"
                        : (skew ? "skew <n> <threads> [стратегия]"
                                : "map <n> <threads> [стратегия]"));
    const std::size_t n = to_size(args[1]);
    const std::size_t threads = to_size(args[2]);
    const pp::Schedule schedule =
        stress ? pp::Schedule::Static
               : pp::parse_schedule(args.size() == 4 ? args[3] : "static");

    const pp::RunResult result = pp::parallel_map(n, threads, schedule, skew);
    const std::uint64_t expected = pp::reference_checksum(n, skew);
    std::cout << "{\"checksum\":" << result.checksum
              << ",\"expected\":" << expected
              << ",\"elements\":" << n
              << ",\"threads\":" << threads
              << ",\"max_items\":" << result.max_items
              << ",\"min_items\":" << result.min_items
              << ",\"schedule\":\"" << pp::schedule_name(schedule)
              << "\",\"seconds\":" << result.seconds << "}\n";
    return 0;
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        throw std::invalid_argument("команда не указана; см. info");
    }
    const std::string_view command = args[0];

    if (command == "info") {
        require_args(args, 1, 1, "info");
        std::cout
            << "{\"lab\":7,\"language\":\"cpp\","
               "\"schedules\":[\"static\",\"dynamic\",\"guided\"]}\n";
        return 0;
    }
    if (command == "map") return print_map(args, false);
    if (command == "skew") return print_map(args, true);
    if (command == "stress") return print_map(args, false, true);

    if (command == "reference") {
        require_args(args, 2, 3, "reference <n> [skew]");
        const std::size_t n = to_size(args[1]);
        const bool skew = args.size() == 3 && args[2] == "skew";
        if (args.size() == 3 && !skew) {
            throw std::invalid_argument("третий аргумент reference: skew");
        }
        std::cout << "{\"elements\":" << n
                  << ",\"checksum\":" << pp::reference_checksum(n, skew)
                  << ",\"skew\":" << json_bool(skew) << "}\n";
        return 0;
    }

    if (command == "speedup") {
        require_args(args, 3, 3, "speedup <n> <threads>");
        const std::size_t n = to_size(args[1]);
        const std::size_t threads = to_size(args[2]);
        const pp::Measurement one =
            pp::measure_median(n, 1, pp::Schedule::Static, false);
        const pp::Measurement many =
            pp::measure_median(n, threads, pp::Schedule::Static, false);
        const double speedup =
            one.seconds > 0.0 && many.seconds > 0.0
                ? one.seconds / many.seconds
                : 0.0;
        std::cout << "{\"one_thread_sec\":" << one.seconds
                  << ",\"many_threads_sec\":" << many.seconds
                  << ",\"speedup\":" << speedup
                  << ",\"checksums_match\":"
                  << json_bool(one.checksum == many.checksum) << "}\n";
        return 0;
    }

    if (command == "bench") {
        require_args(args, 3, 4, "bench <n> <threads> [стратегия]");
        const std::size_t n = to_size(args[1]);
        const std::size_t threads = to_size(args[2]);
        const pp::Schedule schedule =
            pp::parse_schedule(args.size() == 4 ? args[3] : "static");
        const pp::Measurement measured =
            pp::measure_median(n, threads, schedule, false);
        if (measured.checksum != pp::reference_checksum(n, false)) {
            throw std::logic_error("bench: checksum не совпал с эталоном");
        }
        const double rate = measured.seconds > 0.0
                                ? static_cast<double>(n) / measured.seconds
                                : 0.0;
        std::cout << "{\"elements\":" << n
                  << ",\"seconds\":" << measured.seconds
                  << ",\"elements_per_sec\":" << rate << "}\n";
        return 0;
    }

    throw std::invalid_argument("неизвестная команда: " +
                                std::string(command));
}

}

int main(int argc, char** argv) {
    std::ios::sync_with_stdio(false);
    std::cout << std::setprecision(17);
    const std::vector<std::string_view> args(argv + 1, argv + argc);
    try {
        return run(args);
    } catch (const std::exception& error) {
        std::cerr << "ошибка: " << error.what() << '\n';
        return 2;
    }
}
