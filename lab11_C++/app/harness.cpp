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
    const auto value = to_u64(text);
    if (value > std::numeric_limits<std::size_t>::max()) {
        throw std::invalid_argument("слишком большое число: " + std::string(text));
    }
    return static_cast<std::size_t>(value);
}

void need(std::size_t actual, std::size_t expected, std::string_view usage) {
    if (actual != expected) {
        throw std::invalid_argument("использование: " + std::string(usage));
    }
}

void write_escaped(std::ostream& out, std::string_view s) {
    static constexpr char kHex[] = "0123456789abcdef";
    for (unsigned char ch : s) {
        if (ch == '"' || ch == '\\') {
            out << '\\' << static_cast<char>(ch);
        } else if (ch == '\n') {
            out << "\\n";
        } else if (ch == '\r') {
            out << "\\r";
        } else if (ch == '\t') {
            out << "\\t";
        } else if (ch < 0x20) {
            out << "\\u00" << kHex[(ch >> 4) & 0xF] << kHex[ch & 0xF];
        } else {
            out << static_cast<char>(ch);
        }
    }
}

int run(std::span<const std::string_view> args) {
    if (args.empty()) {
        std::cerr << "команда не указана; см. info\n";
        return 2;
    }
    const std::string_view cmd = args[0];
    std::cout << std::fixed << std::setprecision(6);

    if (cmd == "info") {
        need(args.size(), 1, "info");
        std::cout << "{\"lab\":11,\"language\":\"C++23\",\"model\":\"coroutines\"}\n";
        return 0;
    }
    if (cmd == "future") {
        need(args.size(), 2, "future <waiters>");
        const auto r = pp::check_future_promise(to_size(args[1]));
        std::cout << "{\"waiters\":" << r.waiters
                  << ",\"expected_waiters\":" << r.expected_waiters
                  << ",\"all_got_value\":" << (r.all_got_value ? "true" : "false")
                  << ",\"second_set_refused\":" << (r.second_set_refused ? "true" : "false")
                  << ",\"error_propagated\":" << (r.error_propagated ? "true" : "false") << "}\n";
        return 0;
    }
    if (cmd == "chain") {
        need(args.size(), 2, "chain <depth>");
        const auto r = pp::measure_chain(to_size(args[1]));
        std::cout << "{\"result\":" << r.result
                  << ",\"expected\":" << r.expected
                  << ",\"depth\":" << r.depth
                  << ",\"seconds\":" << r.seconds << "}\n";
        return 0;
    }
    if (cmd == "parallel" || cmd == "stress") {
        need(args.size(), 3, std::string(cmd) + " <tasks> <threads>");
        const auto r = pp::run_parallel_tasks(to_u64(args[1]), to_size(args[2]));
        std::cout << "{\"sum\":" << r.sum
                  << ",\"expected\":" << r.expected
                  << ",\"tasks\":" << r.tasks
                  << ",\"peak_concurrency\":" << r.peak_concurrency
                  << ",\"threads\":" << r.threads
                  << ",\"seconds\":" << r.seconds << "}\n";
        return 0;
    }
    if (cmd == "error") {
        need(args.size(), 2, "error <depth>");
        const auto r = pp::check_error_chain(to_size(args[1]));
        std::cout << "{\"propagated\":" << (r.propagated ? "true" : "false")
                  << ",\"depth\":" << r.depth << ",\"message\":\"";
        write_escaped(std::cout, r.message);
        std::cout << "\"}\n";
        return 0;
    }
    if (cmd == "bench") {
        need(args.size(), 3, "bench <tasks> <threads>");
        const auto r = pp::bench_executor(to_u64(args[1]), to_size(args[2]));
        std::cout << "{\"tasks\":" << r.tasks
                  << ",\"seconds\":" << r.seconds
                  << ",\"tasks_per_sec\":" << r.tasks_per_sec
                  << ",\"correct\":" << (r.correct ? "true" : "false") << "}\n";
        return 0;
    }

    std::cerr << "неизвестная команда: " << cmd << '\n';
    return 2;
}

}  // namespace

int main(int argc, char** argv) {
    std::vector<std::string_view> args(argv + 1, argv + argc);
    try {
        return run(args);
    } catch (const std::exception& error) {
        std::cerr << "ошибка: " << error.what() << '\n';
        return 2;
    }
}
