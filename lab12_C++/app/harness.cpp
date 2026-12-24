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

    if (cmd == "info") {
        need(args.size(), 1, "info");
        std::cout << "{\"lab\":12,\"language\":\"C++23\",\"cancellation\":\"stop_token\"}\n";
        return 0;
    }
    if (cmd == "channel") {
        need(args.size(), 5, "channel <cap> <items> <senders> <receivers>");
        const auto r = pp::check_channel(to_size(args[1]), to_u64(args[2]),
                                         to_size(args[3]), to_size(args[4]));
        std::cout << "{\"sent\":" << r.sent
                  << ",\"received\":" << r.received
                  << ",\"sum\":" << r.sum
                  << ",\"expected_sum\":" << r.expected_sum
                  << ",\"xor\":" << r.xor_value
                  << ",\"expected_xor\":" << r.expected_xor
                  << ",\"send_blocks\":" << r.send_blocks
                  << ",\"send_after_close_refused\":" << (r.send_after_close_refused ? "true" : "false")
                  << ",\"receive_after_close_drains\":" << (r.receive_after_close_drains ? "true" : "false")
                  << "}\n";
        return 0;
    }
    if (cmd == "pipeline" || cmd == "stress") {
        const bool is_stress = (cmd == "stress");
        need(args.size(), is_stress ? 3 : 4,
             is_stress ? "stress <items> <stages>" : "pipeline <items> <stages> <cap>");
        const std::size_t cap = is_stress ? 8 : to_size(args[3]);
        const auto r = pp::run_pipeline(to_u64(args[1]), to_size(args[2]), cap);
        std::cout << "{\"items\":" << r.items
                  << ",\"stages\":" << r.stages
                  << ",\"checksum\":" << r.checksum
                  << ",\"expected\":" << r.expected
                  << ",\"received\":" << r.received << "}\n";
        return 0;
    }
    if (cmd == "cancel") {
        need(args.size(), 3, "cancel <stages> <hold_ms>");
        const auto r = pp::run_cancel(to_size(args[1]), to_size(args[2]));
        std::cout << std::fixed << std::setprecision(3)
                  << "{\"elapsed_ms\":" << r.elapsed_ms
                  << ",\"processed\":" << r.processed
                  << ",\"spawned\":" << r.spawned
                  << ",\"completed\":" << r.completed
                  << ",\"all_joined\":" << (r.all_joined ? "true" : "false") << "}\n";
        return 0;
    }
    if (cmd == "scope") {
        if (args.size() != 2 && args.size() != 3) {
            throw std::invalid_argument("использование: scope <children> [fail]");
        }
        bool fail = false;
        if (args.size() == 3) {
            if (args[2] != "fail") {
                throw std::invalid_argument("ожидался флаг fail");
            }
            fail = true;
        }
        const auto r = pp::check_scope(to_size(args[1]), fail);
        std::cout << "{\"spawned\":" << r.spawned
                  << ",\"completed\":" << r.completed
                  << ",\"error_propagated\":" << (r.error_propagated ? "true" : "false")
                  << ",\"message\":\"";
        write_escaped(std::cout, r.message);
        std::cout << "\"}\n";
        return 0;
    }
    if (cmd == "bench") {
        need(args.size(), 4, "bench <items> <stages> <cap>");
        const auto r = pp::bench_pipeline(to_u64(args[1]), to_size(args[2]), to_size(args[3]));
        std::cout << std::fixed << std::setprecision(6)
                  << "{\"items\":" << r.items
                  << ",\"seconds\":" << r.seconds
                  << ",\"items_per_sec\":" << r.items_per_sec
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
