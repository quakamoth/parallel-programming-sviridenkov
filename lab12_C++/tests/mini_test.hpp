// Микрофреймворк для unit-тестов: ноль внешних зависимостей, работает всюду,
// где есть компилятор C++20. При желании его можно заменить на doctest,
// Catch2 или GoogleTest — тесты запускаются через CTest, и важен только
// код возврата.
#pragma once

#include <cstdio>
#include <exception>
#include <functional>
#include <string>
#include <vector>

namespace mini {

struct Case {
    const char* name;
    std::function<void()> body;
};

inline std::vector<Case>& registry() {
    static std::vector<Case> cases;
    return cases;
}

struct Registrar {
    Registrar(const char* name, std::function<void()> body) {
        registry().push_back({name, std::move(body)});
    }
};

struct Failure : std::exception {
    std::string message;
    explicit Failure(std::string text) : message(std::move(text)) {}
    const char* what() const noexcept override { return message.c_str(); }
};

inline int run_all() {
    int failed = 0;
    for (const Case& test : registry()) {
        try {
            test.body();
            std::printf("[ OK ] %s\n", test.name);
        } catch (const std::exception& exc) {
            std::printf("[FAIL] %s\n       %s\n", test.name, exc.what());
            ++failed;
        }
    }
    std::printf("\nтестов: %zu, провалено: %d\n", registry().size(), failed);
    return failed == 0 ? 0 : 1;
}

}  // namespace mini

#define MINI_CONCAT_(a, b) a##b
#define MINI_CONCAT(a, b) MINI_CONCAT_(a, b)

#define TEST(name)                                                            \
    static void MINI_CONCAT(mini_case_, __LINE__)();                          \
    static const ::mini::Registrar MINI_CONCAT(mini_reg_, __LINE__){          \
        name, &MINI_CONCAT(mini_case_, __LINE__)};                            \
    static void MINI_CONCAT(mini_case_, __LINE__)()

#define CHECK(cond)                                                           \
    do {                                                                      \
        if (!(cond)) {                                                        \
            throw ::mini::Failure(std::string(__FILE__) + ":" +                \
                                  std::to_string(__LINE__) +                   \
                                  " не выполнено: " #cond);                    \
        }                                                                     \
    } while (false)

#define CHECK_EQ(actual, expected)                                            \
    do {                                                                      \
        const auto mini_a = (actual);                                         \
        const auto mini_b = (expected);                                       \
        if (!(mini_a == mini_b)) {                                            \
            throw ::mini::Failure(                                            \
                std::string(__FILE__) + ":" + std::to_string(__LINE__) +       \
                " " #actual " == " #expected " не выполнено: получено " +      \
                std::to_string(mini_a) + ", ожидалось " +                      \
                std::to_string(mini_b));                                       \
        }                                                                     \
    } while (false)
