cmake_minimum_required(VERSION 3.22)
project(pp_lab LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "" FORCE)
endif()

find_package(Threads REQUIRED)

# Логика решения живёт в библиотеке: её видят и harness, и тесты.
add_library(pp_lab STATIC
    src/stack.cpp
    src/alloc.cpp
    src/hazard.cpp
    src/scenarios.cpp
)
target_include_directories(pp_lab PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(pp_lab PUBLIC Threads::Threads)
target_compile_options(pp_lab PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall;-Wextra;-Wpedantic>)

# Имя harness обязательно: под ним работа запускается при приёме.
add_executable(harness app/harness.cpp)
target_link_libraries(harness PRIVATE pp_lab)

enable_testing()
add_executable(unit_tests tests/tests.cpp)
target_link_libraries(unit_tests PRIVATE pp_lab)
add_test(NAME unit_tests COMMAND unit_tests)
set_tests_properties(unit_tests PROPERTIES TIMEOUT 240)

# Проверки границы harness: JSON-протокол и отказ при выходе за лимит слотов.
add_test(NAME harness_info COMMAND harness info)
set_tests_properties(harness_info PROPERTIES
    PASS_REGULAR_EXPRESSION "\"lab\":5,\"language\":\"cpp\",\"reclamation\":\"hazard_pointers\"")
add_test(NAME harness_aba_guarded COMMAND harness aba guarded)
set_tests_properties(harness_aba_guarded PROPERTIES
    PASS_REGULAR_EXPRESSION "\"reproduced\":false.*\"remaining_sum\":3")
# Наивный сценарий намеренно небезопасен и не запускается под TSan.
if(NOT CMAKE_CXX_FLAGS MATCHES "fsanitize=thread")
    add_test(NAME harness_aba_naive COMMAND harness aba naive)
    set_tests_properties(harness_aba_naive PROPERTIES
        PASS_REGULAR_EXPRESSION "\"reproduced\":true.*\"remaining_sum\":5")
endif()
add_test(NAME harness_rejects_zero_threads COMMAND harness stack 0 1)
add_test(NAME harness_rejects_excess_threads COMMAND harness stack 257 1)
set_tests_properties(
    harness_rejects_zero_threads
    harness_rejects_excess_threads
    PROPERTIES WILL_FAIL TRUE)
