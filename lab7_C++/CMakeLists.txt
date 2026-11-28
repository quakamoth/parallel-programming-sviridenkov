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
add_library(pp_lab STATIC src/solution.cpp)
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
target_compile_options(unit_tests PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall;-Wextra;-Wpedantic>)

# Обязательное сравнение времени включено по умолчанию. При TSan измерения
# некорректны из-за многократного замедления, поэтому этот тест пропускается.
option(PP_ENABLE_TIMING_TESTS "проверять относительную скорость dynamic/static" ON)
if(NOT PP_ENABLE_TIMING_TESTS OR CMAKE_CXX_FLAGS MATCHES "-fsanitize=thread")
    target_compile_definitions(unit_tests PRIVATE PP_SKIP_TIMING_TESTS=1)
endif()
if(PP_ENABLE_TIMING_TESTS AND NOT CMAKE_CXX_FLAGS MATCHES "-fsanitize=thread")
    message(STATUS "Включён тест времени dynamic/static")
endif()

add_test(NAME unit_tests COMMAND unit_tests)
set_tests_properties(unit_tests PROPERTIES TIMEOUT 240)

# Необязательная стратегия по заданию означает static.
add_test(NAME harness_default_map COMMAND harness map 7 2)
add_test(NAME harness_default_skew COMMAND harness skew 7 2)
set_tests_properties(harness_default_map harness_default_skew
                     PROPERTIES PASS_REGULAR_EXPRESSION "\"schedule\":\"static\"")

# Ошибочный ввод должен завершать harness с ненулевым кодом возврата.
add_test(NAME harness_rejects_zero_threads COMMAND harness map 10 0)
add_test(NAME harness_rejects_bad_schedule COMMAND harness map 10 2 unknown)
add_test(NAME harness_rejects_unknown_command COMMAND harness unknown)
set_tests_properties(harness_rejects_zero_threads
                     harness_rejects_bad_schedule
                     harness_rejects_unknown_command PROPERTIES WILL_FAIL TRUE)
