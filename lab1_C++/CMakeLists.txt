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
    src/solution.cpp
    src/counter.cpp
    src/litmus.cpp
    src/spsc.cpp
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
