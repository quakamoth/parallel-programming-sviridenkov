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
add_test(NAME unit_tests COMMAND unit_tests)
set_tests_properties(unit_tests PROPERTIES TIMEOUT 240)

# Явный алгоритм dataset занимает пятый аргумент команды. Проверяем оба режима
# (по умолчанию и явный выбор) и отклонение неизвестного имени алгоритма.
add_test(NAME harness_dataset_default COMMAND harness dataset 1000 4 random)
add_test(NAME harness_dataset_merge COMMAND harness dataset 1000 4 equal merge)
add_test(NAME harness_dataset_sample COMMAND harness dataset 1000 4 few-unique sample)
add_test(NAME harness_dataset_sequential COMMAND harness dataset 1000 4 sorted sequential)
set_tests_properties(harness_dataset_default harness_dataset_merge
                     harness_dataset_sample harness_dataset_sequential
                     PROPERTIES PASS_REGULAR_EXPRESSION
                     "\"sorted\":true,\"checksum_ok\":true")

add_test(NAME harness_dataset_rejects_extra_arguments
         COMMAND harness dataset 1000 4 random merge extra)
add_test(NAME harness_dataset_rejects_invalid_algorithm
         COMMAND harness dataset 1000 4 random invalid)
add_test(NAME harness_sort_rejects_invalid_algorithm
         COMMAND harness sort 1000 4 777 invalid)
add_test(NAME harness_stress_rejects_invalid_algorithm
         COMMAND harness stress 1000 4 invalid)
add_test(NAME harness_bench_rejects_invalid_algorithm
         COMMAND harness bench 1000 4 invalid)
set_tests_properties(harness_dataset_rejects_extra_arguments
                     harness_dataset_rejects_invalid_algorithm
                     harness_sort_rejects_invalid_algorithm
                     harness_stress_rejects_invalid_algorithm
                     harness_bench_rejects_invalid_algorithm
                     PROPERTIES WILL_FAIL TRUE)
