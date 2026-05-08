cmake_minimum_required(VERSION 3.20)

project(MiniRedis VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(mini_redis_core
    src/command_executor.cpp
    src/evented_server.cpp
    src/parser.cpp
    src/persistence.cpp
    src/socket.cpp
    src/store.cpp
    src/threaded_server.cpp
)

target_include_directories(mini_redis_core
    PUBLIC
        ${PROJECT_SOURCE_DIR}/include
)

target_compile_features(mini_redis_core PUBLIC cxx_std_20)

if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(mini_redis_core PRIVATE -Wall -Wextra -Wpedantic -Wconversion)
endif()

add_executable(mini_redis src/main.cpp)
target_link_libraries(mini_redis PRIVATE mini_redis_core)

add_executable(mini_redis_tests tests/test_runner.cpp)
target_link_libraries(mini_redis_tests PRIVATE mini_redis_core)

add_executable(mini_redis_benchmark benchmarks/benchmark.cpp)
target_link_libraries(mini_redis_benchmark PRIVATE mini_redis_core)

include(CTest)
if (BUILD_TESTING)
    add_test(NAME mini_redis_tests COMMAND mini_redis_tests)
endif()

