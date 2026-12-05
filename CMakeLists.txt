


cmake_minimum_required(VERSION 3.16)

project(RaftKV VERSION 1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Main RaftKV application
add_executable(raftkv
    src/core/main.cpp
    src/storage/key_value_store.cpp
)

target_include_directories(raftkv PRIVATE include)

# Independent storage testing application
add_executable(storage_tests
    tests/storage_test.cpp
    src/storage/key_value_store.cpp
)

target_include_directories(storage_tests PRIVATE include)
# Storage performance benchmark
add_executable(storage_benchmark
    benchmarks/storage_benchmark.cpp
    src/storage/key_value_store.cpp
)

target_include_directories(storage_benchmark PRIVATE include)