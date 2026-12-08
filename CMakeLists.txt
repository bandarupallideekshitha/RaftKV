
cmake_minimum_required(VERSION 3.16)

project(RaftKV VERSION 1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Main RaftKV application
add_executable(raftkv
    src/core/main.cpp
    src/storage/key_value_store.cpp
    src/storage/raft_storage.cpp
    src/raft/raft_node.cpp
    src/raft/raft_cluster.cpp
    src/network/simulated_network.cpp
)

target_include_directories(raftkv PRIVATE include)

# Storage testing application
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

# Raft node testing application
add_executable(raft_node_tests
    tests/raft_node_test.cpp
    src/raft/raft_node.cpp
    src/storage/key_value_store.cpp
    src/storage/raft_storage.cpp
)

target_include_directories(raft_node_tests PRIVATE include)

# Raft cluster testing application
add_executable(raft_cluster_tests
    tests/raft_cluster_test.cpp
    src/raft/raft_cluster.cpp
    src/raft/raft_node.cpp
    src/network/simulated_network.cpp
    src/storage/key_value_store.cpp
    src/storage/raft_storage.cpp
)

target_include_directories(raft_cluster_tests PRIVATE include)

# Simulated network testing application
add_executable(simulated_network_tests
    tests/simulated_network_test.cpp
    src/network/simulated_network.cpp
)

target_include_directories(simulated_network_tests PRIVATE include)

# Raft persistent storage testing application
add_executable(raft_storage_tests
    tests/raft_storage_test.cpp
    src/storage/raft_storage.cpp
)

target_include_directories(raft_storage_tests PRIVATE include)

# Raft node persistence integration tests
add_executable(raft_node_persistence_tests
    tests/raft_node_persistence_test.cpp
    src/raft/raft_node.cpp
    src/storage/key_value_store.cpp
    src/storage/raft_storage.cpp
)

target_include_directories(raft_node_persistence_tests PRIVATE include)

# Raft cluster crash and restart recovery tests
add_executable(raft_cluster_recovery_tests
    tests/raft_cluster_recovery_test.cpp
    src/raft/raft_cluster.cpp
    src/raft/raft_node.cpp
    src/network/simulated_network.cpp
    src/storage/key_value_store.cpp
    src/storage/raft_storage.cpp
)

target_include_directories(raft_cluster_recovery_tests PRIVATE include)
# Raft cluster network partition tests
add_executable(raft_cluster_partition_tests
    tests/raft_cluster_partition_test.cpp
    src/raft/raft_cluster.cpp
    src/raft/raft_node.cpp
    src/network/simulated_network.cpp
    src/storage/key_value_store.cpp
    src/storage/raft_storage.cpp
)

target_include_directories(raft_cluster_partition_tests PRIVATE include)
# Randomized Raft network partition and recovery tests
add_executable(raft_cluster_randomized_tests
    tests/raft_cluster_randomized_test.cpp
    src/raft/raft_cluster.cpp
    src/raft/raft_node.cpp
    src/network/simulated_network.cpp
    src/storage/key_value_store.cpp
    src/storage/raft_storage.cpp
)

target_include_directories(raft_cluster_randomized_tests PRIVATE include)

# Randomized Raft node crash and persistent recovery tests
add_executable(raft_cluster_crash_recovery_tests
    tests/raft_cluster_crash_recovery_test.cpp
    src/raft/raft_cluster.cpp
    src/raft/raft_node.cpp
    src/network/simulated_network.cpp
    src/storage/key_value_store.cpp
    src/storage/raft_storage.cpp
)

target_include_directories(raft_cluster_crash_recovery_tests PRIVATE include)

# Full Raft cluster restart recovery tests
add_executable(raft_full_cluster_recovery_tests
    tests/raft_full_cluster_recovery_test.cpp
    src/raft/raft_cluster.cpp
    src/raft/raft_node.cpp
    src/network/simulated_network.cpp
    src/storage/key_value_store.cpp
    src/storage/raft_storage.cpp
)

target_include_directories(raft_full_cluster_recovery_tests PRIVATE include)
# TCP network tests
add_executable(tcp_network_tests
    tests/tcp_network_test.cpp
    src/network/tcp_network.cpp
    src/network/message_serializer.cpp
)
target_include_directories(tcp_network_tests PRIVATE include)
target_link_libraries(tcp_network_tests PRIVATE ws2_32)

# Raft message serialization tests
add_executable(message_serializer_tests
    tests/message_serializer_test.cpp
    src/network/message_serializer.cpp
)
target_include_directories(message_serializer_tests PRIVATE include)

# TCP Raft message communication tests
add_executable(tcp_message_tests
    tests/tcp_message_test.cpp
    src/network/tcp_network.cpp
    src/network/message_serializer.cpp
)
target_include_directories(tcp_message_tests PRIVATE include)
target_link_libraries(tcp_message_tests PRIVATE ws2_32)
# Independent TCP-based Raft server
add_library(raft_server
    src/raft/raft_server.cpp
    src/client/client_network.cpp
    src/client/client_serializer.cpp
    src/raft/raft_node.cpp
    src/network/tcp_network.cpp
    src/network/message_serializer.cpp
    src/storage/key_value_store.cpp
    src/storage/raft_storage.cpp
)

target_include_directories(raft_server PUBLIC include)

target_link_libraries(raft_server PUBLIC ws2_32)
# Independent Raft server executable
add_executable(raft_server_node
    src/core/raft_server_main.cpp
)

target_link_libraries(raft_server_node PRIVATE raft_server)

set_target_properties(raft_server_node PROPERTIES
    OUTPUT_NAME raft_server
)
# Independent server process used by Windows crash/restart integration tests
add_executable(raft_process_server
    tests/raft_process_server_main.cpp
)

target_link_libraries(raft_process_server PRIVATE raft_server)
# RaftKV client message serialization tests
add_executable(client_serializer_tests
    tests/client_serializer_test.cpp
    src/client/client_serializer.cpp
)

target_include_directories(client_serializer_tests PRIVATE include)

# Client TCP networking tests
add_executable(client_network_tests
    tests/client_network_test.cpp
    src/client/client_network.cpp
)

target_include_directories(client_network_tests PRIVATE include)
target_link_libraries(client_network_tests PRIVATE ws2_32)

# Real TCP Raft server client deduplication integration tests
add_executable(raft_server_client_dedup_tests
    tests/raft_server_client_dedup_test.cpp
)

target_link_libraries(raft_server_client_dedup_tests PRIVATE raft_server)

# Pending client request deduplication integration tests
add_executable(raft_server_pending_dedup_tests
    tests/raft_server_pending_dedup_test.cpp
)

target_link_libraries(raft_server_pending_dedup_tests PRIVATE raft_server)

# Raft leader failure and persistent recovery integration tests
add_executable(raft_server_leader_failure_tests
    tests/raft_server_leader_failure_test.cpp
)

target_link_libraries(raft_server_leader_failure_tests PRIVATE raft_server)

# Real TCP network partition and recovery integration tests
add_executable(raft_server_tcp_partition_tests
    tests/raft_server_tcp_partition_test.cpp
)

target_link_libraries(raft_server_tcp_partition_tests PRIVATE raft_server)

# Client request executor retry integration tests
add_executable(client_request_executor_tests
    tests/client_request_executor_test.cpp
    src/client/client_request_executor.cpp
    src/client/client_network.cpp
    src/client/client_serializer.cpp
)

target_include_directories(client_request_executor_tests PRIVATE include)
target_link_libraries(client_request_executor_tests PRIVATE ws2_32)
# RaftKV command-line client
add_executable(raftkv_client
    src/client/client_main.cpp
    src/client/client_network.cpp
    src/client/client_serializer.cpp
    src/client/client_request_executor.cpp
)

target_include_directories(raftkv_client PRIVATE include)
target_link_libraries(raftkv_client PRIVATE ws2_32)

# Actual Windows process crash and restart integration test
add_executable(raft_process_crash_recovery_tests
    tests/raft_process_crash_recovery_test.cpp
    src/client/client_request_executor.cpp
)

target_include_directories(
    raft_process_crash_recovery_tests PRIVATE include
)

target_link_libraries(
    raft_process_crash_recovery_tests PRIVATE raft_server
)

add_dependencies(
    raft_process_crash_recovery_tests raft_process_server
)
# Enable CTest and register all automated test suites
enable_testing()

set(RAFTKV_TEST_TARGETS
    storage_tests
    raft_node_tests
    raft_cluster_tests
    simulated_network_tests
    raft_storage_tests
    raft_node_persistence_tests
    raft_cluster_recovery_tests
    raft_cluster_partition_tests
    raft_cluster_randomized_tests
    raft_cluster_crash_recovery_tests
    raft_full_cluster_recovery_tests
    tcp_network_tests
    message_serializer_tests
    tcp_message_tests
    client_serializer_tests
    client_network_tests
    client_request_executor_tests
    raft_server_client_dedup_tests
    raft_server_pending_dedup_tests
    raft_server_leader_failure_tests
    raft_server_tcp_partition_tests
    raft_process_crash_recovery_tests
)

foreach(test_target IN LISTS RAFTKV_TEST_TARGETS)
    add_test(
        NAME ${test_target}
        COMMAND $<TARGET_FILE:${test_target}>
    )
endforeach()
