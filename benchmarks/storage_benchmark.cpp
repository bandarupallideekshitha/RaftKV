
#include <iostream>
#include <string>
#include <chrono>

#include "storage/key_value_store.h"

int main() {
    KeyValueStore database;

    const int numberOfRecords = 10000;

    std::cout << "===== RaftKV Storage Benchmark =====\n\n";

    // Measure insertion time.
    auto insertStart = std::chrono::high_resolution_clock::now();

    for (int i = 0; i < numberOfRecords; i++) {
        std::string key = "key" + std::to_string(i);
        std::string value = "value" + std::to_string(i);

        database.put(key, value);
    }

    auto insertEnd = std::chrono::high_resolution_clock::now();

    auto insertTime =
        std::chrono::duration<double, std::milli>(
            insertEnd - insertStart
        ).count();

    std::cout << "Records inserted: " << numberOfRecords << "\n";
    std::cout << "Insertion time: " << insertTime << " ms\n\n";

    // Measure retrieval time.
    std::string retrievedValue;

    auto getStart = std::chrono::high_resolution_clock::now();

    for (int i = 0; i < numberOfRecords; i++) {
        std::string key = "key" + std::to_string(i);

        database.get(key, retrievedValue);
    }

    auto getEnd = std::chrono::high_resolution_clock::now();

    auto getTime =
        std::chrono::duration<double, std::milli>(
            getEnd - getStart
        ).count();

    std::cout << "Records retrieved: " << numberOfRecords << "\n";
    std::cout << "Retrieval time: " << getTime << " ms\n\n";

    // Measure deletion time.
    auto deleteStart = std::chrono::high_resolution_clock::now();

    for (int i = 0; i < numberOfRecords; i++) {
        std::string key = "key" + std::to_string(i);

        database.remove(key);
    }

    auto deleteEnd = std::chrono::high_resolution_clock::now();

    auto deleteTime =
        std::chrono::duration<double, std::milli>(
            deleteEnd - deleteStart
        ).count();

    std::cout << "Records deleted: " << numberOfRecords << "\n";
    std::cout << "Deletion time: " << deleteTime << " ms\n";

    std::cout << "\n===== Benchmark Completed =====\n";

    return 0;
}
