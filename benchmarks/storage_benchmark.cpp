
#include <iostream>
#include <string>
#include <chrono>

#include "storage/key_value_store.h"

// Run benchmark for a given number of records.
void runBenchmark(int numberOfRecords) {
    KeyValueStore database;
    std::string retrievedValue;

    std::cout << "\n----------------------------------\n";
    std::cout << "Testing " << numberOfRecords << " records\n";
    std::cout << "----------------------------------\n";

    // Measure insertion.
    auto insertStart = std::chrono::steady_clock::now();

    bool insertSuccess = true;

    for (int i = 0; i < numberOfRecords; i++) {
        std::string key = "key" + std::to_string(i);
        std::string value = "value" + std::to_string(i);

        if (!database.put(key, value)) {
            insertSuccess = false;
            break;
        }
    }

    auto insertEnd = std::chrono::steady_clock::now();

    double insertTime =
        std::chrono::duration<double, std::milli>(
            insertEnd - insertStart
        ).count();

    // Measure retrieval.
    auto getStart = std::chrono::steady_clock::now();

    bool getSuccess = true;

    for (int i = 0; i < numberOfRecords; i++) {
        std::string key = "key" + std::to_string(i);

        if (!database.get(key, retrievedValue) ||
            retrievedValue != "value" + std::to_string(i)) {
            getSuccess = false;
            break;
        }
    }

    auto getEnd = std::chrono::steady_clock::now();

    double getTime =
        std::chrono::duration<double, std::milli>(
            getEnd - getStart
        ).count();

    // Measure deletion.
    auto deleteStart = std::chrono::steady_clock::now();

    bool deleteSuccess = true;

    for (int i = 0; i < numberOfRecords; i++) {
        std::string key = "key" + std::to_string(i);

        if (!database.remove(key)) {
            deleteSuccess = false;
            break;
        }
    }

    auto deleteEnd = std::chrono::steady_clock::now();

    double deleteTime =
        std::chrono::duration<double, std::milli>(
            deleteEnd - deleteStart
        ).count();

    // Display results.
    std::cout << "Insertion: " << insertTime << " ms"
              << " | " << (insertSuccess ? "PASS" : "FAIL") << "\n";

    std::cout << "Retrieval: " << getTime << " ms"
              << " | " << (getSuccess ? "PASS" : "FAIL") << "\n";

    std::cout << "Deletion:  " << deleteTime << " ms"
              << " | " << (deleteSuccess ? "PASS" : "FAIL") << "\n";
}

int main() {
    std::cout << "===== RaftKV Scalability Benchmark =====\n";

    runBenchmark(1000);
    runBenchmark(10000);
    runBenchmark(100000);

    std::cout << "\n===== Benchmark Completed =====\n";

    return 0;
}
