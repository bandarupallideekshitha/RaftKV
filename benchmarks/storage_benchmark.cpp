
#include <iostream>
#include <string>
#include <chrono>
#include <cstdio>

#include "storage/key_value_store.h"

void runBenchmark(int numberOfRecords) {
    KeyValueStore database;
    std::string retrievedValue;

    std::string filename =
        "benchmark_" + std::to_string(numberOfRecords) + ".txt";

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

    // Deletion is measured on a separate database.
    KeyValueStore deleteDatabase;

    for (int i = 0; i < numberOfRecords; i++) {
        std::string key = "key" + std::to_string(i);
        std::string value = "value" + std::to_string(i);

        if (!deleteDatabase.put(key, value)) {
            deleteSuccess = false;
            break;
        }
    }

    if (deleteSuccess) {
        for (int i = 0; i < numberOfRecords; i++) {
            std::string key = "key" + std::to_string(i);

            if (!deleteDatabase.remove(key)) {
                deleteSuccess = false;
                break;
            }
        }
    }

    auto deleteEnd = std::chrono::steady_clock::now();

    double deleteTime =
        std::chrono::duration<double, std::milli>(
            deleteEnd - deleteStart
        ).count();

    // Measure saving to disk.
    auto saveStart = std::chrono::steady_clock::now();

    bool saveSuccess = database.saveToFile(filename);

    auto saveEnd = std::chrono::steady_clock::now();

    double saveTime =
        std::chrono::duration<double, std::milli>(
            saveEnd - saveStart
        ).count();

    // Measure loading from disk.
    KeyValueStore recoveredDatabase;

    auto loadStart = std::chrono::steady_clock::now();

    bool loadSuccess =
        saveSuccess &&
        recoveredDatabase.loadFromFile(filename);

    auto loadEnd = std::chrono::steady_clock::now();

    double loadTime =
        std::chrono::duration<double, std::milli>(
            loadEnd - loadStart
        ).count();

    // Verify recovered records.
    bool recoveryVerified = loadSuccess;

    for (int i = 0; recoveryVerified && i < numberOfRecords; i++) {
        std::string key = "key" + std::to_string(i);
        std::string expectedValue = "value" + std::to_string(i);

        if (!recoveredDatabase.get(key, retrievedValue) ||
            retrievedValue != expectedValue) {
            recoveryVerified = false;
        }
    }

    // Display results.
    std::cout << "Insertion: " << insertTime << " ms"
              << " | " << (insertSuccess ? "PASS" : "FAIL") << "\n";

    std::cout << "Retrieval: " << getTime << " ms"
              << " | " << (getSuccess ? "PASS" : "FAIL") << "\n";

    std::cout << "Deletion:  " << deleteTime << " ms"
              << " | " << (deleteSuccess ? "PASS" : "FAIL") << "\n";

    std::cout << "Disk save: " << saveTime << " ms"
              << " | " << (saveSuccess ? "PASS" : "FAIL") << "\n";

    std::cout << "Disk load: " << loadTime << " ms"
              << " | " << (recoveryVerified ? "PASS" : "FAIL") << "\n";

    // Remove the benchmark database file.
    std::remove(filename.c_str());
}

int main() {
    std::cout << "===== RaftKV Storage Performance Benchmark =====\n";

    runBenchmark(1000);
    runBenchmark(10000);
    runBenchmark(100000);

    std::cout << "\n===== Benchmark Completed =====\n";

    return 0;
}
