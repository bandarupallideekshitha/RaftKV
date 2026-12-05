

#include <iostream>
#include <string>
#include <fstream>
#include <cstdio>
#include <filesystem>
#include <system_error>

#include "storage/key_value_store.h"

int main() {
    KeyValueStore database;
    std::string value;

    int passed = 0;
    int failed = 0;

    std::cout << "===== RaftKV Storage Tests =====\n\n";

    // Test 1: Insert a valid key.
    if (database.put("name", "RaftKV")) {
        std::cout << "[PASS] Insert valid key\n";
        passed++;
    } else {
        std::cout << "[FAIL] Insert valid key\n";
        failed++;
    }

    // Test 2: Reject an empty key.
    if (!database.put("", "Invalid Data")) {
        std::cout << "[PASS] Reject empty key\n";
        passed++;
    } else {
        std::cout << "[FAIL] Reject empty key\n";
        failed++;
    }

    // Test 3: Retrieve an existing key.
    if (database.get("name", value) && value == "RaftKV") {
        std::cout << "[PASS] Retrieve existing key\n";
        passed++;
    } else {
        std::cout << "[FAIL] Retrieve existing key\n";
        failed++;
    }

    // Test 4: Reject a missing key.
    if (!database.get("unknown", value)) {
        std::cout << "[PASS] Reject missing key\n";
        passed++;
    } else {
        std::cout << "[FAIL] Reject missing key\n";
        failed++;
    }

    // Test 5: Update an existing key.
    if (database.put("name", "RaftKV Database") &&
        database.get("name", value) &&
        value == "RaftKV Database") {
        std::cout << "[PASS] Update existing key\n";
        passed++;
    } else {
        std::cout << "[FAIL] Update existing key\n";
        failed++;
    }

    // Test 6: Delete an existing key.
    if (database.remove("name")) {
        std::cout << "[PASS] Delete existing key\n";
        passed++;
    } else {
        std::cout << "[FAIL] Delete existing key\n";
        failed++;
    }

    // Test 7: Reject deletion of a missing key.
    if (!database.remove("name")) {
        std::cout << "[PASS] Reject deletion of missing key\n";
        passed++;
    } else {
        std::cout << "[FAIL] Reject deletion of missing key\n";
        failed++;
    }

    // Test 8: Save and load multiple records.
    const std::string validFile = "storage_test_data.txt";

    KeyValueStore originalDatabase;
    originalDatabase.put("college", "B V Raju Institute of Technology");
    originalDatabase.put("message", "Hello RaftKV Database");

    KeyValueStore recoveredDatabase;

    if (originalDatabase.saveToFile(validFile) &&
        recoveredDatabase.loadFromFile(validFile) &&
        recoveredDatabase.get("college", value) &&
        value == "B V Raju Institute of Technology" &&
        recoveredDatabase.get("message", value) &&
        value == "Hello RaftKV Database") {
        std::cout << "[PASS] Save and load multiple records\n";
        passed++;
    } else {
        std::cout << "[FAIL] Save and load multiple records\n";
        failed++;
    }

    std::remove(validFile.c_str());

    // Test 9: Reject a missing database file.
    if (!recoveredDatabase.loadFromFile("missing_test_database.txt")) {
        std::cout << "[PASS] Reject missing database file\n";
        passed++;
    } else {
        std::cout << "[FAIL] Reject missing database file\n";
        failed++;
    }

    // Test 10: Reject a corrupted file with duplicate keys.
    const std::string corruptFile = "corrupt_test_data.txt";

    bool corruptFileCreated = false;

    {
        std::ofstream file(corruptFile);

        if (file.is_open()) {
            file << "\"college\" \"BVRIT\"\n";
            file << "\"college\" \"Duplicate College\"\n";
            corruptFileCreated = !file.fail();
        }
    }

    if (corruptFileCreated &&
        !recoveredDatabase.loadFromFile(corruptFile)) {
        std::cout << "[PASS] Reject corrupted database file\n";
        passed++;
    } else {
        std::cout << "[FAIL] Reject corrupted database file\n";
        failed++;
    }

    // Test 11: Preserve existing data after failed loading.
    KeyValueStore safeDatabase;
    safeDatabase.put("name", "RaftKV");

    if (corruptFileCreated &&
        !safeDatabase.loadFromFile(corruptFile) &&
        safeDatabase.get("name", value) &&
        value == "RaftKV") {
        std::cout << "[PASS] Preserve data after failed loading\n";
        passed++;
    } else {
        std::cout << "[FAIL] Preserve data after failed loading\n";
        failed++;
    }

    // Test 12: Save new data over an existing database file.
    const std::string updateFile = "update_test_data.txt";

    KeyValueStore updateDatabase;
    KeyValueStore verifyDatabase;

    bool firstSave = updateDatabase.put("version", "old") &&
                     updateDatabase.saveToFile(updateFile);

    bool secondSave = updateDatabase.put("version", "new") &&
                      updateDatabase.saveToFile(updateFile);

    bool updatedValueCorrect = verifyDatabase.loadFromFile(updateFile) &&
                               verifyDatabase.get("version", value) &&
                               value == "new";

    // Diagnostic output to identify the failing operation.
    std::cout << "\nTest 12 Diagnostics:\n";
    std::cout << "First save: "
              << (firstSave ? "SUCCESS" : "FAILED") << "\n";

    std::cout << "Second save: "
              << (secondSave ? "SUCCESS" : "FAILED") << "\n";

    std::cout << "Updated value verification: "
              << (updatedValueCorrect ? "SUCCESS" : "FAILED") << "\n\n";

    if (firstSave && secondSave && updatedValueCorrect) {
        std::cout << "[PASS] Save new data over existing database\n";
        passed++;
    } else {
        std::cout << "[FAIL] Save new data over existing database\n";
        failed++;
    }

    // Test 13: Preserve existing database when saving fails.
    const std::string safeFile = "safe_test_data.txt";
    const std::string blockedPath = safeFile + ".tmp";

    KeyValueStore safeOriginalDatabase;
    KeyValueStore safeVerificationDatabase;

    // Remove leftovers from an earlier test run.
    std::error_code cleanupError;
    std::filesystem::remove_all(blockedPath, cleanupError);

    // First, save the original database.
    bool initialSave =
        safeOriginalDatabase.put("status", "original") &&
        safeOriginalDatabase.saveToFile(safeFile);

    // Create a directory where the temporary file should be.
    std::error_code directoryError;

    bool directoryCreated =
        initialSave &&
        std::filesystem::create_directory(blockedPath, directoryError);

    // Attempt to save updated data.
    bool updatedData =
        directoryCreated &&
        safeOriginalDatabase.put("status", "updated");

    bool failedSave =
        updatedData &&
        !safeOriginalDatabase.saveToFile(safeFile);

    // Verify that the original database is still unchanged.
    bool originalPreserved =
        safeVerificationDatabase.loadFromFile(safeFile) &&
        safeVerificationDatabase.get("status", value) &&
        value == "original";

    if (initialSave && directoryCreated &&
        failedSave && originalPreserved) {
        std::cout << "[PASS] Preserve database after failed saving\n";
        passed++;
    } else {
        std::cout << "[FAIL] Preserve database after failed saving\n";
        failed++;
    }

    // Test 14: Save and load an empty database.
    const std::string emptyFile = "empty_test_data.txt";

    KeyValueStore emptyDatabase;
    KeyValueStore emptyLoadedDatabase;

    bool emptySave = emptyDatabase.saveToFile(emptyFile);

    bool emptyLoad =
        emptySave &&
        emptyLoadedDatabase.loadFromFile(emptyFile);

    std::string emptyValue;

    bool noRecords =
        emptyLoad &&
        !emptyLoadedDatabase.get("missing", emptyValue);

    if (emptySave && emptyLoad && noRecords) {
        std::cout << "[PASS] Save and load empty database\n";
        passed++;
    } else {
        std::cout << "[FAIL] Save and load empty database\n";
        failed++;
    }

    // Remove temporary test files.
    std::remove(validFile.c_str());
    std::remove(corruptFile.c_str());
    std::remove(updateFile.c_str());
    std::filesystem::remove_all(blockedPath, cleanupError);
    std::remove(safeFile.c_str());
    std::remove(emptyFile.c_str());

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << "\n";
    std::cout << "Failed: " << failed << "\n";

    return failed == 0 ? 0 : 1;
}
