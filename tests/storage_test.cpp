
#include <iostream>
#include <string>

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

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << "\n";
    std::cout << "Failed: " << failed << "\n";

    return failed == 0 ? 0 : 1;
}
