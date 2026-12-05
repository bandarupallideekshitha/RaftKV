
#include <iostream>
#include <string>

#include "storage/key_value_store.h"

int main() {
    KeyValueStore database;
    std::string value;

    std::cout << "=== RaftKV Storage Validation Test ===\n\n";

    // Test 1: Insert a valid key.
    if (database.put("name", "RaftKV")) {
        std::cout << "Valid key inserted successfully.\n";
    } else {
        std::cout << "Valid key insertion failed.\n";
    }

    // Test 2: Reject an empty key.
    if (database.put("", "Invalid Data")) {
        std::cout << "Empty key was accepted unexpectedly!\n";
    } else {
        std::cout << "Empty key rejected successfully.\n";
    }

    // Test 3: Retrieve the valid key.
    if (database.get("name", value)) {
        std::cout << "Retrieved value: " << value << "\n";
    } else {
        std::cout << "Key not found.\n";
    }

    // Test 4: Update an existing key.
    if (database.put("name", "RaftKV Database")) {
        std::cout << "Existing key updated successfully.\n";
    }

    if (database.get("name", value)) {
        std::cout << "Updated value: " << value << "\n";
    }

    return 0;
}
