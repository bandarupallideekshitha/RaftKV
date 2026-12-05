
#include <iostream>
#include <string>

#include "storage/key_value_store.h"

int main() {
    KeyValueStore database;
    std::string value;

    // Insert existing data.
    database.put("name", "RaftKV");
    database.put("language", "C++");

    std::cout << "Original data inserted.\n";

    // Try loading a corrupted database file.
    if (!database.loadFromFile("empty_database.txt")) {
        std::cout << "Database loading failed safely.\n";
    }

    // Check whether original data still exists.
    if (database.get("name", value)) {
        std::cout << "Name: " << value << "\n";
    }

    if (database.get("language", value)) {
        std::cout << "Language: " << value << "\n";
    }

    return 0;
}
