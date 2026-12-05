
#include <iostream>
#include <string>

#include "storage/key_value_store.h"

int main() {
    KeyValueStore database;
    std::string value;

    if (database.loadFromFile("empty_database.txt")) {
        std::cout << "Database file opened successfully.\n";

        if (database.get("college", value)) {
            std::cout << "College: " << value << "\n";
        }

        if (database.get("message", value)) {
            std::cout << "Message: " << value << "\n";
        } else {
            std::cout << "Message record not found.\n";
        }
    } else {
        std::cout << "Database loading failed.\n";
    }

    return 0;
}