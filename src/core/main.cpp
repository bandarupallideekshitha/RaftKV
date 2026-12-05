
#include <iostream>
#include <string>

#include "storage/key_value_store.h"

int main() {

    KeyValueStore database;
    std::string value;

    if (database.loadFromFile("raftkv_data.txt")) {
        std::cout << "Database recovered after restart!\n";

        if (database.get("name", value)) {
            std::cout << "Name: " << value << "\n";
        }

        if (database.get("language", value)) {
            std::cout << "Language: " << value << "\n";
        }
    } else {
        std::cout << "Recovery failed!\n";
    }

    return 0;
}