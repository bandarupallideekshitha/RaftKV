
#include <iostream>
#include <string>

#include "storage/key_value_store.h"

int main() {
    KeyValueStore database;
    const std::string filename = "raftkv_data.txt";
    std::string value;

    database.put("college", "B V Raju Institute of Technology");
    database.put("message", "Hello RaftKV Database");

    if (!database.saveToFile(filename)) {
        std::cerr << "Save failed!\n";
        return 1;
    }

    std::cout << "Data saved.\n";

    KeyValueStore recovered;

    if (!recovered.loadFromFile(filename)) {
        std::cerr << "Load failed!\n";
        return 1;
    }

    std::cout << "Data loaded.\n";

    if (recovered.get("college", value)) {
        std::cout << "College: " << value << "\n";
    }

    if (recovered.get("message", value)) {
        std::cout << "Message: " << value << "\n";
    }

    return 0;
}