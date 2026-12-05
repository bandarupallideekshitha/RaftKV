

#include "storage/key_value_store.h"

#include <fstream>
#include <iomanip>
#include <iostream>
#include <unordered_map>

void KeyValueStore::put(const std::string& key, const std::string& value) {
    data[key] = value;
}

bool KeyValueStore::get(const std::string& key, std::string& value) {
    auto it = data.find(key);

    if (it == data.end()) {
        return false;
    }

    value = it->second;
    return true;
}

bool KeyValueStore::remove(const std::string& key) {
    auto it = data.find(key);

    if (it == data.end()) {
        return false;
    }

    data.erase(it);
    return true;
}

bool KeyValueStore::saveToFile(const std::string& filename) {
    std::ofstream file(filename);

    if (!file.is_open()) {
        return false;
    }

    for (const auto& entry : data) {
        file << std::quoted(entry.first) << " "
             << std::quoted(entry.second) << "\n";
    }

    file.close();

    return !file.fail();
}

bool KeyValueStore::loadFromFile(const std::string& filename) {
    std::ifstream file(filename);

    if (!file.is_open()) {
        return false;
    }

    std::unordered_map<std::string, std::string> loadedData;

    std::string key;
    std::string value;

    while (true) {
        file >> std::ws;

        if (file.eof()) {
            break;
        }

        if (!(file >> std::quoted(key))) {
            return false;
        }

        if (!(file >> std::quoted(value))) {
            return false;
        }

        // Reject empty keys.
        if (key.empty()) {
            std::cout << "Empty key detected!\n";
            return false;
        }

        // Reject duplicate keys.
        if (loadedData.find(key) != loadedData.end()) {
            std::cout << "Duplicate key detected: " << key << "\n";
            return false;
        }

        loadedData[key] = value;
    }

    if (file.bad()) {
        return false;
    }

    // Replace existing data only after successful loading.
    data.swap(loadedData);

    return true;
}
