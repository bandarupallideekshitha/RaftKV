

#include "storage/key_value_store.h"

#include <fstream>
#include <iomanip>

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
    return true;
}

bool KeyValueStore::loadFromFile(const std::string& filename) {
    std::ifstream file(filename);

    if (!file.is_open()) {
        return false;
    }

    data.clear();

    std::string key;
    std::string value;

    while (file >> std::quoted(key) >> std::quoted(value)) {
        data[key] = value;
    }

    file.close();
    return true;
}
