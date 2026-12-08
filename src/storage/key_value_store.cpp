


#include "storage/key_value_store.h"

#include <fstream>
#include <iomanip>
#include <iostream>
#include <unordered_map>
#include <filesystem>
#include <system_error>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

bool KeyValueStore::put(const std::string& key, const std::string& value) {
    if (key.empty()) {
        return false;
    }

    data[key] = value;
    return true;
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

// Export the current state-machine contents.
const std::unordered_map<std::string, std::string>&
KeyValueStore::getAll() const {
    return data;
}

// Replace all state-machine contents with snapshot data.
bool KeyValueStore::replaceAll(
    const std::unordered_map<std::string, std::string>& newData
) {
    for (const auto& entry : newData) {
        if (entry.first.empty()) {
            return false;
        }
    }

    data = newData;
    return true;
}
// Save using a temporary file and replace the old file.
bool KeyValueStore::saveToFile(const std::string& filename) {
    std::filesystem::path destinationPath(filename);
    std::filesystem::path temporaryPath = destinationPath;

    temporaryPath += ".tmp";

    // Step 1: Write data into a temporary file.
    std::ofstream file(
        temporaryPath,
        std::ios::out | std::ios::trunc | std::ios::binary
    );

    if (!file.is_open()) {
        return false;
    }

    for (const auto& entry : data) {
        file << std::quoted(entry.first) << " "
             << std::quoted(entry.second) << "\n";
    }

    // Step 2: Verify that writing succeeded.
    file.flush();

    if (!file) {
        file.close();

        std::error_code cleanupError;
        std::filesystem::remove(temporaryPath, cleanupError);

        return false;
    }

    file.close();

    if (file.fail()) {
        std::error_code cleanupError;
        std::filesystem::remove(temporaryPath, cleanupError);

        return false;
    }

    // Step 3: Replace the destination file.
#ifdef _WIN32

    bool replaced = MoveFileExW(
        temporaryPath.c_str(),
        destinationPath.c_str(),
        MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH
    ) != 0;

#else

    std::error_code renameError;

    std::filesystem::rename(
        temporaryPath,
        destinationPath,
        renameError
    );

    bool replaced = !renameError;

#endif

    // Step 4: Clean up if replacement failed.
    if (!replaced) {
        std::error_code cleanupError;
        std::filesystem::remove(temporaryPath, cleanupError);

        return false;
    }

    return true;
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

        if (key.empty()) {
            std::cout << "Empty key detected!\n";
            return false;
        }

        if (loadedData.find(key) != loadedData.end()) {
            std::cout << "Duplicate key detected: " << key << "\n";
            return false;
        }

        loadedData[key] = value;
    }

    if (file.bad()) {
        return false;
    }

    // Update existing data only after successful loading.
    data.swap(loadedData);

    return true;
}
