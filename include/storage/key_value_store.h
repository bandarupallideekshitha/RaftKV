


#ifndef KEY_VALUE_STORE_H
#define KEY_VALUE_STORE_H

#include <string>
#include <unordered_map>

class KeyValueStore {
private:
    std::unordered_map<std::string, std::string> data;

public:
    // Insert or update a key-value pair.
    bool put(const std::string& key, const std::string& value);

    // Retrieve a value using its key.
    bool get(const std::string& key, std::string& value);

    // Remove a key-value pair.
    bool remove(const std::string& key);

    // Export the current state-machine contents.
    const std::unordered_map<std::string, std::string>& getAll() const;

    // Replace all state-machine contents with snapshot data.
    bool replaceAll(
        const std::unordered_map<std::string, std::string>& newData
    );
    // Save records using safe file replacement.
    bool saveToFile(const std::string& filename);

    // Load records from a file.
    bool loadFromFile(const std::string& filename);
};

#endif
