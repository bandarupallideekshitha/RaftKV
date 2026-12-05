


#ifndef KEY_VALUE_STORE_H
#define KEY_VALUE_STORE_H

#include <string>
#include <unordered_map>

class KeyValueStore {
private:
    std::unordered_map<std::string, std::string> data;

public:
    void put(const std::string& key, const std::string& value);

    bool get(const std::string& key, std::string& value);

    bool remove(const std::string& key);

    bool saveToFile(const std::string& filename);

    bool loadFromFile(const std::string& filename);
};

#endif

