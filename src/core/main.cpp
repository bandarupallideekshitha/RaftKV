

#include <iostream>

#include "storage/key_value_store.h"

int main() {
    std::cout << "================================\n";
    std::cout << "       Welcome to RaftKV\n";
    std::cout << "  Distributed Key-Value Database\n";
    std::cout << "================================\n";

    KeyValueStore database;

    std::cout << "Storage engine initialized.\n";
    std::cout << "RaftKV is ready for development.\n";

    return 0;
}
