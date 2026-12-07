#ifndef LOG_ENTRY_H
#define LOG_ENTRY_H

#include <cstdint>
#include <string>

enum class LogOperation {
    PUT,
    DELETE,
    NOOP
};

struct LogEntry {
    std::uint64_t index;
    std::uint64_t term;
    LogOperation operation;
    std::string key;
    std::string value;

    // Identifies the client request that created this entry.
    std::string clientId;
    std::uint64_t requestId = 0;
};

#endif
