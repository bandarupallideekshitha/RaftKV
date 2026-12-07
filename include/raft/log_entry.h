
#ifndef LOG_ENTRY_H
#define LOG_ENTRY_H

#include <cstdint>
#include <string>

// Operations supported by RaftKV.
enum class LogOperation {
    PUT,
    DELETE,
    NOOP
};

// Represents one entry in the Raft log.
struct LogEntry {
    std::uint64_t index;
    std::uint64_t term;
    LogOperation operation;
    std::string key;
    std::string value;
};

#endif
