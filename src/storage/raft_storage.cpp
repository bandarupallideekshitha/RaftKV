#include "storage/raft_storage.h"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <limits>
#include <set>
#include <string>
#include <system_error>
#include <utility>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>

#ifdef DELETE
#undef DELETE
#endif
#endif

namespace {

constexpr std::uint64_t MAX_PERSISTED_ITEMS = 1000000;
constexpr std::size_t MAX_PERSISTED_STRING_SIZE = 16 * 1024 * 1024;

// Convert an operation to its storage representation.
const char* operationToString(LogOperation operation) {

    switch (operation) {
        case LogOperation::PUT:
            return "PUT";

        case LogOperation::DELETE:
            return "DELETE";

        case LogOperation::NOOP:
            return "NOOP";
    }

    return nullptr;
}

// Write one complete log entry.
bool writeLogEntry(
    std::ostream& file,
    const LogEntry& entry
) {

    const char* operation =
        operationToString(entry.operation);

    if (operation == nullptr) {
        return false;
    }

    file << entry.index << " "
         << entry.term << " "
         << operation << " "
         << std::quoted(entry.key) << " "
         << std::quoted(entry.value) << " "
         << std::quoted(entry.clientId) << " "
         << entry.requestId << "\n";

    return static_cast<bool>(file);
}

// Read one complete log entry.
bool readLogEntry(
    std::istream& file,
    LogEntry& entry,
    int version
) {

    std::string operation;

    if (!(file >> entry.index
               >> entry.term
               >> operation
               >> std::quoted(entry.key)
               >> std::quoted(entry.value))) {
        return false;
    }

    if (version >= 3) {

        if (!(file >> std::quoted(entry.clientId)
                   >> entry.requestId)) {
            return false;
        }
    }

    if (operation == "PUT") {
        entry.operation = LogOperation::PUT;
    } else if (operation == "DELETE") {
        entry.operation = LogOperation::DELETE;
    } else if (operation == "NOOP") {
        entry.operation = LogOperation::NOOP;
    } else {
        return false;
    }

    return true;
}

// Validate an individual log entry.
bool isValidLogEntry(
    const LogEntry& entry,
    std::uint64_t currentTerm,
    std::uint64_t previousTerm
) {

    const bool validOperation =
        ((entry.operation == LogOperation::PUT ||
          entry.operation == LogOperation::DELETE) &&
         !entry.key.empty()) ||
        (entry.operation == LogOperation::NOOP &&
         entry.key.empty() &&
         entry.value.empty());

    const bool validClientMetadata =
        (entry.clientId.empty() && entry.requestId == 0) ||
        (!entry.clientId.empty() && entry.requestId > 0);

    const bool validNoopMetadata =
        entry.operation != LogOperation::NOOP ||
        (entry.clientId.empty() && entry.requestId == 0);

    return entry.term <= currentTerm &&
           entry.term >= previousTerm &&
           validOperation &&
           validClientMetadata &&
           validNoopMetadata &&
           entry.key.size() <= MAX_PERSISTED_STRING_SIZE &&
           entry.value.size() <= MAX_PERSISTED_STRING_SIZE &&
           entry.clientId.size() <= MAX_PERSISTED_STRING_SIZE;
}

// Validate the complete persistent state.
bool isValidState(const PersistentRaftState& state) {

    if (state.votedFor < -1) {
        return false;
    }

    const RaftSnapshot& snapshot = state.snapshot;

    if (snapshot.lastIncludedIndex == 0) {

        if (snapshot.lastIncludedTerm != 0 ||
            !snapshot.keyValues.empty() ||
            !snapshot.deduplicationEntries.empty()) {
            return false;
        }

    } else {

        if (snapshot.lastIncludedTerm == 0 ||
            snapshot.lastIncludedTerm > state.currentTerm) {
            return false;
        }
    }

    if (state.commitIndex < snapshot.lastIncludedIndex) {
        return false;
    }

    if (snapshot.keyValues.size() > MAX_PERSISTED_ITEMS ||
        snapshot.deduplicationEntries.size() > MAX_PERSISTED_ITEMS ||
        state.logEntries.size() > MAX_PERSISTED_ITEMS) {
        return false;
    }

    // Validate snapshot key-value records.
    for (const auto& item : snapshot.keyValues) {

        if (item.first.empty() ||
            item.first.size() > MAX_PERSISTED_STRING_SIZE ||
            item.second.size() > MAX_PERSISTED_STRING_SIZE) {
            return false;
        }
    }

    // Validate deduplication records.
    std::uint64_t previousDedupIndex = 0;
    std::uint64_t previousDedupTerm = 0;

    std::set<std::pair<std::string, std::uint64_t>> requestIds;

    for (const LogEntry& entry :
         snapshot.deduplicationEntries) {

        if (entry.index == 0 ||
            entry.index <= previousDedupIndex ||
            entry.index > snapshot.lastIncludedIndex ||
            entry.term > snapshot.lastIncludedTerm ||
            entry.term < previousDedupTerm ||
            !isValidLogEntry(entry, snapshot.lastIncludedTerm,
                             previousDedupTerm) ||
            entry.operation == LogOperation::NOOP ||
            entry.clientId.empty() ||
            entry.requestId == 0) {
            return false;
        }

        if (!requestIds.emplace(
                entry.clientId,
                entry.requestId
            ).second) {
            return false;
        }

        previousDedupIndex = entry.index;
        previousDedupTerm = entry.term;
    }

    // Validate the remaining log using absolute indexes.
    if (snapshot.lastIncludedIndex ==
        std::numeric_limits<std::uint64_t>::max()) {

        if (!state.logEntries.empty()) {
            return false;
        }

        return state.commitIndex == snapshot.lastIncludedIndex;
    }

    std::uint64_t expectedIndex =
        snapshot.lastIncludedIndex + 1;

    std::uint64_t previousTerm =
        snapshot.lastIncludedTerm;

    for (const LogEntry& entry : state.logEntries) {

        if (entry.index != expectedIndex ||
            !isValidLogEntry(
                entry,
                state.currentTerm,
                previousTerm
            )) {
            return false;
        }

        if (expectedIndex ==
            std::numeric_limits<std::uint64_t>::max()) {
            return false;
        }

        expectedIndex++;
        previousTerm = entry.term;
    }

    const std::uint64_t lastLogIndex =
        expectedIndex - 1;

    return state.commitIndex <= lastLogIndex;
}

} // namespace

RaftStorage::RaftStorage(const std::string& file)
    : filename(file) {
}

// Save persistent Raft state using storage format version 4.
bool RaftStorage::save(
    const PersistentRaftState& state
) const {

    if (filename.empty() || !isValidState(state)) {
        return false;
    }

    std::filesystem::path destinationPath(filename);

    std::filesystem::path temporaryPath =
        destinationPath;

    temporaryPath += ".tmp";

    std::ofstream file(
        temporaryPath,
        std::ios::out | std::ios::trunc | std::ios::binary
    );

    if (!file.is_open()) {
        return false;
    }

    const RaftSnapshot& snapshot = state.snapshot;

    // Header and Raft metadata.
    file << "RAFTKV_STATE 4\n";

    file << state.currentTerm << " "
         << state.votedFor << " "
         << state.commitIndex << " "
         << snapshot.lastIncludedIndex << " "
         << snapshot.lastIncludedTerm << " "
         << snapshot.keyValues.size() << " "
         << snapshot.deduplicationEntries.size() << " "
         << state.logEntries.size() << "\n";

    // Snapshot key-value records.
    for (const auto& item : snapshot.keyValues) {

        file << std::quoted(item.first) << " "
             << std::quoted(item.second) << "\n";
    }

    // Deduplication records from compacted log entries.
    for (const LogEntry& entry :
         snapshot.deduplicationEntries) {

        if (!writeLogEntry(file, entry)) {
            file.close();

            std::error_code error;
            std::filesystem::remove(temporaryPath, error);

            return false;
        }
    }

    // Remaining log entries.
    for (const LogEntry& entry : state.logEntries) {

        if (!writeLogEntry(file, entry)) {
            file.close();

            std::error_code error;
            std::filesystem::remove(temporaryPath, error);

            return false;
        }
    }

    file.flush();

    if (!file) {
        file.close();

        std::error_code error;
        std::filesystem::remove(temporaryPath, error);

        return false;
    }

    file.close();

    if (file.fail()) {

        std::error_code error;
        std::filesystem::remove(temporaryPath, error);

        return false;
    }

    // Atomically replace the previous state file.
#ifdef _WIN32

    const bool replaced = MoveFileExW(
        temporaryPath.c_str(),
        destinationPath.c_str(),
        MOVEFILE_REPLACE_EXISTING |
        MOVEFILE_WRITE_THROUGH
    ) != 0;

#else

    std::error_code renameError;

    std::filesystem::rename(
        temporaryPath,
        destinationPath,
        renameError
    );

    const bool replaced = !renameError;

#endif

    if (!replaced) {

        std::error_code error;
        std::filesystem::remove(temporaryPath, error);

        return false;
    }

    return true;
}

// Load storage formats 1, 2, 3 and 4.
bool RaftStorage::load(
    PersistentRaftState& state
) const {

    if (filename.empty()) {
        return false;
    }

    std::ifstream file(
        filename,
        std::ios::in | std::ios::binary
    );

    if (!file.is_open()) {
        return false;
    }

    std::string magic;
    int version = 0;

    PersistentRaftState loadedState;

    std::uint64_t entryCount = 0;
    std::uint64_t keyValueCount = 0;
    std::uint64_t deduplicationCount = 0;

    if (!(file >> magic >> version)) {
        return false;
    }

    if (magic != "RAFTKV_STATE" ||
        version < 1 ||
        version > 4) {
        return false;
    }

    if (!(file >> loadedState.currentTerm
               >> loadedState.votedFor)) {
        return false;
    }

    if (version == 1) {

        loadedState.commitIndex = 0;

        if (!(file >> entryCount)) {
            return false;
        }

    } else if (version <= 3) {

        if (!(file >> loadedState.commitIndex
                   >> entryCount)) {
            return false;
        }

    } else {

        RaftSnapshot& snapshot = loadedState.snapshot;

        if (!(file >> loadedState.commitIndex
                   >> snapshot.lastIncludedIndex
                   >> snapshot.lastIncludedTerm
                   >> keyValueCount
                   >> deduplicationCount
                   >> entryCount)) {
            return false;
        }
    }

    if (loadedState.votedFor < -1 ||
        entryCount > MAX_PERSISTED_ITEMS ||
        keyValueCount > MAX_PERSISTED_ITEMS ||
        deduplicationCount > MAX_PERSISTED_ITEMS) {
        return false;
    }

    // Read snapshot key-value records.
    if (version == 4) {

        RaftSnapshot& snapshot = loadedState.snapshot;

        for (std::uint64_t i = 0; i < keyValueCount; i++) {

            std::string key;
            std::string value;

            if (!(file >> std::quoted(key)
                       >> std::quoted(value))) {
                return false;
            }

            if (key.empty() ||
                key.size() > MAX_PERSISTED_STRING_SIZE ||
                value.size() > MAX_PERSISTED_STRING_SIZE ||
                !snapshot.keyValues.emplace(
                    std::move(key),
                    std::move(value)
                ).second) {
                return false;
            }
        }

        // Read compacted client-request records.
        snapshot.deduplicationEntries.reserve(
            static_cast<std::size_t>(deduplicationCount)
        );

        for (std::uint64_t i = 0;
             i < deduplicationCount;
             i++) {

            LogEntry entry{};

            if (!readLogEntry(file, entry, version)) {
                return false;
            }

            snapshot.deduplicationEntries.push_back(
                std::move(entry)
            );
        }
    }

    // Read remaining log entries.
    loadedState.logEntries.reserve(
        static_cast<std::size_t>(entryCount)
    );

    for (std::uint64_t i = 0; i < entryCount; i++) {

        LogEntry entry{};

        if (!readLogEntry(file, entry, version)) {
            return false;
        }

        loadedState.logEntries.push_back(
            std::move(entry)
        );
    }

    // Reject unexpected trailing data.
    file >> std::ws;

    if (!file.eof() || file.bad()) {
        return false;
    }

    // Validate everything before changing caller state.
    if (!isValidState(loadedState)) {
        return false;
    }

    state = std::move(loadedState);

    return true;
}
