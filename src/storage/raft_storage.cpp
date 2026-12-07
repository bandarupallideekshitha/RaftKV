
#include "storage/raft_storage.h"

#include <filesystem>
#include <fstream>
#include <iomanip>
#include <limits>
#include <system_error>
#include <utility>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif

#include <windows.h>

// Prevent Windows DELETE macro conflict.
#ifdef DELETE
#undef DELETE
#endif

#endif

namespace {

// Validate persistent Raft state before saving or loading.
bool isValidState(const PersistentRaftState& state) {

    if (state.votedFor < -1) {
        return false;
    }

    // The committed index cannot exceed the available log.
    if (state.commitIndex >
        static_cast<std::uint64_t>(state.logEntries.size())) {
        return false;
    }

    std::uint64_t expectedIndex = 1;
    std::uint64_t previousTerm = 0;

    for (const LogEntry& entry : state.logEntries) {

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

        if (entry.index != expectedIndex ||
            entry.term > state.currentTerm ||
            entry.term < previousTerm ||
            !validOperation ||
            !validClientMetadata ||
            !validNoopMetadata ||
            entry.clientId.size() > 1024 * 1024) {
            return false;
        }

        if (expectedIndex ==
            std::numeric_limits<std::uint64_t>::max()) {
            return false;
        }

        expectedIndex++;
        previousTerm = entry.term;
    }

    return true;
}

} // namespace

// Store the filename used for persistent Raft state.
RaftStorage::RaftStorage(const std::string& file)
    : filename(file) {
}

// Save Raft state to disk.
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

    // Step 1: Write to a temporary file.
    std::ofstream file(
        temporaryPath,
        std::ios::out | std::ios::trunc | std::ios::binary
    );

    if (!file.is_open()) {
        return false;
    }

    // Step 2: Write version 2 file format and metadata.
    file << "RAFTKV_STATE 3\n";

    file << state.currentTerm << " "
         << state.votedFor << " "
         << state.commitIndex << " "
         << state.logEntries.size() << "\n";

    // Step 3: Write all log entries.
    for (const LogEntry& entry : state.logEntries) {

        const char* operation =
            entry.operation == LogOperation::PUT
                ? "PUT"
                : entry.operation == LogOperation::DELETE
                    ? "DELETE"
                    : "NOOP";

        file << entry.index << " "
             << entry.term << " "
             << operation << " "
             << std::quoted(entry.key) << " "
             << std::quoted(entry.value) << " "
             << std::quoted(entry.clientId) << " "
             << entry.requestId << "\n";
    }

    // Step 4: Verify writing.
    file.flush();

    if (!file) {
        file.close();

        std::error_code cleanupError;

        std::filesystem::remove(
            temporaryPath,
            cleanupError
        );

        return false;
    }

    file.close();

    if (file.fail()) {

        std::error_code cleanupError;

        std::filesystem::remove(
            temporaryPath,
            cleanupError
        );

        return false;
    }

    // Step 5: Replace the previous state file.
#ifdef _WIN32

    bool replaced = MoveFileExW(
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

    bool replaced = !renameError;

#endif

    // Step 6: Clean up if replacement fails.
    if (!replaced) {

        std::error_code cleanupError;

        std::filesystem::remove(
            temporaryPath,
            cleanupError
        );

        return false;
    }

    return true;
}

// Load Raft state from disk.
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

    // Step 1: Read file header.
    if (!(file >> magic >> version)) {
        return false;
    }

    if (magic != "RAFTKV_STATE" ||
        (version != 1 && version != 2 && version != 3)) {
        return false;
    }

    // Step 2: Read metadata.
    if (!(file >> loadedState.currentTerm
              >> loadedState.votedFor)) {
        return false;
    }

    if (version == 1) {

        // Version 1 did not store commitIndex.
        loadedState.commitIndex = 0;

        if (!(file >> entryCount)) {
            return false;
        }

    } else {

        // Version 2 stores commitIndex.
        if (!(file >> loadedState.commitIndex
                  >> entryCount)) {
            return false;
        }
    }

    if (loadedState.votedFor < -1 ||
        entryCount >
            std::numeric_limits<std::size_t>::max()) {
        return false;
    }

    // Step 3: Reserve space for log entries.
    loadedState.logEntries.reserve(
        static_cast<std::size_t>(entryCount)
    );

    // Step 4: Read every log entry.
    for (std::uint64_t i = 0; i < entryCount; i++) {

        LogEntry entry{};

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

        loadedState.logEntries.push_back(entry);
    }

    // Step 5: Reject unexpected extra data.
    file >> std::ws;

    if (!file.eof() || file.bad()) {
        return false;
    }

    // Step 6: Validate recovered state.
    if (!isValidState(loadedState)) {
        return false;
    }

    // Step 7: Update caller state only after
    // successful loading and validation.
    state = std::move(loadedState);

    return true;
}
