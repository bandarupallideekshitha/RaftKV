#ifndef RAFT_STORAGE_H
#define RAFT_STORAGE_H

#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "raft/log_entry.h"

// State-machine snapshot at a particular Raft log position.
struct RaftSnapshot {

    // Last log entry included in this snapshot.
    std::uint64_t lastIncludedIndex = 0;
    std::uint64_t lastIncludedTerm = 0;

    // Complete key-value state at the snapshot boundary.
    std::unordered_map<std::string, std::string> keyValues;

    // Committed client requests retained for deduplication.
    std::vector<LogEntry> deduplicationEntries;
};

// Represents all Raft information that must survive a restart.
struct PersistentRaftState {

    std::uint64_t currentTerm = 0;
    int votedFor = -1;

    // Highest log index known to be committed.
    std::uint64_t commitIndex = 0;

    // Snapshot containing the compacted portion of the log.
    RaftSnapshot snapshot;

    // Log entries following snapshot.lastIncludedIndex.
    std::vector<LogEntry> logEntries;
};

// Handles saving and loading persistent Raft information.
class RaftStorage {

private:
    std::string filename;

public:
    explicit RaftStorage(const std::string& file);

    // Save Raft state to disk.
    bool save(const PersistentRaftState& state) const;

    // Load Raft state from disk.
    bool load(PersistentRaftState& state) const;
};

#endif
