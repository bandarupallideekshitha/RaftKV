
#ifndef RAFT_STORAGE_H
#define RAFT_STORAGE_H

#include <cstdint>
#include <string>
#include <vector>

#include "raft/log_entry.h"

// Represents the Raft information that must survive a restart.
struct PersistentRaftState {
    std::uint64_t currentTerm = 0;
    int votedFor = -1;

    // Highest log index known to be committed.
    std::uint64_t commitIndex = 0;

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
