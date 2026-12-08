

#ifndef RAFT_NODE_H
#define RAFT_NODE_H

#include <cstdint>
#include <string>
#include <vector>

#include "raft/log_entry.h"
#include "network/raft_message.h"
#include "storage/key_value_store.h"
#include "storage/raft_storage.h"

enum class NodeState {
    FOLLOWER,
    CANDIDATE,
    LEADER
};

struct VoteResponse {
    std::uint64_t term;
    bool voteGranted;
};

class RaftNode {
private:
    int nodeId;
    NodeState state;
    std::uint64_t currentTerm;
    int votedFor;

    std::uint64_t lastLogIndex;
    std::uint64_t lastLogTerm;

    std::uint64_t commitIndex;
    std::uint64_t lastApplied;

    std::vector<LogEntry> logEntries;

    // Latest installed state-machine snapshot.
    RaftSnapshot snapshot;

    // Each node maintains its own state machine.
    KeyValueStore stateMachine;

    // Persistent storage for this node.
    std::string persistenceFile;
    RaftStorage raftStorage;

    // Save current term, vote and log to disk.
    bool persistState() const;

    // Restore previously saved Raft state.
    void restorePersistentState();

    // Apply entries that are committed but not yet applied.
    void applyCommittedEntries();

public:
    explicit RaftNode(
        int id,
        const std::string& persistenceFile = ""
    );

    int getNodeId() const;
    NodeState getState() const;
    std::uint64_t getCurrentTerm() const;
    int getVotedFor() const;

    std::uint64_t getLastLogIndex() const;
    std::uint64_t getLastLogTerm() const;
    std::uint64_t getCommitIndex() const;
    std::uint64_t getLastApplied() const;

    const std::vector<LogEntry>& getLogEntries() const;

    // Access the latest installed snapshot.
    const RaftSnapshot& getSnapshot() const;

    // Snapshot committed and applied entries, then compact the log.
    bool createSnapshot(std::uint64_t index);
    // Install a received snapshot and compact the covered log prefix.
    bool installSnapshot(const RaftSnapshot& incomingSnapshot);

    // Read a value from this node's state machine.
    bool getValue(
        const std::string& key,
        std::string& value
    );

    bool appendLogEntry(const LogEntry& entry);

    // Advance commit index and apply newly committed entries.
    void advanceCommitIndex(std::uint64_t index);

    void becomeFollower(std::uint64_t term);
    void becomeCandidate();
    void becomeLeader();

    void updateLogInfo(
        std::uint64_t index,
        std::uint64_t term
    );

    VoteResponse requestVote(
        int candidateId,
        std::uint64_t term,
        std::uint64_t candidateLastLogIndex,
        std::uint64_t candidateLastLogTerm
    );

    AppendEntriesResponseMessage handleAppendEntries(
        const AppendEntriesMessage& message
    );
};

#endif
