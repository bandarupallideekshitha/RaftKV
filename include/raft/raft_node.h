

#ifndef RAFT_NODE_H
#define RAFT_NODE_H

#include <cstdint>
#include <vector>

#include "raft/log_entry.h"
#include "network/raft_message.h"

// Possible states of a Raft node.
enum class NodeState {
    FOLLOWER,
    CANDIDATE,
    LEADER
};

// Response returned when a node receives a vote request.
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

    // Information about the latest log entry.
    std::uint64_t lastLogIndex;

    std::uint64_t lastLogTerm;

    // Stores the actual Raft log entries.
    std::vector<LogEntry> logEntries;

public:
    // Constructor.
    explicit RaftNode(int id);

    // Get node information.
    int getNodeId() const;

    NodeState getState() const;

    std::uint64_t getCurrentTerm() const;

    int getVotedFor() const;

    std::uint64_t getLastLogIndex() const;

    std::uint64_t getLastLogTerm() const;

    // Get all stored log entries.
    const std::vector<LogEntry>& getLogEntries() const;

    // Change node state.
    void becomeFollower(std::uint64_t term);

    void becomeCandidate();

    void becomeLeader();

    // Update log information.
    void updateLogInfo(
        std::uint64_t index,
        std::uint64_t term
    );

    // Process a vote request and return the voting response.
    VoteResponse requestVote(
        int candidateId,
        std::uint64_t term,
        std::uint64_t candidateLastLogIndex,
        std::uint64_t candidateLastLogTerm
    );

    // Process an AppendEntries message or heartbeat.
    AppendEntriesResponseMessage handleAppendEntries(
        const AppendEntriesMessage& message
    );
};

#endif
