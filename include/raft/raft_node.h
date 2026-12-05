

#ifndef RAFT_NODE_H
#define RAFT_NODE_H

#include <cstdint>
#include <vector>

#include "raft/log_entry.h"
#include "network/raft_message.h"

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

    // Latest log entry information.
    std::uint64_t lastLogIndex;
    std::uint64_t lastLogTerm;

    // Highest log index known to be committed.
    std::uint64_t commitIndex;

    // Actual Raft log entries.
    std::vector<LogEntry> logEntries;

public:
    explicit RaftNode(int id);

    int getNodeId() const;
    NodeState getState() const;
    std::uint64_t getCurrentTerm() const;
    int getVotedFor() const;

    std::uint64_t getLastLogIndex() const;
    std::uint64_t getLastLogTerm() const;
    std::uint64_t getCommitIndex() const;

    const std::vector<LogEntry>& getLogEntries() const;

    bool appendLogEntry(const LogEntry& entry);

    // Advance commit index without moving it backwards.
    // A node cannot commit beyond its last log entry.
    void advanceCommitIndex(std::uint64_t index) {
        if (index > commitIndex && index <= lastLogIndex) {
            commitIndex = index;
        }
    }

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
