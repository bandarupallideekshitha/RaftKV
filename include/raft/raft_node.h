

#ifndef RAFT_NODE_H
#define RAFT_NODE_H

#include <cstdint>

enum class NodeState {
    FOLLOWER,
    CANDIDATE,
    LEADER
};

class RaftNode {
private:
    int nodeId;

    NodeState state;

    std::uint64_t currentTerm;

    int votedFor;

public:
    // Constructor
    explicit RaftNode(int id);

    // Get node information
    int getNodeId() const;

    NodeState getState() const;

    std::uint64_t getCurrentTerm() const;

    int getVotedFor() const;

    // Change node state
    void becomeFollower(std::uint64_t term);

    void becomeCandidate();

    void becomeLeader();

    // Raft voting
    bool requestVote(int candidateId, std::uint64_t term);
};

#endif
