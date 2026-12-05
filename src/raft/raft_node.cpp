

#include "raft/raft_node.h"

RaftNode::RaftNode(int id)
    : nodeId(id),
      state(NodeState::FOLLOWER),
      currentTerm(0),
      votedFor(-1) {
}

int RaftNode::getNodeId() const {
    return nodeId;
}

NodeState RaftNode::getState() const {
    return state;
}

std::uint64_t RaftNode::getCurrentTerm() const {
    return currentTerm;
}

int RaftNode::getVotedFor() const {
    return votedFor;
}

void RaftNode::becomeFollower(std::uint64_t term) {
    if (term > currentTerm) {
        currentTerm = term;
        votedFor = -1;
    }

    state = NodeState::FOLLOWER;
}

void RaftNode::becomeCandidate() {
    state = NodeState::CANDIDATE;
    currentTerm++;
    votedFor = nodeId;
}

void RaftNode::becomeLeader() {
    state = NodeState::LEADER;
}

// Handle an incoming vote request.
bool RaftNode::requestVote(int candidateId, std::uint64_t term) {

    // Rule 1: Reject outdated terms.
    if (term < currentTerm) {
        return false;
    }

    // Rule 2: A newer term makes this node a follower.
    if (term > currentTerm) {
        becomeFollower(term);
    }

    // Rule 3: Grant a vote if we have not voted
    // or have already voted for this candidate.
    if (votedFor == -1 || votedFor == candidateId) {
        votedFor = candidateId;
        state = NodeState::FOLLOWER;
        return true;
    }

    // Rule 4: Reject a second candidate in the same term.
    return false;
}
