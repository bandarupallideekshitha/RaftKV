

#include "raft/raft_node.h"

RaftNode::RaftNode(int id)
    : nodeId(id),
      state(NodeState::FOLLOWER),
      currentTerm(0),
      votedFor(-1),
      lastLogIndex(0),
      lastLogTerm(0) {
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

std::uint64_t RaftNode::getLastLogIndex() const {
    return lastLogIndex;
}

std::uint64_t RaftNode::getLastLogTerm() const {
    return lastLogTerm;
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

void RaftNode::updateLogInfo(
    std::uint64_t index,
    std::uint64_t term
) {
    lastLogIndex = index;
    lastLogTerm = term;
}

bool RaftNode::requestVote(
    int candidateId,
    std::uint64_t term,
    std::uint64_t candidateLastLogIndex,
    std::uint64_t candidateLastLogTerm
) {
    // Reject outdated election terms.
    if (term < currentTerm) {
        return false;
    }

    // Update term when a newer request arrives.
    if (term > currentTerm) {
        becomeFollower(term);
    }

    // Check whether the candidate's log is up-to-date.
    bool candidateLogIsUpToDate = false;

    if (candidateLastLogTerm > lastLogTerm) {
        candidateLogIsUpToDate = true;
    }
    else if (candidateLastLogTerm == lastLogTerm &&
             candidateLastLogIndex >= lastLogIndex) {
        candidateLogIsUpToDate = true;
    }

    // Reject candidates with outdated logs.
    if (!candidateLogIsUpToDate) {
        return false;
    }

    // Grant a vote if no vote has been given
    // or the vote was already given to this candidate.
    if (votedFor == -1 || votedFor == candidateId) {
        votedFor = candidateId;
        state = NodeState::FOLLOWER;
        return true;
    }

    return false;
}
