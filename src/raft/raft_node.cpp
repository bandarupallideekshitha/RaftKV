


#include "raft/raft_node.h"

#include <limits>
#include <stdexcept>

RaftNode::RaftNode(int id)
    : nodeId(id),
      state(NodeState::FOLLOWER),
      currentTerm(0),
      votedFor(-1),
      lastLogIndex(0),
      lastLogTerm(0),
      logEntries() {

    if (id <= 0) {
        throw std::invalid_argument("Node ID must be positive.");
    }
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

// Return all stored log entries.
const std::vector<LogEntry>& RaftNode::getLogEntries() const {
    return logEntries;
}

void RaftNode::becomeFollower(std::uint64_t term) {
    if (term > currentTerm) {
        currentTerm = term;
        votedFor = -1;
    }

    state = NodeState::FOLLOWER;
}

void RaftNode::becomeCandidate() {
    if (currentTerm == std::numeric_limits<std::uint64_t>::max()) {
        throw std::overflow_error("Raft term limit reached.");
    }

    state = NodeState::CANDIDATE;
    currentTerm++;
    votedFor = nodeId;
}

void RaftNode::becomeLeader() {
    if (state != NodeState::CANDIDATE) {
        throw std::logic_error(
            "Only a candidate can become a leader."
        );
    }

    state = NodeState::LEADER;
}

void RaftNode::updateLogInfo(
    std::uint64_t index,
    std::uint64_t term
) {
    if (term > currentTerm) {
        throw std::invalid_argument(
            "Log entry term cannot exceed current term."
        );
    }

    lastLogIndex = index;
    lastLogTerm = term;
}

VoteResponse RaftNode::requestVote(
    int candidateId,
    std::uint64_t term,
    std::uint64_t candidateLastLogIndex,
    std::uint64_t candidateLastLogTerm
) {
    // Reject invalid candidate IDs.
    if (candidateId <= 0) {
        return {currentTerm, false};
    }

    // Reject outdated election terms.
    if (term < currentTerm) {
        return {currentTerm, false};
    }

    // Update term when a newer request arrives.
    if (term > currentTerm) {
        becomeFollower(term);
    }

    // Check whether the candidate's log is up-to-date.
    bool candidateLogIsUpToDate =
        candidateLastLogTerm > lastLogTerm ||
        (candidateLastLogTerm == lastLogTerm &&
         candidateLastLogIndex >= lastLogIndex);

    if (!candidateLogIsUpToDate) {
        return {currentTerm, false};
    }

    // Grant a vote if no vote has been given
    // or the vote was already given to this candidate.
    if (votedFor == -1 || votedFor == candidateId) {
        votedFor = candidateId;
        state = NodeState::FOLLOWER;

        return {currentTerm, true};
    }

    return {currentTerm, false};
}

// Process an AppendEntries message or heartbeat.
AppendEntriesResponseMessage RaftNode::handleAppendEntries(
    const AppendEntriesMessage& message
) {
    // Reject invalid node IDs.
    if (message.from <= 0 || message.from == nodeId) {
        return {nodeId, message.from, currentTerm, false};
    }

    // Reject messages from an outdated leader.
    if (message.term < currentTerm) {
        return {nodeId, message.from, currentTerm, false};
    }

    // Update term when a newer leader appears.
    if (message.term > currentTerm) {
        becomeFollower(message.term);
    } else {
        // A same-term leader makes a candidate or
        // existing leader step down.
        state = NodeState::FOLLOWER;
    }

    // Check whether the previous log entry matches.
    if (message.prevLogIndex != lastLogIndex ||
        message.prevLogTerm != lastLogTerm) {
        return {nodeId, message.from, currentTerm, false};
    }

    // Accept the heartbeat or AppendEntries request.
    return {nodeId, message.from, currentTerm, true};
}
