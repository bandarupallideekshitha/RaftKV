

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

const std::vector<LogEntry>& RaftNode::getLogEntries() const {
    return logEntries;
}

// Add a new entry to the Raft log.
bool RaftNode::appendLogEntry(const LogEntry& entry) {

    // Reject an invalid log index.
    if (lastLogIndex == std::numeric_limits<std::uint64_t>::max()) {
        return false;
    }

    if (entry.index != lastLogIndex + 1) {
        return false;
    }

    // Reject entries from a future term.
    if (entry.term > currentTerm) {
        return false;
    }

    // Log entry terms must not go backwards.
    if (entry.term < lastLogTerm) {
        return false;
    }

    // Reject empty keys.
    if (entry.key.empty()) {
        return false;
    }

    // Validate the operation.
    if (entry.operation != LogOperation::PUT &&
        entry.operation != LogOperation::DELETE) {
        return false;
    }

    // DELETE entries do not need a value.
    // PUT entries may contain an empty value.

    logEntries.push_back(entry);

    // Update the latest log information.
    lastLogIndex = entry.index;
    lastLogTerm = entry.term;

    return true;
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
    lastLogIndex = index;
    lastLogTerm = term;
}

VoteResponse RaftNode::requestVote(
    int candidateId,
    std::uint64_t term,
    std::uint64_t candidateLastLogIndex,
    std::uint64_t candidateLastLogTerm
) {
    if (term > currentTerm) {
        becomeFollower(term);
    }

    if (candidateId <= 0 || candidateId == nodeId ||
        term < currentTerm) {
        return {currentTerm, false};
    }

    bool logIsUpToDate =
        candidateLastLogTerm > lastLogTerm ||
        (candidateLastLogTerm == lastLogTerm &&
         candidateLastLogIndex >= lastLogIndex);

    if (!logIsUpToDate) {
        return {currentTerm, false};
    }

    if (votedFor == -1 || votedFor == candidateId) {
        votedFor = candidateId;
        return {currentTerm, true};
    }

    return {currentTerm, false};
}

AppendEntriesResponseMessage RaftNode::handleAppendEntries(
    const AppendEntriesMessage& message
) {
    AppendEntriesResponseMessage response{
        nodeId,
        message.from,
        currentTerm,
        false
    };

    if (message.from <= 0 || message.from == nodeId) {
        return response;
    }

    if (message.term < currentTerm) {
        return response;
    }

    if (message.term > currentTerm) {
        becomeFollower(message.term);
    } else if (state != NodeState::FOLLOWER) {
        state = NodeState::FOLLOWER;
    }

    response.term = currentTerm;

    if (message.prevLogIndex != lastLogIndex ||
        message.prevLogTerm != lastLogTerm) {
        return response;
    }

    response.success = true;
    return response;
}
