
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
      commitIndex(0),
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

std::uint64_t RaftNode::getCommitIndex() const {
    return commitIndex;
}

const std::vector<LogEntry>& RaftNode::getLogEntries() const {
    return logEntries;
}

// Add a new entry to the Raft log.
bool RaftNode::appendLogEntry(const LogEntry& entry) {

    if (lastLogIndex == std::numeric_limits<std::uint64_t>::max()) {
        return false;
    }

    if (entry.index != lastLogIndex + 1) {
        return false;
    }

    if (entry.term > currentTerm) {
        return false;
    }

    if (entry.term < lastLogTerm) {
        return false;
    }

    if (entry.key.empty()) {
        return false;
    }

    if (entry.operation != LogOperation::PUT &&
        entry.operation != LogOperation::DELETE) {
        return false;
    }

    logEntries.push_back(entry);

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

// Process heartbeats and replicate log entries from a leader.
AppendEntriesResponseMessage RaftNode::handleAppendEntries(
    const AppendEntriesMessage& message
) {

    AppendEntriesResponseMessage response{
        nodeId,
        message.from,
        currentTerm,
        false
    };

    // Reject invalid sender or destination.
    if (message.from <= 0 ||
        message.from == nodeId ||
        message.to != nodeId) {
        return response;
    }

    // Reject messages from older terms.
    if (message.term < currentTerm) {
        return response;
    }

    // Accept the newer term and become a follower.
    if (message.term > currentTerm) {
        becomeFollower(message.term);
    } else if (state != NodeState::FOLLOWER) {
        state = NodeState::FOLLOWER;
    }

    response.term = currentTerm;

    // Validate the previous log entry.
    std::uint64_t localPreviousTerm = 0;

    if (message.prevLogIndex == 0) {

        localPreviousTerm = 0;

    } else if (message.prevLogIndex <= logEntries.size()) {

        localPreviousTerm =
            logEntries[message.prevLogIndex - 1].term;

    } else if (message.prevLogIndex == lastLogIndex) {

        // Supports existing metadata-only test cases.
        localPreviousTerm = lastLogTerm;

    } else {
        return response;
    }

    if (message.prevLogIndex > lastLogIndex ||
        localPreviousTerm != message.prevLogTerm) {
        return response;
    }

    // Validate all incoming entries before modifying the log.
    std::uint64_t expectedIndex = message.prevLogIndex + 1;
    std::uint64_t previousTerm = message.prevLogTerm;

    for (const LogEntry& entry : message.entries) {

        if (expectedIndex == 0 ||
            entry.index != expectedIndex ||
            entry.term > currentTerm ||
            entry.term < previousTerm ||
            entry.key.empty() ||
            (entry.operation != LogOperation::PUT &&
             entry.operation != LogOperation::DELETE)) {
            return response;
        }

        // Never overwrite an already committed entry.
        if (entry.index <= logEntries.size()) {

            const LogEntry& localEntry =
                logEntries[entry.index - 1];

            if (localEntry.term != entry.term &&
                entry.index <= commitIndex) {
                return response;
            }

        } else if (entry.index <= lastLogIndex) {

            // Metadata and actual log contents do not agree.
            return response;
        }

        if (expectedIndex ==
            std::numeric_limits<std::uint64_t>::max()) {
            if (&entry != &message.entries.back()) {
                return response;
            }
        } else {
            expectedIndex++;
        }

        previousTerm = entry.term;
    }

    // Append entries and replace conflicting suffixes.
    for (const LogEntry& entry : message.entries) {

        if (entry.index <= logEntries.size()) {

            const LogEntry& localEntry =
                logEntries[entry.index - 1];

            // Same index and term: keep the existing entry.
            if (localEntry.term == entry.term) {
                continue;
            }

            // Different term: remove the conflicting suffix.
            logEntries.erase(
                logEntries.begin() + (entry.index - 1),
                logEntries.end()
            );

            lastLogIndex = logEntries.size();

            lastLogTerm = logEntries.empty()
                ? 0
                : logEntries.back().term;
        }

        // Append the new entry.
        if (entry.index == lastLogIndex + 1) {

            logEntries.push_back(entry);

            lastLogIndex = entry.index;
            lastLogTerm = entry.term;
        }
    }

    // Update commit index without moving it backwards.
    std::uint64_t newCommitIndex =
        message.leaderCommit < lastLogIndex
            ? message.leaderCommit
            : lastLogIndex;

    if (newCommitIndex > commitIndex) {
        commitIndex = newCommitIndex;
    }

    response.success = true;

    return response;
}
