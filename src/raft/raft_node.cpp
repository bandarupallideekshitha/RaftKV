
#include "raft/raft_node.h"

#include <filesystem>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <utility>

RaftNode::RaftNode(
    int id,
    const std::string& file
)
    : nodeId(id),
      state(NodeState::FOLLOWER),
      currentTerm(0),
      votedFor(-1),
      lastLogIndex(0),
      lastLogTerm(0),
      commitIndex(0),
      lastApplied(0),
      logEntries(),
      stateMachine(),
      persistenceFile(file),
      raftStorage(file) {

    if (id <= 0) {
        throw std::invalid_argument("Node ID must be positive.");
    }

    restorePersistentState();
}

// Save the current Raft state to disk.
bool RaftNode::persistState() const {

    // An empty filename means this node uses memory only.
    if (persistenceFile.empty()) {
        return true;
    }

    PersistentRaftState persistentState;

    persistentState.currentTerm = currentTerm;
    persistentState.votedFor = votedFor;
    persistentState.commitIndex = commitIndex;
    persistentState.logEntries = logEntries;

    return raftStorage.save(persistentState);
}

// Restore previously saved Raft state.
void RaftNode::restorePersistentState() {

    if (persistenceFile.empty()) {
        return;
    }

    std::error_code error;

    bool fileExists =
        std::filesystem::exists(persistenceFile, error);

    if (error) {
        throw std::runtime_error(
            "Unable to check Raft persistence file."
        );
    }

    // A new node starts with fresh Raft state.
    if (!fileExists) {
        return;
    }

    PersistentRaftState recoveredState;

    if (!raftStorage.load(recoveredState)) {
        throw std::runtime_error(
            "Unable to recover valid Raft state."
        );
    }

    currentTerm = recoveredState.currentTerm;
    votedFor = recoveredState.votedFor;
    commitIndex = recoveredState.commitIndex;

    logEntries = std::move(recoveredState.logEntries);

    if (logEntries.empty()) {

        lastLogIndex = 0;
        lastLogTerm = 0;

    } else {

        lastLogIndex = logEntries.back().index;
        lastLogTerm = logEntries.back().term;
    }

    lastApplied = 0;

    // Rebuild the state machine from committed log entries.
    applyCommittedEntries();

    if (lastApplied != commitIndex) {
        throw std::runtime_error(
            "Unable to apply all recovered committed entries."
        );
    }
}

// Getters.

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

std::uint64_t RaftNode::getLastApplied() const {
    return lastApplied;
}

const std::vector<LogEntry>& RaftNode::getLogEntries() const {
    return logEntries;
}

bool RaftNode::getValue(
    const std::string& key,
    std::string& value
) {
    return stateMachine.get(key, value);
}

// Apply committed log entries in their original order.
void RaftNode::applyCommittedEntries() {

    while (lastApplied < commitIndex &&
           lastApplied < logEntries.size()) {

        const LogEntry& entry =
            logEntries[static_cast<std::size_t>(lastApplied)];

        if (entry.operation == LogOperation::PUT) {

            if (!stateMachine.put(entry.key, entry.value)) {
                return;
            }

        } else if (entry.operation == LogOperation::DELETE) {

            stateMachine.remove(entry.key);

        } else if (entry.operation == LogOperation::NOOP) {

            // NOOP advances the applied index without changing data.

        } else {
            return;
        }

        lastApplied++;
    }
}

// Advance commit index without moving it backwards.
void RaftNode::advanceCommitIndex(std::uint64_t index) {

    if (index <= commitIndex || index > lastLogIndex) {
        return;
    }

    std::uint64_t previousCommitIndex = commitIndex;

    commitIndex = index;

    // Persist the commit index before applying entries.
    if (!persistState()) {
        commitIndex = previousCommitIndex;
        return;
    }

    applyCommittedEntries();
}

// Add a new entry to the Raft log.
bool RaftNode::appendLogEntry(const LogEntry& entry) {

    if (lastLogIndex ==
        std::numeric_limits<std::uint64_t>::max()) {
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

    if (entry.operation == LogOperation::PUT ||
        entry.operation == LogOperation::DELETE) {

        if (entry.key.empty()) {
            return false;
        }

    } else if (entry.operation == LogOperation::NOOP) {

        if (!entry.key.empty() || !entry.value.empty()) {
            return false;
        }

    } else {
        return false;
    }

    logEntries.push_back(entry);

    lastLogIndex = entry.index;
    lastLogTerm = entry.term;

    // Do not accept the entry unless it is persisted.
    if (!persistState()) {

        logEntries.pop_back();

        lastLogIndex = logEntries.empty()
            ? 0
            : logEntries.back().index;

        lastLogTerm = logEntries.empty()
            ? 0
            : logEntries.back().term;

        return false;
    }

    return true;
}

// Convert this node into a follower.
void RaftNode::becomeFollower(std::uint64_t term) {

    std::uint64_t previousTerm = currentTerm;
    int previousVote = votedFor;
    NodeState previousState = state;

    if (term > currentTerm) {

        currentTerm = term;
        votedFor = -1;

        if (!persistState()) {

            currentTerm = previousTerm;
            votedFor = previousVote;
            state = previousState;

            throw std::runtime_error(
                "Unable to persist updated Raft term."
            );
        }
    }

    state = NodeState::FOLLOWER;
}

// Start a new election.
void RaftNode::becomeCandidate() {

    if (currentTerm ==
        std::numeric_limits<std::uint64_t>::max()) {
        throw std::overflow_error("Raft term overflow.");
    }

    std::uint64_t previousTerm = currentTerm;
    int previousVote = votedFor;
    NodeState previousState = state;

    state = NodeState::CANDIDATE;
    currentTerm++;
    votedFor = nodeId;

    if (!persistState()) {

        currentTerm = previousTerm;
        votedFor = previousVote;
        state = previousState;

        throw std::runtime_error(
            "Unable to persist candidate state."
        );
    }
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

// Process a vote request.
VoteResponse RaftNode::requestVote(
    int candidateId,
    std::uint64_t term,
    std::uint64_t candidateLastLogIndex,
    std::uint64_t candidateLastLogTerm
) {

    std::uint64_t previousTerm = currentTerm;
    int previousVote = votedFor;
    NodeState previousState = state;

    // A higher term must be persisted immediately.
    if (term > currentTerm) {

        currentTerm = term;
        votedFor = -1;
        state = NodeState::FOLLOWER;

        if (!persistState()) {

            currentTerm = previousTerm;
            votedFor = previousVote;
            state = previousState;

            return {currentTerm, false};
        }
    }

    if (candidateId <= 0 ||
        candidateId == nodeId ||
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

        int previousVoteForCandidate = votedFor;

        votedFor = candidateId;

        // Persist the vote before granting it.
        if (!persistState()) {

            votedFor = previousVoteForCandidate;

            return {currentTerm, false};
        }

        return {currentTerm, true};
    }

    return {currentTerm, false};
}

// Process heartbeats and replicate log entries from a leader.
AppendEntriesResponseMessage RaftNode::handleAppendEntries(
    const AppendEntriesMessage& message
) {

    // Echo the request ID so the leader can identify
    // which replication request this response belongs to.
    AppendEntriesResponseMessage response{
        nodeId,
        message.from,
        currentTerm,
        false,
        message.requestId,
        0
    };

    if (message.from <= 0 ||
        message.from == nodeId ||
        message.to != nodeId) {
        return response;
    }

    if (message.term < currentTerm) {
        return response;
    }

    // Persist a higher term before processing the request.
    if (message.term > currentTerm) {

        try {
            becomeFollower(message.term);
        } catch (const std::runtime_error&) {
            response.term = currentTerm;
            return response;
        }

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

    // Validate incoming entries before modifying the log.
    std::uint64_t expectedIndex = message.prevLogIndex + 1;
    std::uint64_t previousTerm = message.prevLogTerm;

    for (const LogEntry& entry : message.entries) {

        const bool validOperation =
            ((entry.operation == LogOperation::PUT ||
              entry.operation == LogOperation::DELETE) &&
             !entry.key.empty()) ||
            (entry.operation == LogOperation::NOOP &&
             entry.key.empty() &&
             entry.value.empty());

        if (expectedIndex == 0 ||
            entry.index != expectedIndex ||
            entry.term > currentTerm ||
            entry.term < previousTerm ||
            !validOperation) {
            return response;
        }

        if (entry.index <= logEntries.size()) {

            const LogEntry& localEntry =
                logEntries[entry.index - 1];

            if (localEntry.term != entry.term &&
                entry.index <= commitIndex) {
                return response;
            }

        } else if (entry.index <= lastLogIndex) {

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

    // Keep a copy in case disk persistence fails.
    std::vector<LogEntry> previousLog = logEntries;

    std::uint64_t previousLastLogIndex = lastLogIndex;
    std::uint64_t previousLastLogTerm = lastLogTerm;

    bool logChanged = false;

    // Append entries and replace conflicting suffixes.
    for (const LogEntry& entry : message.entries) {

        if (entry.index <= logEntries.size()) {

            const LogEntry& localEntry =
                logEntries[entry.index - 1];

            if (localEntry.term == entry.term) {
                continue;
            }

            logEntries.erase(
                logEntries.begin() + (entry.index - 1),
                logEntries.end()
            );

            lastLogIndex = logEntries.size();

            lastLogTerm = logEntries.empty()
                ? 0
                : logEntries.back().term;

            logChanged = true;
        }

        if (entry.index == lastLogIndex + 1) {

            logEntries.push_back(entry);

            lastLogIndex = entry.index;
            lastLogTerm = entry.term;

            logChanged = true;
        }
    }

    // Persist replicated log entries before acknowledging.
    if (logChanged && !persistState()) {

        logEntries = std::move(previousLog);

        lastLogIndex = previousLastLogIndex;
        lastLogTerm = previousLastLogTerm;

        response.term = currentTerm;
        return response;
    }

    // Advance and persist the commit index.
    std::uint64_t newCommitIndex =
        message.leaderCommit < lastLogIndex
            ? message.leaderCommit
            : lastLogIndex;

    advanceCommitIndex(newCommitIndex);

    // Do not acknowledge if a requested commit could not
    // be persisted.
    if (newCommitIndex > commitIndex) {
        response.success = false;
        return response;
    }

    // The request has been successfully processed.
    response.success = true;

    // Confirm the highest index matched by this request.
    response.matchIndex = message.entries.empty()
        ? message.prevLogIndex
        : message.entries.back().index;

    return response;
}
