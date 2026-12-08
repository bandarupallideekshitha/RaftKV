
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
      snapshot(),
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
    persistentState.snapshot = snapshot;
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

    snapshot = std::move(recoveredState.snapshot);
    logEntries = std::move(recoveredState.logEntries);

    if (logEntries.empty()) {

        lastLogIndex = snapshot.lastIncludedIndex;
        lastLogTerm = snapshot.lastIncludedTerm;

    } else {

        lastLogIndex = logEntries.back().index;
        lastLogTerm = logEntries.back().term;
    }

    // Restore snapshot data before replaying the remaining log.
    if (!stateMachine.replaceAll(snapshot.keyValues)) {
        throw std::runtime_error(
            "Unable to restore Raft snapshot data."
        );
    }

    lastApplied = snapshot.lastIncludedIndex;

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

const RaftSnapshot& RaftNode::getSnapshot() const {
    return snapshot;
}

bool RaftNode::getValue(
    const std::string& key,
    std::string& value
) {
    return stateMachine.get(key, value);
}

// Apply committed log entries in their original order.
void RaftNode::applyCommittedEntries() {

    while (lastApplied < commitIndex) {

        const std::uint64_t nextIndex = lastApplied + 1;

        if (nextIndex <= snapshot.lastIncludedIndex) {
            return;
        }

        const std::uint64_t offset =
            nextIndex - snapshot.lastIncludedIndex - 1;

        if (offset >= logEntries.size()) {
            return;
        }

        const LogEntry& entry =
            logEntries[static_cast<std::size_t>(offset)];

        if (entry.index != nextIndex) {
            return;
        }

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

// Create a snapshot and compact the log through the supplied index.
bool RaftNode::createSnapshot(std::uint64_t index) {

    // Only snapshot the complete state currently applied by this node.
    if (index == 0 ||
        index <= snapshot.lastIncludedIndex ||
        index != lastApplied ||
        index > commitIndex) {
        return false;
    }

    const std::uint64_t offset =
        index - snapshot.lastIncludedIndex - 1;

    if (offset >= logEntries.size()) {
        return false;
    }

    const std::size_t compactedCount =
        static_cast<std::size_t>(offset + 1);

    const LogEntry& boundaryEntry = logEntries[compactedCount - 1];

    if (boundaryEntry.index != index) {
        return false;
    }

    // Construct the replacement snapshot without changing live state.
    RaftSnapshot newSnapshot;
    newSnapshot.lastIncludedIndex = index;
    newSnapshot.lastIncludedTerm = boundaryEntry.term;
    newSnapshot.keyValues = stateMachine.getAll();

    // Preserve request identities from the already compacted history.
    newSnapshot.deduplicationEntries = snapshot.deduplicationEntries;

    // Add request identities from the log entries being compacted.
    for (std::size_t i = 0; i < compactedCount; i++) {

        const LogEntry& entry = logEntries[i];

        const std::uint64_t expectedIndex =
            snapshot.lastIncludedIndex + i + 1;

        if (entry.index != expectedIndex) {
            return false;
        }

        if (entry.clientId.empty() && entry.requestId == 0) {
            continue;
        }

        if (entry.clientId.empty() || entry.requestId == 0) {
            return false;
        }

        if (entry.operation == LogOperation::NOOP) {
            continue;
        }

        bool alreadyRecorded = false;

        for (const LogEntry& saved :
             newSnapshot.deduplicationEntries) {

            if (saved.clientId == entry.clientId &&
                saved.requestId == entry.requestId) {

                // A request identity must always describe the same operation.
                if (saved.operation != entry.operation ||
                    saved.key != entry.key ||
                    saved.value != entry.value) {
                    return false;
                }

                alreadyRecorded = true;
                break;
            }
        }

        if (!alreadyRecorded) {
            newSnapshot.deduplicationEntries.push_back(entry);
        }
    }

    // Preserve the un-compacted suffix.
    std::vector<LogEntry> newLogEntries(
        logEntries.begin() + compactedCount,
        logEntries.end()
    );

    // Keep the old state so a failed disk write can be rolled back.
    RaftSnapshot previousSnapshot = snapshot;
    std::vector<LogEntry> previousLogEntries = logEntries;
    const std::uint64_t previousLastLogIndex = lastLogIndex;
    const std::uint64_t previousLastLogTerm = lastLogTerm;

    snapshot = newSnapshot;
    logEntries = newLogEntries;

    lastLogIndex = logEntries.empty()
        ? snapshot.lastIncludedIndex
        : logEntries.back().index;

    lastLogTerm = logEntries.empty()
        ? snapshot.lastIncludedTerm
        : logEntries.back().term;

    // Persist snapshot and remaining log together.
    if (!persistState()) {
        snapshot = previousSnapshot;
        logEntries = previousLogEntries;
        lastLogIndex = previousLastLogIndex;
        lastLogTerm = previousLastLogTerm;
        return false;
    }

    return true;
}

// Install a snapshot received from the current Raft leader.
bool RaftNode::installSnapshot(
    const RaftSnapshot& incomingSnapshot
) {

    const std::uint64_t snapshotIndex =
        incomingSnapshot.lastIncludedIndex;

    const std::uint64_t snapshotTerm =
        incomingSnapshot.lastIncludedTerm;

    // Reject malformed snapshot boundaries.
    if (snapshotIndex == 0 ||
        snapshotTerm == 0 ||
        snapshotTerm > currentTerm) {
        return false;
    }

    // Never move the committed state backwards.
    if (snapshotIndex <= commitIndex ||
        snapshotIndex <= snapshot.lastIncludedIndex) {
        return true;
    }

    // Validate snapshot key-value data.
    for (const auto& item : incomingSnapshot.keyValues) {
        if (item.first.empty()) {
            return false;
        }
    }

    // Validate deduplication history.
    for (std::size_t i = 0;
         i < incomingSnapshot.deduplicationEntries.size();
         ++i) {

        const LogEntry& entry =
            incomingSnapshot.deduplicationEntries[i];

        if (entry.index == 0 ||
            entry.index > snapshotIndex ||
            entry.term == 0 ||
            entry.term > snapshotTerm ||
            entry.clientId.empty() ||
            entry.requestId == 0 ||
            entry.key.empty() ||
            (entry.operation != LogOperation::PUT &&
             entry.operation != LogOperation::DELETE)) {
            return false;
        }

        for (std::size_t j = 0; j < i; ++j) {
            const LogEntry& previous =
                incomingSnapshot.deduplicationEntries[j];

            if (previous.clientId == entry.clientId &&
                previous.requestId == entry.requestId) {
                return false;
            }

            if (previous.index == entry.index) {
                return false;
            }
        }
    }

    // Retain the suffix only if the local log agrees
    // with the incoming snapshot at its boundary.
    std::vector<LogEntry> replacementLog;

    if (snapshotIndex > snapshot.lastIncludedIndex &&
        snapshotIndex <= lastLogIndex) {

        const std::uint64_t boundaryOffset =
            snapshotIndex - snapshot.lastIncludedIndex - 1;

        if (boundaryOffset < logEntries.size()) {

            const LogEntry& localBoundary =
                logEntries[static_cast<std::size_t>(boundaryOffset)];

            if (localBoundary.index == snapshotIndex &&
                localBoundary.term == snapshotTerm) {

                replacementLog.assign(
                    logEntries.begin() + boundaryOffset + 1,
                    logEntries.end()
                );
            }
        }
    }

    // Save the previous state so a persistence failure
    // cannot leave the node partially updated.
    const RaftSnapshot previousSnapshot = snapshot;
    const std::vector<LogEntry> previousLog = logEntries;
    const std::uint64_t previousLastLogIndex = lastLogIndex;
    const std::uint64_t previousLastLogTerm = lastLogTerm;
    const std::uint64_t previousCommitIndex = commitIndex;
    const std::uint64_t previousLastApplied = lastApplied;

    const auto previousKeyValues = stateMachine.getAll();

    if (!stateMachine.replaceAll(incomingSnapshot.keyValues)) {
        return false;
    }

    snapshot = incomingSnapshot;
    logEntries = std::move(replacementLog);

    lastLogIndex = logEntries.empty()
        ? snapshotIndex
        : logEntries.back().index;

    lastLogTerm = logEntries.empty()
        ? snapshotTerm
        : logEntries.back().term;

    commitIndex = snapshotIndex;
    lastApplied = snapshotIndex;

    // Persist the snapshot and retained suffix atomically.
    if (!persistState()) {

        snapshot = previousSnapshot;
        logEntries = previousLog;
        lastLogIndex = previousLastLogIndex;
        lastLogTerm = previousLastLogTerm;
        commitIndex = previousCommitIndex;
        lastApplied = previousLastApplied;

        stateMachine.replaceAll(previousKeyValues);

        return false;
    }

    return true;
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
            ? snapshot.lastIncludedIndex
            : logEntries.back().index;

        lastLogTerm = logEntries.empty()
            ? snapshot.lastIncludedTerm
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

    // The leader cannot replicate from an index older than
    // the snapshot boundary. Snapshot installation is required.
    if (message.prevLogIndex < snapshot.lastIncludedIndex) {
        return response;
    }

    // Validate the previous log entry using absolute indexes.
    std::uint64_t localPreviousTerm = 0;

    if (message.prevLogIndex == 0 &&
        snapshot.lastIncludedIndex == 0) {

        localPreviousTerm = 0;

    } else if (
        message.prevLogIndex == snapshot.lastIncludedIndex) {

        localPreviousTerm = snapshot.lastIncludedTerm;

    } else if (message.prevLogIndex <= lastLogIndex) {

        const std::uint64_t offset =
            message.prevLogIndex - snapshot.lastIncludedIndex - 1;

        if (offset >= logEntries.size()) {
            return response;
        }

        const LogEntry& previousEntry =
            logEntries[static_cast<std::size_t>(offset)];

        if (previousEntry.index != message.prevLogIndex) {
            return response;
        }

        localPreviousTerm = previousEntry.term;

    } else if (
        message.prevLogIndex == lastLogIndex &&
        logEntries.empty()) {

        // Preserve compatibility with metadata-only test cases.
        localPreviousTerm = lastLogTerm;

    } else {
        return response;
    }

    if (message.prevLogIndex > lastLogIndex ||
        localPreviousTerm != message.prevLogTerm) {
        return response;
    }

    if (!message.entries.empty() &&
        message.prevLogIndex ==
            std::numeric_limits<std::uint64_t>::max()) {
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

        if (entry.index != expectedIndex ||
            entry.term > currentTerm ||
            entry.term < previousTerm ||
            !validOperation) {
            return response;
        }

        if (entry.index <= snapshot.lastIncludedIndex) {
            return response;
        }

        if (entry.index <= lastLogIndex) {

            const std::uint64_t offset =
                entry.index - snapshot.lastIncludedIndex - 1;

            if (offset >= logEntries.size()) {
                return response;
            }

            const LogEntry& localEntry =
                logEntries[static_cast<std::size_t>(offset)];

            if (localEntry.index != entry.index) {
                return response;
            }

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

    // Preserve the original state in case persistence fails.
    std::vector<LogEntry> previousLog = logEntries;

    const std::uint64_t previousLastLogIndex = lastLogIndex;
    const std::uint64_t previousLastLogTerm = lastLogTerm;

    bool logChanged = false;

    // Append entries and replace conflicting suffixes.
    for (const LogEntry& entry : message.entries) {

        if (entry.index <= lastLogIndex) {

            const std::uint64_t offset =
                entry.index - snapshot.lastIncludedIndex - 1;

            const LogEntry& localEntry =
                logEntries[static_cast<std::size_t>(offset)];

            if (localEntry.term == entry.term) {
                continue;
            }

            if (entry.index <= commitIndex) {
                return response;
            }

            logEntries.erase(
                logEntries.begin() +
                    static_cast<std::ptrdiff_t>(offset),
                logEntries.end()
            );

            lastLogIndex =
                snapshot.lastIncludedIndex + logEntries.size();

            lastLogTerm = logEntries.empty()
                ? snapshot.lastIncludedTerm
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

    // Persist replicated entries before acknowledging.
    if (logChanged && !persistState()) {

        logEntries = std::move(previousLog);

        lastLogIndex = previousLastLogIndex;
        lastLogTerm = previousLastLogTerm;

        response.term = currentTerm;
        return response;
    }

    // Advance and persist the commit index.
    const std::uint64_t newCommitIndex =
        message.leaderCommit < lastLogIndex
            ? message.leaderCommit
            : lastLogIndex;

    advanceCommitIndex(newCommitIndex);

    if (newCommitIndex > commitIndex) {
        response.success = false;
        return response;
    }

    response.success = true;

    response.matchIndex = message.entries.empty()
        ? message.prevLogIndex
        : message.entries.back().index;

    return response;
}
