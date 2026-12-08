
#include <iostream>
#include <stdexcept>
#include <type_traits>
#include <utility>

#include "raft/raft_node.h"
#include "storage/raft_storage.h"

// Verify that the log getter returns a read-only reference.
static_assert(
    std::is_same_v<
        decltype(std::declval<const RaftNode&>().getLogEntries()),
        const std::vector<LogEntry>&
    >,
    "Log getter must return a read-only reference."
);

int main() {
    int passed = 0;
    int failed = 0;

    auto check = [&](const char* name, bool condition) {
        if (condition) {
            std::cout << "[PASS] " << name << '\n';
            passed++;
        } else {
            std::cout << "[FAIL] " << name << '\n';
            failed++;
        }
    };

    std::cout << "===== RaftKV Node Tests =====\n\n";

    // Node creation tests.
    RaftNode node1(1);

    check("Create Raft node", node1.getNodeId() == 1);
    check("Initial state is FOLLOWER",
          node1.getState() == NodeState::FOLLOWER);
    check("Initial term is zero",
          node1.getCurrentTerm() == 0);
    check("Initial vote is empty",
          node1.getVotedFor() == -1);

    // Log storage tests.
    std::cout << "\n===== Raft Log Storage Tests =====\n\n";

    check("New Raft node starts with empty log",
          node1.getLogEntries().empty());

    // State transition tests.
    node1.becomeCandidate();

    check("Become candidate and vote for self",
          node1.getState() == NodeState::CANDIDATE &&
          node1.getVotedFor() == 1);

    node1.becomeLeader();

    check("Become leader",
          node1.getState() == NodeState::LEADER);

    node1.becomeFollower(5);

    check("Become follower with higher term",
          node1.getState() == NodeState::FOLLOWER &&
          node1.getCurrentTerm() == 5 &&
          node1.getVotedFor() == -1);

    // Voting tests.
    std::cout << "\n===== Raft Voting Tests =====\n\n";

    RaftNode voter(2);

    VoteResponse response = voter.requestVote(1, 1, 0, 0);

    check("Grant vote to first candidate",
          response.voteGranted);

    check("Return correct term in voting response",
          response.term == 1);

    check("Record candidate vote",
          voter.getVotedFor() == 1);

    response = voter.requestVote(3, 1, 0, 0);

    check("Reject second candidate in same term",
          !response.voteGranted);

    response = voter.requestVote(1, 1, 0, 0);

    check("Allow repeat request from same candidate",
          response.voteGranted);

    response = voter.requestVote(3, 0, 0, 0);

    check("Reject outdated term",
          !response.voteGranted);

    check("Return current term when rejecting outdated request",
          response.term == 1);

    response = voter.requestVote(3, 2, 0, 0);

    check("Accept candidate in newer term",
          response.voteGranted);

    check("Update term after newer request",
          voter.getCurrentTerm() == 2);

    check("Update recorded vote",
          voter.getVotedFor() == 3);

    response = voter.requestVote(0, 3, 0, 0);

    check("Reject invalid candidate ID",
          !response.voteGranted);

    // Leader state tests.
    std::cout << "\n===== Leader State Tests =====\n\n";

    RaftNode leaderTest(4);

    bool exceptionThrown = false;

    try {
        leaderTest.becomeLeader();
    } catch (const std::logic_error&) {
        exceptionThrown = true;
    }

    check("Reject direct follower-to-leader transition",
          exceptionThrown);

    // Log freshness tests.
    std::cout << "\n===== Log Freshness Tests =====\n\n";

    RaftNode logVoter(5);

    logVoter.becomeFollower(3);
    logVoter.updateLogInfo(5, 3);

    check("Store latest log information",
          logVoter.getLastLogIndex() == 5 &&
          logVoter.getLastLogTerm() == 3);

    response = logVoter.requestVote(6, 3, 4, 4);

    check("Accept candidate with newer log term",
          response.voteGranted);

    RaftNode longerLogVoter(7);

    longerLogVoter.becomeFollower(3);
    longerLogVoter.updateLogInfo(5, 3);

    response = longerLogVoter.requestVote(8, 3, 6, 3);

    check("Accept candidate with longer log in same term",
          response.voteGranted);

    RaftNode olderLogVoter(9);

    olderLogVoter.becomeFollower(3);
    olderLogVoter.updateLogInfo(5, 3);

    response = olderLogVoter.requestVote(10, 3, 4, 2);

    check("Reject candidate with older log term",
          !response.voteGranted);

    RaftNode shorterLogVoter(11);

    shorterLogVoter.becomeFollower(3);
    shorterLogVoter.updateLogInfo(5, 3);

    response = shorterLogVoter.requestVote(12, 3, 4, 3);

    check("Reject candidate with shorter log in same term",
          !response.voteGranted);

    // Higher-term step-down tests.
    std::cout << "\n===== Higher-Term Step-Down Tests =====\n\n";

    RaftNode higherTermLeader(13);

    higherTermLeader.becomeCandidate();
    higherTermLeader.becomeLeader();

    response = higherTermLeader.requestVote(14, 2, 0, 0);

    check("Leader steps down after receiving higher-term request",
          higherTermLeader.getState() == NodeState::FOLLOWER);

    check("Leader updates to higher term",
          higherTermLeader.getCurrentTerm() == 2);

    check("Leader grants vote in the new term",
          response.voteGranted &&
          higherTermLeader.getVotedFor() == 14);

    // Verify step-down happens even if the candidate's log is outdated.
    RaftNode outdatedRequestLeader(15);

    outdatedRequestLeader.becomeCandidate();
    outdatedRequestLeader.becomeLeader();
    outdatedRequestLeader.updateLogInfo(5, 1);

    response = outdatedRequestLeader.requestVote(16, 2, 1, 0);

    check("Reject higher-term request with outdated log",
          !response.voteGranted);

    check("Step down even when higher-term request is rejected",
          outdatedRequestLeader.getState() == NodeState::FOLLOWER);

    check("Update term even when vote is rejected",
          outdatedRequestLeader.getCurrentTerm() == 2);

    check("Clear previous vote in higher term",
          outdatedRequestLeader.getVotedFor() == -1);

    // Heartbeat and AppendEntries tests.
    std::cout << "\n===== Heartbeat Processing Tests =====\n\n";

    RaftNode heartbeatFollower(17);

    AppendEntriesMessage heartbeat{
        18, 17, 1, 0, 0, {}, 0
    };

    AppendEntriesResponseMessage appendResponse =
        heartbeatFollower.handleAppendEntries(heartbeat);

    check("Accept valid heartbeat",
          appendResponse.success);

    check("Return correct heartbeat response fields",
          appendResponse.from == 17 &&
          appendResponse.to == 18 &&
          appendResponse.term == 1 &&
          appendResponse.success);

    // Reject an outdated heartbeat.
    RaftNode outdatedHeartbeatNode(19);

    outdatedHeartbeatNode.becomeFollower(3);

    AppendEntriesMessage outdatedHeartbeat{
        20, 19, 2, 0, 0, {}, 0
    };

    appendResponse =
        outdatedHeartbeatNode.handleAppendEntries(outdatedHeartbeat);

    check("Reject heartbeat from outdated term",
          !appendResponse.success);

    check("Preserve term and state after outdated heartbeat",
          outdatedHeartbeatNode.getCurrentTerm() == 3 &&
          outdatedHeartbeatNode.getState() == NodeState::FOLLOWER);

    // Accept a higher-term heartbeat.
    RaftNode higherTermHeartbeatNode(21);

    higherTermHeartbeatNode.becomeCandidate();

    AppendEntriesMessage higherTermHeartbeat{
        22, 21, 2, 0, 0, {}, 0
    };

    appendResponse =
        higherTermHeartbeatNode.handleAppendEntries(higherTermHeartbeat);

    check("Accept heartbeat from higher term",
          appendResponse.success);

    check("Update term, become follower, and clear previous vote",
          higherTermHeartbeatNode.getCurrentTerm() == 2 &&
          higherTermHeartbeatNode.getState() == NodeState::FOLLOWER &&
          higherTermHeartbeatNode.getVotedFor() == -1);

    // Candidate steps down after a same-term heartbeat.
    RaftNode candidateHeartbeatNode(23);

    candidateHeartbeatNode.becomeCandidate();

    AppendEntriesMessage sameTermCandidateHeartbeat{
        24, 23, 1, 0, 0, {}, 0
    };

    appendResponse =
        candidateHeartbeatNode.handleAppendEntries(
            sameTermCandidateHeartbeat
        );

    check("Candidate steps down after same-term heartbeat",
          appendResponse.success &&
          candidateHeartbeatNode.getState() == NodeState::FOLLOWER);

    // Leader steps down after a same-term heartbeat.
    RaftNode existingLeader(25);

    existingLeader.becomeCandidate();
    existingLeader.becomeLeader();

    AppendEntriesMessage sameTermLeaderHeartbeat{
        26, 25, 1, 0, 0, {}, 0
    };

    appendResponse =
        existingLeader.handleAppendEntries(sameTermLeaderHeartbeat);

    check("Leader steps down after same-term heartbeat",
          appendResponse.success &&
          existingLeader.getState() == NodeState::FOLLOWER);

    // Reject mismatched previous log index.
    RaftNode indexMismatchNode(27);

    indexMismatchNode.becomeFollower(3);
    indexMismatchNode.updateLogInfo(5, 3);

    AppendEntriesMessage wrongIndexHeartbeat{
        28, 27, 3, 4, 3, {}, 0
    };

    appendResponse =
        indexMismatchNode.handleAppendEntries(wrongIndexHeartbeat);

    check("Reject heartbeat with mismatched previous log index",
          !appendResponse.success);

    // Reject mismatched previous log term.
    RaftNode termMismatchNode(29);

    termMismatchNode.becomeFollower(3);
    termMismatchNode.updateLogInfo(5, 3);

    AppendEntriesMessage wrongTermHeartbeat{
        30, 29, 3, 5, 2, {}, 0
    };

    appendResponse =
        termMismatchNode.handleAppendEntries(wrongTermHeartbeat);

    check("Reject heartbeat with mismatched previous log term",
          !appendResponse.success);

    // Reject invalid sender.
    RaftNode invalidSenderNode(31);

    AppendEntriesMessage invalidSenderHeartbeat{
        0, 31, 1, 0, 0, {}, 0
    };

    appendResponse =
        invalidSenderNode.handleAppendEntries(invalidSenderHeartbeat);

    check("Reject heartbeat from invalid sender ID",
          !appendResponse.success);

    // Reject a message sent by the node to itself.
    RaftNode selfMessageNode(32);

    AppendEntriesMessage selfHeartbeat{
        32, 32, 1, 0, 0, {}, 0
    };

    appendResponse =
        selfMessageNode.handleAppendEntries(selfHeartbeat);

    check("Reject heartbeat from the same node",
          !appendResponse.success);

    // Raft log append tests.
    std::cout << "\n===== Raft Log Append Tests =====\n\n";

    RaftNode appendNode(33);
    appendNode.becomeFollower(2);

    LogEntry firstEntry{
        1, 1, LogOperation::PUT, "name", "Alice"
    };

    check("Append first valid log entry",
          appendNode.appendLogEntry(firstEntry));

    check("Store first entry in log",
          appendNode.getLogEntries().size() == 1 &&
          appendNode.getLogEntries()[0].key == "name" &&
          appendNode.getLogEntries()[0].value == "Alice");

    check("Update log metadata after first append",
          appendNode.getLastLogIndex() == 1 &&
          appendNode.getLastLogTerm() == 1);

    LogEntry secondEntry{
        2, 2, LogOperation::DELETE, "name", ""
    };

    check("Append second valid log entry",
          appendNode.appendLogEntry(secondEntry));

    check("Update log metadata after second append",
          appendNode.getLastLogIndex() == 2 &&
          appendNode.getLastLogTerm() == 2);

    // Reject invalid log entries.
    LogEntry wrongIndexEntry{
        4, 2, LogOperation::PUT, "city", "Hyderabad"
    };

    check("Reject non-sequential log index",
          !appendNode.appendLogEntry(wrongIndexEntry));

    LogEntry futureTermEntry{
        3, 3, LogOperation::PUT, "city", "Hyderabad"
    };

    check("Reject log entry from a future term",
          !appendNode.appendLogEntry(futureTermEntry));

    LogEntry olderTermEntry{
        3, 1, LogOperation::PUT, "city", "Hyderabad"
    };

    check("Reject log entry with decreasing term",
          !appendNode.appendLogEntry(olderTermEntry));

    LogEntry emptyKeyEntry{
        3, 2, LogOperation::PUT, "", "value"
    };

    check("Reject log entry with empty key",
          !appendNode.appendLogEntry(emptyKeyEntry));

    LogEntry invalidOperationEntry{
        3, 2,
        static_cast<LogOperation>(99),
        "city",
        "Hyderabad"
    };

    check("Reject log entry with invalid operation",
          !appendNode.appendLogEntry(invalidOperationEntry));

    check("Rejected entries do not modify the log",
          appendNode.getLogEntries().size() == 2 &&
          appendNode.getLastLogIndex() == 2 &&
          appendNode.getLastLogTerm() == 2);

    // Commit index tests.
    std::cout << "\n===== Commit Index Tests =====\n\n";

    RaftNode commitNode(34);

    check("New node starts with commit index zero",
          commitNode.getCommitIndex() == 0);

    commitNode.becomeFollower(2);

    LogEntry uncommittedEntry{
        1, 1, LogOperation::PUT, "course", "C++"
    };

    bool appendSuccess = commitNode.appendLogEntry(uncommittedEntry);

    check("Append log entry without automatically committing it",
          appendSuccess &&
          commitNode.getLastLogIndex() == 1 &&
          commitNode.getCommitIndex() == 0);

    check("Commit index getter returns current value",
          commitNode.getCommitIndex() == 0);

    // AppendEntries log replication tests.
    std::cout << "\n===== AppendEntries Log Replication Tests =====\n\n";

    RaftNode replicationFollower(35);
    replicationFollower.becomeFollower(2);

    LogEntry existingEntry{
        1, 1, LogOperation::PUT, "name", "Alice"
    };

    replicationFollower.appendLogEntry(existingEntry);

    LogEntry replicatedEntry{
        2, 2, LogOperation::PUT, "city", "Hyderabad"
    };

    AppendEntriesMessage replicationMessage{
        36,
        35,
        2,
        1,
        1,
        {replicatedEntry},
        0
    };

    appendResponse =
        replicationFollower.handleAppendEntries(replicationMessage);

    check("Accept AppendEntries with a valid new log entry",
          appendResponse.success);

    check("Store the replicated log entry",
          replicationFollower.getLogEntries().size() == 2 &&
          replicationFollower.getLogEntries()[1].key == "city" &&
          replicationFollower.getLogEntries()[1].value == "Hyderabad");

    check("Update log metadata after replication",
          replicationFollower.getLastLogIndex() == 2 &&
          replicationFollower.getLastLogTerm() == 2);

    // Log conflict resolution tests.
    std::cout << "\n===== Log Conflict Resolution Tests =====\n\n";

    RaftNode conflictFollower(37);
    conflictFollower.becomeFollower(3);

    LogEntry conflictEntry1{
        1, 1, LogOperation::PUT, "name", "Alice"
    };

    LogEntry conflictEntry2{
        2, 2, LogOperation::PUT, "city", "OldCity"
    };

    LogEntry conflictEntry3{
        3, 2, LogOperation::PUT, "course", "OldCourse"
    };

    conflictFollower.appendLogEntry(conflictEntry1);
    conflictFollower.appendLogEntry(conflictEntry2);
    conflictFollower.appendLogEntry(conflictEntry3);

    LogEntry replacementEntry2{
        2, 3, LogOperation::PUT, "city", "Hyderabad"
    };

    LogEntry replacementEntry3{
        3, 3, LogOperation::PUT, "course", "C++"
    };

    AppendEntriesMessage conflictMessage{
        38,
        37,
        3,
        1,
        1,
        {replacementEntry2, replacementEntry3},
        0
    };

    appendResponse =
        conflictFollower.handleAppendEntries(conflictMessage);

    check("Accept leader entries that replace a conflicting suffix",
          appendResponse.success);

    check("Replace conflicting entry with leader entry",
          conflictFollower.getLogEntries().size() == 3 &&
          conflictFollower.getLogEntries()[1].term == 3 &&
          conflictFollower.getLogEntries()[1].value == "Hyderabad");

    check("Remove old suffix and store replacement entry",
          conflictFollower.getLogEntries().size() == 3 &&
          conflictFollower.getLogEntries()[2].term == 3 &&
          conflictFollower.getLogEntries()[2].value == "C++");

    check("Update metadata after conflict resolution",
          conflictFollower.getLastLogIndex() == 3 &&
          conflictFollower.getLastLogTerm() == 3);

    // A committed entry must never be overwritten.
    RaftNode committedFollower(39);
    committedFollower.becomeFollower(2);

    LogEntry committedEntry1{
        1, 1, LogOperation::PUT, "account", "A"
    };

    LogEntry committedEntry2{
        2, 2, LogOperation::PUT, "balance", "100"
    };

    committedFollower.appendLogEntry(committedEntry1);
    committedFollower.appendLogEntry(committedEntry2);

    // Advance commit index to 1 using a valid leader message.
    AppendEntriesMessage commitMessage{
        40,
        39,
        2,
        2,
        2,
        {},
        1
    };

    appendResponse =
        committedFollower.handleAppendEntries(commitMessage);

    check("Update follower commit index from leader commit index",
          appendResponse.success &&
          committedFollower.getCommitIndex() == 1);

    LogEntry illegalReplacement{
        1, 2, LogOperation::PUT, "account", "B"
    };

    AppendEntriesMessage overwriteCommittedMessage{
        40,
        39,
        2,
        0,
        0,
        {illegalReplacement},
        1
    };

    appendResponse =
        committedFollower.handleAppendEntries(
            overwriteCommittedMessage
        );

    check("Reject replacement of an already committed entry",
          !appendResponse.success);

    check("Preserve committed entry after rejected replacement",
          committedFollower.getLogEntries().size() == 2 &&
          committedFollower.getLogEntries()[0].value == "A" &&
          committedFollower.getCommitIndex() == 1);

    // Snapshot-aware AppendEntries tests.
    std::cout << "\n===== Snapshot Replication Tests =====\n\n";

    const std::string snapshotReplicationFile =
        "raft_snapshot_replication_test.db";

    std::remove(snapshotReplicationFile.c_str());

    // Test 1: Append entries immediately after a snapshot boundary.
    {
        PersistentRaftState savedState;
        savedState.currentTerm = 3;
        savedState.commitIndex = 2;

        savedState.snapshot.lastIncludedIndex = 2;
        savedState.snapshot.lastIncludedTerm = 2;
        savedState.snapshot.keyValues["name"] = "Alice";

        RaftStorage storage(snapshotReplicationFile);

        check("Save follower state with snapshot boundary",
              storage.save(savedState));

        RaftNode snapshotFollower(90, snapshotReplicationFile);

        LogEntry entry3{
            3, 3, LogOperation::PUT, "city", "Hyderabad"
        };

        AppendEntriesMessage afterSnapshot{
            91, 90, 3, 2, 2, {entry3}, 3
        };

        AppendEntriesResponseMessage result =
            snapshotFollower.handleAppendEntries(afterSnapshot);

        check("Accept entry immediately after snapshot boundary",
              result.success && result.matchIndex == 3);

        check("Store replicated entry using absolute index",
              snapshotFollower.getLogEntries().size() == 1 &&
              snapshotFollower.getLogEntries()[0].index == 3 &&
              snapshotFollower.getLogEntries()[0].value == "Hyderabad");

        check("Update last log metadata after snapshot replication",
              snapshotFollower.getLastLogIndex() == 3 &&
              snapshotFollower.getLastLogTerm() == 3);

        check("Commit replicated entry after snapshot boundary",
              snapshotFollower.getCommitIndex() == 3);
    }

    std::remove(snapshotReplicationFile.c_str());

    // Test 2: Replace a conflicting uncommitted suffix after a snapshot.
    {
        PersistentRaftState savedState;
        savedState.currentTerm = 3;
        savedState.commitIndex = 2;

        savedState.snapshot.lastIncludedIndex = 2;
        savedState.snapshot.lastIncludedTerm = 2;
        savedState.snapshot.keyValues["name"] = "Alice";

        savedState.logEntries = {
            {3, 2, LogOperation::PUT, "city", "OldCity"},
            {4, 2, LogOperation::PUT, "course", "OldCourse"}
        };

        RaftStorage storage(snapshotReplicationFile);

        check("Save follower state with an uncommitted suffix",
              storage.save(savedState));

        RaftNode conflictSnapshotFollower(
            92, snapshotReplicationFile
        );

        LogEntry replacement3{
            3, 3, LogOperation::PUT, "city", "Hyderabad"
        };

        LogEntry replacement4{
            4, 3, LogOperation::PUT, "course", "AI&DS"
        };

        AppendEntriesMessage replacementMessage{
            93, 92, 3, 2, 2,
            {replacement3, replacement4}, 2
        };

        AppendEntriesResponseMessage result =
            conflictSnapshotFollower.handleAppendEntries(
                replacementMessage
            );

        check("Accept replacement suffix after snapshot boundary",
              result.success && result.matchIndex == 4);

        check("Replace conflicting entries at absolute indexes",
              conflictSnapshotFollower.getLogEntries().size() == 2 &&
              conflictSnapshotFollower.getLogEntries()[0].index == 3 &&
              conflictSnapshotFollower.getLogEntries()[0].value ==
                  "Hyderabad" &&
              conflictSnapshotFollower.getLogEntries()[1].index == 4 &&
              conflictSnapshotFollower.getLogEntries()[1].value ==
                  "AI&DS");

        check("Preserve snapshot boundary after suffix replacement",
              conflictSnapshotFollower.getSnapshot().lastIncludedIndex == 2 &&
              conflictSnapshotFollower.getSnapshot().lastIncludedTerm == 2);

        check("Update last log metadata after suffix replacement",
              conflictSnapshotFollower.getLastLogIndex() == 4 &&
              conflictSnapshotFollower.getLastLogTerm() == 3);
    }

    std::remove(snapshotReplicationFile.c_str());
    // Replicated state machine tests.
    std::cout << "\n===== State Machine Tests =====\n\n";

    RaftNode stateNode(100);
    stateNode.becomeCandidate();

    LogEntry stateFirstEntry{
        1, 1, LogOperation::PUT, "name", "Alice"
    };

    check("Append PUT entry to state machine node",
          stateNode.appendLogEntry(stateFirstEntry));

    std::string storedValue;

    check("Uncommitted entry is not applied",
          !stateNode.getValue("name", storedValue));

    check("Last applied remains zero before commitment",
          stateNode.getLastApplied() == 0);

    stateNode.advanceCommitIndex(1);

    check("Committed PUT is applied",
          stateNode.getValue("name", storedValue) &&
          storedValue == "Alice");

    check("Last applied advances after commitment",
          stateNode.getLastApplied() == 1);

    stateNode.advanceCommitIndex(1);

    check("Repeated commit notification is safe",
          stateNode.getLastApplied() == 1);

    LogEntry stateSecondEntry{
        2, 1, LogOperation::DELETE, "name", ""
    };

    check("Append DELETE entry",
          stateNode.appendLogEntry(stateSecondEntry));

    check("Value still exists before DELETE commitment",
          stateNode.getValue("name", storedValue));

    stateNode.advanceCommitIndex(2);

    check("Committed DELETE removes the value",
          !stateNode.getValue("name", storedValue));

    check("Last applied advances after DELETE",
          stateNode.getLastApplied() == 2);

    LogEntry stateNoopEntry{
        3, 1, LogOperation::NOOP, "", ""
    };

    check("Append internal NOOP entry",
          stateNode.appendLogEntry(stateNoopEntry));

    check("NOOP does not apply before commitment",
          stateNode.getLastApplied() == 2);

    stateNode.advanceCommitIndex(3);

    check("Committed NOOP advances last applied",
          stateNode.getLastApplied() == 3);

    check("Committed NOOP does not create an empty key",
          !stateNode.getValue("", storedValue));

    check("Committed NOOP leaves deleted value absent",
          !stateNode.getValue("name", storedValue));

    LogEntry invalidNoop{
        4, 1, LogOperation::NOOP, "invalid", ""
    };

    check("Reject NOOP containing a key",
          !stateNode.appendLogEntry(invalidNoop));

    // Snapshot installation tests.
    std::cout << "\n===== Snapshot Installation Tests =====\n\n";

    const std::string installSnapshotFile =
        "raft_install_snapshot_test.db";

    std::remove(installSnapshotFile.c_str());

    // Test 1: Install a snapshot and preserve a matching suffix.
    {
        RaftNode installFollower(94, installSnapshotFile);
        installFollower.becomeFollower(5);

        installFollower.appendLogEntry(
            {1, 2, LogOperation::PUT, "old", "one"}
        );
        installFollower.appendLogEntry(
            {2, 3, LogOperation::PUT, "old", "two"}
        );
        installFollower.appendLogEntry(
            {3, 4, LogOperation::PUT, "course", "C++"}
        );

        RaftSnapshot incoming;
        incoming.lastIncludedIndex = 2;
        incoming.lastIncludedTerm = 3;
        incoming.keyValues["name"] = "Alice";

        LogEntry dedupEntry{
            1, 2, LogOperation::PUT, "name", "Alice"
        };
        dedupEntry.clientId = "install-test-client";
        dedupEntry.requestId = 101;
        incoming.deduplicationEntries.push_back(dedupEntry);

        check("Install valid snapshot with matching boundary",
              installFollower.installSnapshot(incoming));

        check("Preserve matching log suffix after installation",
              installFollower.getLogEntries().size() == 1 &&
              installFollower.getLogEntries()[0].index == 3 &&
              installFollower.getLogEntries()[0].value == "C++");

        check("Restore snapshot key-value data",
              installFollower.getValue(
                  "name",
                  storedValue
              ) && storedValue == "Alice");

        check("Update snapshot commit and applied indexes",
              installFollower.getCommitIndex() == 2 &&
              installFollower.getLastApplied() == 2);

        check("Preserve snapshot deduplication history",
              installFollower.getSnapshot()
                  .deduplicationEntries.size() == 1);
    }

    // Test 2: Recover the installed snapshot after restart.
    {
        RaftNode recoveredInstallFollower(
            94,
            installSnapshotFile
        );

        check("Recover installed snapshot boundary after restart",
              recoveredInstallFollower.getSnapshot()
                  .lastIncludedIndex == 2 &&
              recoveredInstallFollower.getSnapshot()
                  .lastIncludedTerm == 3);

        check("Recover retained suffix after restart",
              recoveredInstallFollower.getLogEntries().size() == 1 &&
              recoveredInstallFollower.getLogEntries()[0].index == 3);

        check("Recover snapshot state-machine data after restart",
              recoveredInstallFollower.getValue(
                  "name",
                  storedValue
              ) && storedValue == "Alice");

        check("Recover deduplication history after restart",
              recoveredInstallFollower.getSnapshot()
                  .deduplicationEntries.size() == 1);
    }

    std::remove(installSnapshotFile.c_str());

    // Test 3: Discard a suffix when its boundary term conflicts.
    {
        RaftNode conflictingInstallFollower(95);
        conflictingInstallFollower.becomeFollower(5);

        conflictingInstallFollower.appendLogEntry(
            {1, 2, LogOperation::PUT, "old", "one"}
        );
        conflictingInstallFollower.appendLogEntry(
            {2, 4, LogOperation::PUT, "old", "two"}
        );
        conflictingInstallFollower.appendLogEntry(
            {3, 4, LogOperation::PUT, "course", "old"}
        );

        RaftSnapshot incoming;
        incoming.lastIncludedIndex = 2;
        incoming.lastIncludedTerm = 3;
        incoming.keyValues["name"] = "Bob";

        check("Install snapshot with conflicting local boundary",
              conflictingInstallFollower.installSnapshot(incoming));

        check("Discard incompatible local suffix",
              conflictingInstallFollower.getLogEntries().empty());

        check("Set last log metadata to installed snapshot boundary",
              conflictingInstallFollower.getLastLogIndex() == 2 &&
              conflictingInstallFollower.getLastLogTerm() == 3);

        check("Replace state-machine data with installed snapshot",
              conflictingInstallFollower.getValue(
                  "name",
                  storedValue
              ) && storedValue == "Bob");
    }

    // Test 4: Reject invalid and stale snapshots safely.
    {
        RaftNode safeFollower(96);
        safeFollower.becomeFollower(5);

        safeFollower.appendLogEntry(
            {1, 2, LogOperation::PUT, "name", "Alice"}
        );
        safeFollower.appendLogEntry(
            {2, 3, LogOperation::PUT, "city", "Hyderabad"}
        );
        safeFollower.advanceCommitIndex(2);

        RaftSnapshot invalidSnapshot;
        invalidSnapshot.lastIncludedTerm = 3;

        check("Reject snapshot with zero boundary index",
              !safeFollower.installSnapshot(invalidSnapshot));

        RaftSnapshot staleSnapshot;
        staleSnapshot.lastIncludedIndex = 1;
        staleSnapshot.lastIncludedTerm = 2;
        staleSnapshot.keyValues["name"] = "StaleValue";

        check("Ignore snapshot older than committed state",
              safeFollower.installSnapshot(staleSnapshot));

        check("Keep existing committed index after stale snapshot",
              safeFollower.getCommitIndex() == 2);

        check("Keep existing committed data after stale snapshot",
              safeFollower.getValue(
                  "name",
                  storedValue
              ) && storedValue == "Alice");

        check("Do not install stale snapshot boundary",
              safeFollower.getSnapshot().lastIncludedIndex == 0);
    }

    std::remove(installSnapshotFile.c_str());
    // Final summary.
    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}

