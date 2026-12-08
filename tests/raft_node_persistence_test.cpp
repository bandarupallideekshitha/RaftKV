
#include <cstdio>
#include <iostream>
#include <string>

#include "raft/raft_node.h"

int main() {
    int passed = 0;
    int failed = 0;

    auto check = [&](const std::string& name, bool condition) {
        if (condition) {
            std::cout << "[PASS] " << name << '\n';
            ++passed;
        } else {
            std::cout << "[FAIL] " << name << '\n';
            ++failed;
        }
    };

    const std::string filename =
        "raft_node_persistence_test.db";

    const std::string followerFile =
        "raft_follower_persistence_test.db";

    const std::string committedFile =
        "raft_committed_recovery_test.db";
    const std::string snapshotFile = "raft_snapshot_recovery_test.db";

    std::remove(filename.c_str());
    std::remove(followerFile.c_str());
    std::remove(committedFile.c_str());
    std::remove(snapshotFile.c_str());

    std::cout << "===== Raft Node Persistence Tests =====\n\n";

    // Test 1: New node starts with an empty persistent state.
    {
        RaftNode node(101, filename);

        check("New node starts with term zero",
              node.getCurrentTerm() == 0);

        check("New node starts without a vote",
              node.getVotedFor() == -1);

        check("New node starts with an empty log",
              node.getLogEntries().empty());
    }

    // Test 2: Candidate term and self-vote survive restart.
    {
        RaftNode node(101, filename);
        node.becomeCandidate();

        check("Candidate increases its term",
              node.getCurrentTerm() == 1);

        check("Candidate votes for itself",
              node.getVotedFor() == 101);
    }

    {
        RaftNode restartedNode(101, filename);

        check("Restore candidate term after restart",
              restartedNode.getCurrentTerm() == 1);

        check("Restore self-vote after restart",
              restartedNode.getVotedFor() == 101);
    }

    // Test 3: A saved vote cannot be granted to another
    // candidate in the same term after restart.
    {
        RaftNode restartedNode(101, filename);

        VoteResponse response = restartedNode.requestVote(
            202, 1, 0, 0
        );

        check("Reject a second candidate in the same term",
              !response.voteGranted);

        check("Keep the previously recorded vote",
              restartedNode.getVotedFor() == 101);
    }

    // Test 4: Appended log entries survive restart.
    {
        RaftNode node(101, filename);

        LogEntry entry{
            1,
            1,
            LogOperation::PUT,
            "student",
            "Deekshitha"
        };

        check("Append a valid log entry",
              node.appendLogEntry(entry));

        check("Store the appended log entry",
              node.getLogEntries().size() == 1);
    }

    {
        RaftNode restartedNode(101, filename);

        check("Restore log entry after restart",
              restartedNode.getLogEntries().size() == 1);

        if (!restartedNode.getLogEntries().empty()) {
            const LogEntry& entry =
                restartedNode.getLogEntries()[0];

            check("Restore log entry index",
                  entry.index == 1);

            check("Restore log entry term",
                  entry.term == 1);

            check("Restore log entry operation",
                  entry.operation == LogOperation::PUT);

            check("Restore log entry key",
                  entry.key == "student");

            check("Restore log entry value",
                  entry.value == "Deekshitha");
        }
    }

    // Test 5: Follower replication survives restart.
    {
        RaftNode follower(102, followerFile);

        AppendEntriesMessage message{
            101,
            102,
            1,
            0,
            0,
            {
                LogEntry{
                    1,
                    1,
                    LogOperation::PUT,
                    "city",
                    "Hyderabad"
                }
            },
            0
        };

        AppendEntriesResponseMessage response =
            follower.handleAppendEntries(message);

        check("Follower accepts leader log replication",
              response.success);

        check("Follower stores replicated log entry",
              follower.getLogEntries().size() == 1);
    }

    {
        RaftNode restartedFollower(102, followerFile);

        check("Restore follower term after restart",
              restartedFollower.getCurrentTerm() == 1);

        check("Restore replicated follower log",
              restartedFollower.getLogEntries().size() == 1);

        if (!restartedFollower.getLogEntries().empty()) {
            const LogEntry& entry =
                restartedFollower.getLogEntries()[0];

            check("Restore replicated entry key",
                  entry.key == "city");

            check("Restore replicated entry value",
                  entry.value == "Hyderabad");
        }
    }

    // Test 6: Committed PUT and DELETE operations
    // survive a complete node restart.
    {
        RaftNode node(103, committedFile);

        node.becomeCandidate();

        // First committed PUT operation.
        LogEntry firstEntry{
            1,
            1,
            LogOperation::PUT,
            "student",
            "Deekshitha"
        };

        bool firstAppend =
            node.appendLogEntry(firstEntry);

        check("Append first committed PUT entry",
              firstAppend);

        node.advanceCommitIndex(1);

        check("Commit first PUT entry",
              node.getCommitIndex() == 1);

        check("Apply first PUT entry",
              node.getLastApplied() == 1);

        // Second committed PUT operation.
        LogEntry secondEntry{
            2,
            1,
            LogOperation::PUT,
            "city",
            "Hyderabad"
        };

        bool secondAppend =
            node.appendLogEntry(secondEntry);

        check("Append second committed PUT entry",
              secondAppend);

        node.advanceCommitIndex(2);

        check("Commit second PUT entry",
              node.getCommitIndex() == 2);

        // Third committed DELETE operation.
        LogEntry thirdEntry{
            3,
            1,
            LogOperation::DELETE,
            "student",
            ""
        };

        bool thirdAppend =
            node.appendLogEntry(thirdEntry);

        check("Append committed DELETE entry",
              thirdAppend);

        node.advanceCommitIndex(3);

        check("Commit DELETE entry",
              node.getCommitIndex() == 3);

        check("Apply all three committed entries",
              node.getLastApplied() == 3);

        std::string value;

        check("Deleted key is absent before restart",
              !node.getValue("student", value));
    }

    // Restart the node and verify that committed entries
    // are replayed into the state machine.
    {
        RaftNode restartedNode(103, committedFile);

        check("Restore committed log after restart",
              restartedNode.getLogEntries().size() == 3);

        check("Restore commit index after restart",
              restartedNode.getCommitIndex() == 3);

        check("Replay committed entries after restart",
              restartedNode.getLastApplied() == 3);

        std::string value;

        bool cityFound =
            restartedNode.getValue("city", value);

        check("Recover committed PUT after restart",
              cityFound && value == "Hyderabad");

        check("Replay committed DELETE after restart",
              !restartedNode.getValue("student", value));
    }

    // Test 7: Snapshot and remaining log entries survive restart.
    {
        const std::string snapshotFile =
            "raft_snapshot_recovery_test.db";

        PersistentRaftState snapshotState;

        snapshotState.currentTerm = 3;
        snapshotState.votedFor = -1;
        snapshotState.commitIndex = 3;

        snapshotState.snapshot.lastIncludedIndex = 2;
        snapshotState.snapshot.lastIncludedTerm = 2;

        snapshotState.snapshot.keyValues["name"] = "Alice";

        snapshotState.snapshot.deduplicationEntries.push_back(
            LogEntry{
                1,
                1,
                LogOperation::PUT,
                "name",
                "Alice",
                "snapshot-test-client",
                42
            }
        );

        snapshotState.logEntries.push_back(
            LogEntry{
                3,
                3,
                LogOperation::PUT,
                "department",
                "AI&DS",
                "snapshot-test-client",
                43
            }
        );

        RaftStorage storage(snapshotFile);

        bool saved = storage.save(snapshotState);

        check("Save snapshot recovery test state", saved);

        if (saved) {
            RaftNode restartedNode(104, snapshotFile);

            check("Restore snapshot boundary index",
                  restartedNode.getLastLogIndex() == 3);

            check("Restore snapshot boundary and suffix term",
                  restartedNode.getLastLogTerm() == 3);

            check("Restore committed index",
                  restartedNode.getCommitIndex() == 3);

            check("Restore last applied index",
                  restartedNode.getLastApplied() == 3);

            check("Restore only remaining suffix entry",
                  restartedNode.getLogEntries().size() == 1 &&
                  restartedNode.getLogEntries()[0].index == 3);

            std::string value;

            bool nameFound =
                restartedNode.getValue("name", value);

            check("Restore snapshot key-value data",
                  nameFound && value == "Alice");

            bool departmentFound =
                restartedNode.getValue("department", value);

            check("Replay committed suffix after snapshot",
                  departmentFound && value == "AI&DS");
        }
    }
    // Test 8: Create a snapshot and compact committed log entries.
    {
        std::remove(snapshotFile.c_str());

        RaftNode node(105, snapshotFile);
        node.becomeCandidate();

        LogEntry firstEntry{
            1, 1, LogOperation::PUT,
            "name", "Alice", "snapshot-client", 101
        };

        LogEntry secondEntry{
            2, 1, LogOperation::PUT,
            "city", "Hyderabad", "snapshot-client", 102
        };

        LogEntry thirdEntry{
            3, 1, LogOperation::PUT,
            "department", "AI&DS", "snapshot-client", 103
        };

        bool firstAppend = node.appendLogEntry(firstEntry);
        bool secondAppend = node.appendLogEntry(secondEntry);
        bool thirdAppend = node.appendLogEntry(thirdEntry);

        check("Append three entries before snapshot",
              firstAppend && secondAppend && thirdAppend);

        node.advanceCommitIndex(2);

        check("Apply only the first two committed entries",
              node.getLastApplied() == 2);

        check("Reject snapshot beyond the applied index",
              !node.createSnapshot(3));

        bool snapshotCreated = node.createSnapshot(2);

        check("Create snapshot at committed applied index",
              snapshotCreated);

        check("Compact first two log entries",
              node.getLogEntries().size() == 1 &&
              node.getLogEntries()[0].index == 3);

        check("Preserve last log index after compaction",
              node.getLastLogIndex() == 3);

        check("Record correct snapshot boundary",
              node.getSnapshot().lastIncludedIndex == 2 &&
              node.getSnapshot().lastIncludedTerm == 1);

        check("Preserve both client request identities",
              node.getSnapshot().deduplicationEntries.size() == 2);

        std::string value;

        check("Preserve snapshot key-value data",
              node.getValue("name", value) && value == "Alice");

        check("Preserve second committed value",
              node.getValue("city", value) &&
              value == "Hyderabad");

        check("Do not apply uncommitted suffix entry",
              !node.getValue("department", value));
    }

    // Restart after compaction and apply the remaining suffix.
    {
        RaftNode restartedNode(105, snapshotFile);

        check("Restore snapshot boundary after compaction",
              restartedNode.getSnapshot().lastIncludedIndex == 2);

        check("Restore deduplication history after compaction",
              restartedNode.getSnapshot().deduplicationEntries.size() == 2);

        check("Restore remaining suffix entry",
              restartedNode.getLogEntries().size() == 1 &&
              restartedNode.getLogEntries()[0].index == 3);

        check("Restore commit and applied indexes",
              restartedNode.getCommitIndex() == 2 &&
              restartedNode.getLastApplied() == 2);

        std::string value;

        check("Recover snapshot data after restart",
              restartedNode.getValue("name", value) &&
              value == "Alice");

        restartedNode.advanceCommitIndex(3);

        check("Apply remaining suffix after restart",
              restartedNode.getLastApplied() == 3 &&
              restartedNode.getValue("department", value) &&
              value == "AI&DS");
    }

    // Clean up test database files.
    std::remove(filename.c_str());
    std::remove(followerFile.c_str());
    std::remove(committedFile.c_str());
    std::remove(snapshotFile.c_str());

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
