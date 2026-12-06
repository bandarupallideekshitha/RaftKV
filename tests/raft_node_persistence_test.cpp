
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

    std::remove(filename.c_str());
    std::remove(followerFile.c_str());
    std::remove(committedFile.c_str());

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

    // Clean up test database files.
    std::remove(filename.c_str());
    std::remove(followerFile.c_str());
    std::remove(committedFile.c_str());

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
