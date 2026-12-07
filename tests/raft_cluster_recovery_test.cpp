#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>

#include "raft/raft_cluster.h"

int main() {

    int passed = 0;
    int failed = 0;

    auto check = [&](const std::string& name, bool condition) {
        if (condition) {
            std::cout << "[PASS] " << name << '\n';
            passed++;
        } else {
            std::cout << "[FAIL] " << name << '\n';
            failed++;
        }
    };

    std::cout << "===== RaftKV Cluster Recovery Tests =====\n\n";

    const std::filesystem::path testDirectory =
        std::filesystem::temp_directory_path() /
        "raftkv_cluster_recovery_test";

    std::error_code error;

    std::filesystem::remove_all(testDirectory, error);

    try {
        RaftCluster cluster(3, testDirectory.string());

        check(
            "Create persistent three-node cluster",
            cluster.getNodeCount() == 3
        );

        bool elected = cluster.runElection(0);

        check(
            "Elect first node as leader",
            elected &&
            cluster.getNode(0).getState() == NodeState::LEADER
        );

        bool firstPut = cluster.submitCommand(
            0, LogOperation::PUT, "student", "Deekshitha"
        );

        check("Commit first PUT command", firstPut);

        check(
            "First follower receives committed entry",
            cluster.getNode(1).getCommitIndex() == 1
        );

        check(
            "Second follower receives committed entry",
            cluster.getNode(2).getCommitIndex() == 1
        );

        // Crash the first follower.
        cluster.crashNode(1);

        // The leader and remaining follower still form a majority.
        bool secondPut = cluster.submitCommand(
            0, LogOperation::PUT, "database", "RaftKV"
        );

        check(
            "Commit another PUT while one follower is crashed",
            secondPut
        );

        check(
            "Crashed follower does not receive the new entry",
            cluster.getNode(1).getLastLogIndex() == 1
        );

        // Restart the follower from its saved persistent state.
        cluster.restartNode(1);

        check(
            "Restart follower as FOLLOWER",
            cluster.getNode(1).getState() == NodeState::FOLLOWER
        );

        check(
            "Restore follower's saved term",
            cluster.getNode(1).getCurrentTerm() ==
            cluster.getNode(0).getCurrentTerm()
        );

        check(
            "Restore follower's saved log",
            cluster.getNode(1).getLastLogIndex() == 1
        );

        check(
            "Restore follower's saved commit index",
            cluster.getNode(1).getCommitIndex() == 1
        );

        std::string value;

        bool studentFound =
            cluster.getNode(1).getValue("student", value);

        check(
            "Recover previously committed student value",
            studentFound && value == "Deekshitha"
        );

        value.clear();

        bool databaseFound =
            cluster.getNode(1).getValue("database", value);

        check(
            "Missing entry is not applied before replication",
            !databaseFound
        );

        // Submit another command. This triggers log replication.
        bool thirdPut = cluster.submitCommand(
            0, LogOperation::PUT, "status", "recovered"
        );

        check(
            "Leader commits another command after follower restart",
            thirdPut
        );

        check(
            "Restarted follower catches up with leader log",
            cluster.getNode(1).getLastLogIndex() ==
            cluster.getNode(0).getLastLogIndex()
        );

        check(
            "Restarted follower catches up with commit index",
            cluster.getNode(1).getCommitIndex() ==
            cluster.getNode(0).getCommitIndex()
        );

        value.clear();

        databaseFound =
            cluster.getNode(1).getValue("database", value);

        check(
            "Recover entry committed while follower was offline",
            databaseFound && value == "RaftKV"
        );

        value.clear();

        bool statusFound =
            cluster.getNode(1).getValue("status", value);

        check(
            "Apply newly replicated committed entry",
            statusFound && value == "recovered"
        );

    } catch (const std::exception& exception) {

        std::cout << "\n[ERROR] " << exception.what() << '\n';
        failed++;
    }


    // Test recovery after the current leader crashes.
    const std::filesystem::path leaderCrashDirectory =
        std::filesystem::temp_directory_path() /
        "raftkv_leader_crash_recovery_test";

    std::filesystem::remove_all(leaderCrashDirectory, error);

    try {
        RaftCluster cluster(3, leaderCrashDirectory.string());

        bool elected = cluster.runElection(0);

        check(
            "Leader-crash scenario: elect initial leader",
            elected &&
            cluster.getNode(0).getState() == NodeState::LEADER
        );

        bool initialPut = cluster.submitCommand(
            0, LogOperation::PUT, "before_crash", "saved_value"
        );

        check("Commit initial value before leader crash", initialPut);

        cluster.crashNode(0);

        bool oldLeaderRejectedWrite = !cluster.submitCommand(
            0, LogOperation::PUT, "offline_write", "must_fail"
        );

        check(
            "Unavailable old leader rejects client command",
            oldLeaderRejectedWrite
        );

        bool replacementElected = cluster.runElection(1);

        check(
            "Remaining nodes elect a replacement leader",
            replacementElected &&
            cluster.getNode(1).getState() == NodeState::LEADER
        );

        bool failoverPut = cluster.submitCommand(
            1, LogOperation::PUT, "during_failover", "new_leader_value"
        );

        check(
            "Replacement leader commits with the remaining majority",
            failoverPut
        );

        check(
            "Offline old leader does not receive the failover entry",
            cluster.getNode(0).getLastLogIndex() == 1
        );

        cluster.restartNode(0);

        check(
            "Old leader restarts as a follower",
            cluster.getNode(0).getState() == NodeState::FOLLOWER
        );

        bool catchUpPut = cluster.submitCommand(
            1, LogOperation::PUT, "after_restart", "replication_trigger"
        );

        check(
            "Replacement leader commits after old leader restarts",
            catchUpPut
        );

        check(
            "Restarted old leader catches up with complete log",
            cluster.getNode(0).getLastLogIndex() ==
            cluster.getNode(1).getLastLogIndex()
        );

        check(
            "Restarted old leader catches up with commit index",
            cluster.getNode(0).getCommitIndex() ==
            cluster.getNode(1).getCommitIndex()
        );

        std::string recoveredValue;

        bool failoverValueFound =
            cluster.getNode(0).getValue(
                "during_failover", recoveredValue
            );

        check(
            "Recover value committed while old leader was offline",
            failoverValueFound &&
            recoveredValue == "new_leader_value"
        );

        recoveredValue.clear();

        bool finalValueFound =
            cluster.getNode(0).getValue(
                "after_restart", recoveredValue
            );

        check(
            "Apply the replication-triggering value",
            finalValueFound &&
            recoveredValue == "replication_trigger"
        );

    } catch (const std::exception& exception) {
        std::cout << "\n[LEADER CRASH ERROR] "
                  << exception.what() << '\n';
        failed++;
    }

    std::filesystem::remove_all(leaderCrashDirectory, error);
    std::filesystem::remove_all(testDirectory, error);

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
