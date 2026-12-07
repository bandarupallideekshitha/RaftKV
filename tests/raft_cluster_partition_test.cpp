#include <cstddef>
#include <filesystem>
#include <iostream>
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

    // Compare every Raft log entry, including its complete contents.
    auto logsMatch = [](
        const RaftNode& first,
        const RaftNode& second
    ) {
        const auto& firstLog = first.getLogEntries();
        const auto& secondLog = second.getLogEntries();

        if (firstLog.size() != secondLog.size()) {
            return false;
        }

        for (std::size_t i = 0; i < firstLog.size(); ++i) {
            if (
                firstLog[i].index != secondLog[i].index ||
                firstLog[i].term != secondLog[i].term ||
                firstLog[i].operation != secondLog[i].operation ||
                firstLog[i].key != secondLog[i].key ||
                firstLog[i].value != secondLog[i].value
            ) {
                return false;
            }
        }

        return true;
    };
    std::cout << "===== RaftKV Network Partition Tests =====\n\n";

    const std::filesystem::path testDirectory =
        std::filesystem::temp_directory_path() /
        "raftkv_network_partition_test";

    std::error_code error;
    std::filesystem::remove_all(testDirectory, error);

    try {
        RaftCluster cluster(3, testDirectory.string());

        check(
            "Create three-node cluster",
            cluster.getNodeCount() == 3
        );

        bool initialElection = cluster.runElection(0);

        check(
            "Elect Node 1 as initial leader",
            initialElection &&
            cluster.getNode(0).getState() == NodeState::LEADER
        );

        bool initialPut = cluster.submitCommand(
            0, LogOperation::PUT, "shared", "initial_value"
        );

        check("Commit initial value on all nodes", initialPut);

        const std::uint64_t initialCommitIndex =
            cluster.getNode(0).getCommitIndex();

        // Isolate Node 1 from Nodes 2 and 3.
        cluster.setLinkAvailability(0, 1, false);
        cluster.setLinkAvailability(0, 2, false);

        bool minorityPut = cluster.submitCommand(
            0,
            LogOperation::PUT,
            "minority_only",
            "must_not_commit"
        );

        check(
            "Isolated minority leader cannot commit a write",
            !minorityPut &&
            cluster.getNode(0).getCommitIndex() == initialCommitIndex
        );

        check(
            "Minority write remains uncommitted in the old leader log",
            cluster.getNode(0).getLastLogIndex() ==
                initialCommitIndex + 1
        );

        // Nodes 2 and 3 still form a connected majority.
        bool replacementElection = cluster.runElection(1);

        check(
            "Connected majority elects Node 2 as replacement leader",
            replacementElection &&
            cluster.getNode(1).getState() == NodeState::LEADER
        );

        bool majorityPut = cluster.submitCommand(
            1,
            LogOperation::PUT,
            "majority_value",
            "committed_by_majority"
        );

        check(
            "Majority partition commits a new write",
            majorityPut
        );

        check(
            "Other majority node receives the committed write",
            cluster.getNode(2).getCommitIndex() ==
                cluster.getNode(1).getCommitIndex()
        );

        // Restore both links to the isolated node.
        cluster.setLinkAvailability(0, 1, true);
        cluster.setLinkAvailability(0, 2, true);

        // A new write triggers replication and conflict resolution.
        bool synchronizationPut = cluster.submitCommand(
            1,
            LogOperation::PUT,
            "reconnected",
            "node_caught_up"
        );

        check(
            "New leader commits after network reconnection",
            synchronizationPut
        );

        check(
            "Old leader steps down after receiving the higher term",
            cluster.getNode(0).getState() == NodeState::FOLLOWER
        );

        check(
            "Reconnected node catches up with the complete log",
            cluster.getNode(0).getLastLogIndex() ==
                cluster.getNode(1).getLastLogIndex()
        );

        check(
            "Reconnected node catches up with the commit index",
            cluster.getNode(0).getCommitIndex() ==
                cluster.getNode(1).getCommitIndex()
        );

        check(
            "Reconnected node has identical log entries to the new leader",
            logsMatch(cluster.getNode(0), cluster.getNode(1))
        );

        check(
            "Other majority node has identical log entries to the new leader",
            logsMatch(cluster.getNode(2), cluster.getNode(1))
        );
        std::string value;

        bool initialValueFound =
            cluster.getNode(0).getValue("shared", value);

        check(
            "Reconnected node preserves the previously committed value",
            initialValueFound &&
            value == "initial_value"
        );

        value.clear();
        bool majorityValueFound =
            cluster.getNode(0).getValue("majority_value", value);

        check(
            "Reconnected node applies the majority-committed value",
            majorityValueFound &&
            value == "committed_by_majority"
        );

        value.clear();

        bool synchronizedValueFound =
            cluster.getNode(0).getValue("reconnected", value);

        check(
            "Reconnected node applies the synchronization-triggering value",
            synchronizedValueFound &&
            value == "node_caught_up"
        );

        value.clear();

        bool minorityValueFound =
            cluster.getNode(0).getValue("minority_only", value);

        check(
            "Uncommitted minority write is not applied after reconnection",
            !minorityValueFound
        );

    } catch (const std::exception& exception) {
        std::cout << "\n[PARTITION TEST ERROR] "
                  << exception.what() << '\n';
        failed++;
    }

    std::filesystem::remove_all(testDirectory, error);

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
