#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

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

    std::cout << "===== RaftKV Randomized Partition Tests =====\n";
    std::cout << "Random seed: 20261207\n\n";

    const std::filesystem::path testDirectory =
        std::filesystem::temp_directory_path() /
        "raftkv_randomized_partition_test";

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
            "Elect initial leader",
            initialElection &&
            cluster.getNode(0).getState() == NodeState::LEADER
        );

        if (!initialElection) {
            throw std::runtime_error("Initial election failed.");
        }

        bool initialPut = cluster.submitCommand(
            0, LogOperation::PUT, "initial", "stable_value"
        );

        check("Commit initial cluster value", initialPut);

        if (!initialPut) {
            throw std::runtime_error("Initial write failed.");
        }

        int leaderIndex = 0;

        std::mt19937 generator(20261207);
        std::uniform_int_distribution<int> nodeDistribution(0, 2);

        const int totalScenarios = 30;

        for (int round = 1; round <= totalScenarios; round++) {

            const int isolatedIndex = nodeDistribution(generator);

            std::vector<int> connectedNodes;

            for (int i = 0; i < 3; i++) {
                if (i != isolatedIndex) {
                    connectedNodes.push_back(i);
                }
            }

            std::shuffle(
                connectedNodes.begin(),
                connectedNodes.end(),
                generator
            );

            const bool oldLeaderIsolated =
                isolatedIndex == leaderIndex;

            const int oldLeaderIndex = leaderIndex;

            const std::uint64_t oldCommitIndex =
                cluster.getNode(leaderIndex).getCommitIndex();

            // Isolate one randomly selected node.
            cluster.setLinkAvailability(
                isolatedIndex, connectedNodes[0], false
            );

            cluster.setLinkAvailability(
                isolatedIndex, connectedNodes[1], false
            );

            std::cout << "\n--- Scenario " << round
                      << " | Isolated node: "
                      << isolatedIndex + 1 << " ---\n";

            // An isolated leader must not commit a new write.
            if (oldLeaderIsolated) {

                const std::string minorityKey =
                    "minority_" + std::to_string(round);

                bool minorityWrite = cluster.submitCommand(
                    oldLeaderIndex,
                    LogOperation::PUT,
                    minorityKey,
                    "must_not_commit"
                );

                check(
                    "Isolated old leader cannot commit a write",
                    !minorityWrite &&
                    cluster.getNode(oldLeaderIndex).getCommitIndex()
                        == oldCommitIndex
                );

                // Elect a replacement from the connected majority.
                const int replacementIndex =
                    connectedNodes[
                        static_cast<std::size_t>(
                            generator() % connectedNodes.size()
                        )
                    ];

                bool replacementElection =
                    cluster.runElection(replacementIndex);

                check(
                    "Connected majority elects a replacement leader",
                    replacementElection &&
                    cluster.getNode(replacementIndex).getState()
                        == NodeState::LEADER
                );

                if (!replacementElection) {
                    throw std::runtime_error(
                        "Replacement leader election failed."
                    );
                }

                leaderIndex = replacementIndex;
            }

            check(
                "Available majority has a valid leader",
                cluster.getNode(leaderIndex).getState()
                    == NodeState::LEADER
            );

            // The connected majority must be able to commit.
            const std::string majorityKey =
                "majority_" + std::to_string(round);

            bool majorityWrite = cluster.submitCommand(
                leaderIndex,
                LogOperation::PUT,
                majorityKey,
                "majority_value_" + std::to_string(round)
            );

            check(
                "Connected majority commits a write",
                majorityWrite
            );

            if (!majorityWrite) {
                throw std::runtime_error(
                    "Majority write failed."
                );
            }

            // Restore both network links in randomized order.
            std::shuffle(
                connectedNodes.begin(),
                connectedNodes.end(),
                generator
            );

            cluster.setLinkAvailability(
                isolatedIndex, connectedNodes[0], true
            );

            cluster.setLinkAvailability(
                isolatedIndex, connectedNodes[1], true
            );

            // Trigger replication and conflict resolution.
            const std::string recoveryKey =
                "recovery_" + std::to_string(round);

            bool recoveryWrite = cluster.submitCommand(
                leaderIndex,
                LogOperation::PUT,
                recoveryKey,
                "recovered_value_" + std::to_string(round)
            );

            check(
                "Cluster commits a write after reconnection",
                recoveryWrite
            );

            if (!recoveryWrite) {
                throw std::runtime_error(
                    "Recovery write failed."
                );
            }

            // All three nodes must have exactly the same log.
            for (int nodeIndex = 0; nodeIndex < 3; nodeIndex++) {

                check(
                    "Node " + std::to_string(nodeIndex + 1) +
                    " has identical recovered log",
                    logsMatch(
                        cluster.getNode(nodeIndex),
                        cluster.getNode(leaderIndex)
                    )
                );

                check(
                    "Node " + std::to_string(nodeIndex + 1) +
                    " has matching commit index",
                    cluster.getNode(nodeIndex).getCommitIndex() ==
                    cluster.getNode(leaderIndex).getCommitIndex()
                );
            }

            // The isolated node must apply the recovered write.
            std::string recoveredValue;

            bool valueFound = cluster.getNode(isolatedIndex).getValue(
                recoveryKey,
                recoveredValue
            );

            check(
                "Reconnected node applies recovered value",
                valueFound &&
                recoveredValue ==
                    "recovered_value_" + std::to_string(round)
            );

            // A minority-only write must never be applied.
            if (oldLeaderIsolated) {

                std::string minorityValue;

                bool minorityValueFound =
                    cluster.getNode(isolatedIndex).getValue(
                        "minority_" + std::to_string(round),
                        minorityValue
                    );

                check(
                    "Uncommitted minority write is not applied",
                    !minorityValueFound
                );

                check(
                    "Old isolated leader steps down",
                    cluster.getNode(oldLeaderIndex).getState()
                        == NodeState::FOLLOWER
                );
            }
        }

    } catch (const std::exception& exception) {
        std::cout << "\n[RANDOMIZED TEST ERROR] "
                  << exception.what() << '\n';
        failed++;
    }

    std::filesystem::remove_all(testDirectory, error);

    std::cout << "\n===== Randomized Test Summary =====\n";
    std::cout << "Scenarios: 30\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}