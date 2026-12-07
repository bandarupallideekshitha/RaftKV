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

        for (std::size_t i = 0; i < firstLog.size(); i++) {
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

    std::cout << "===== RaftKV Randomized Crash Recovery Tests =====\n";
    std::cout << "Random seed: 20261207\n\n";

    const std::filesystem::path testDirectory =
        std::filesystem::temp_directory_path() /
        "raftkv_randomized_crash_recovery_test";

    std::error_code error;
    std::filesystem::remove_all(testDirectory, error);

    try {
        {
            RaftCluster cluster(3, testDirectory.string());

            check(
                "Create three-node persistent cluster",
                cluster.getNodeCount() == 3
            );

            bool elected = cluster.runElection(0);

            check(
                "Elect initial leader",
                elected &&
                cluster.getNode(0).getState() == NodeState::LEADER
            );

            if (!elected) {
                throw std::runtime_error("Initial election failed.");
            }

            bool initialWrite = cluster.submitCommand(
                0, LogOperation::PUT, "baseline", "persistent_value"
            );

            check("Commit initial persistent value", initialWrite);

            if (!initialWrite) {
                throw std::runtime_error("Initial write failed.");
            }

            std::mt19937 generator(20261207);
            std::uniform_int_distribution<int> nodeDistribution(0, 2);

            const int totalScenarios = 30;
            int leaderIndex = 0;

            for (int round = 1; round <= totalScenarios; round++) {

                const int crashedIndex = nodeDistribution(generator);

                std::cout << "\n--- Scenario " << round
                          << " | Crashed node: " << crashedIndex + 1
                          << " ---\n";

                const bool crashedLeader = crashedIndex == leaderIndex;

                cluster.crashNode(crashedIndex);

                std::vector<int> survivingNodes;

                for (int i = 0; i < 3; i++) {
                    if (i != crashedIndex) {
                        survivingNodes.push_back(i);
                    }
                }

                check(
                    "Two nodes remain available after crash",
                    survivingNodes.size() == 2
                );

                if (crashedLeader) {
                    leaderIndex = survivingNodes[
                        static_cast<std::size_t>(generator() % 2)
                    ];

                    bool replacementElected =
                        cluster.runElection(leaderIndex);

                    check(
                        "Remaining majority elects replacement leader",
                        replacementElected &&
                        cluster.getNode(leaderIndex).getState()
                            == NodeState::LEADER
                    );

                    if (!replacementElected) {
                        throw std::runtime_error(
                            "Replacement election failed."
                        );
                    }
                } else {
                    check(
                        "Existing leader remains leader",
                        cluster.getNode(leaderIndex).getState()
                            == NodeState::LEADER
                    );
                }

                const std::string offlineKey =
                    "offline_" + std::to_string(round);

                const std::string offlineValue =
                    "committed_while_down_" + std::to_string(round);

                bool offlineWrite = cluster.submitCommand(
                    leaderIndex,
                    LogOperation::PUT,
                    offlineKey,
                    offlineValue
                );

                check(
                    "Majority commits a write while one node is down",
                    offlineWrite
                );

                if (!offlineWrite) {
                    throw std::runtime_error(
                        "Majority write failed while node was down."
                    );
                }

                cluster.restartNode(crashedIndex);

                check(
                    "Restarted node restores persistent baseline",
                    [&]() {
                        std::string value;
                        return cluster.getNode(crashedIndex).getValue(
                            "baseline", value
                        ) && value == "persistent_value";
                    }()
                );

                const std::string catchupKey =
                    "catchup_" + std::to_string(round);

                const std::string catchupValue =
                    "recovered_" + std::to_string(round);

                bool catchupWrite = cluster.submitCommand(
                    leaderIndex,
                    LogOperation::PUT,
                    catchupKey,
                    catchupValue
                );

                check(
                    "Leader commits a write after node restart",
                    catchupWrite
                );

                if (!catchupWrite) {
                    throw std::runtime_error(
                        "Post-restart synchronization write failed."
                    );
                }

                std::string recoveredOfflineValue;
                std::string recoveredCatchupValue;

                bool recoveredOffline = cluster.getNode(
                    crashedIndex
                ).getValue(offlineKey, recoveredOfflineValue);

                bool recoveredCatchup = cluster.getNode(
                    crashedIndex
                ).getValue(catchupKey, recoveredCatchupValue);

                check(
                    "Restarted node recovers write committed while offline",
                    recoveredOffline &&
                    recoveredOfflineValue == offlineValue
                );

                check(
                    "Restarted node applies post-restart write",
                    recoveredCatchup &&
                    recoveredCatchupValue == catchupValue
                );

                bool allLogsMatch = true;
                bool allCommitIndexesMatch = true;

                for (int i = 0; i < 3; i++) {
                    if (!logsMatch(
                        cluster.getNode(leaderIndex),
                        cluster.getNode(i)
                    )) {
                        allLogsMatch = false;
                    }

                    if (
                        cluster.getNode(i).getCommitIndex() !=
                        cluster.getNode(leaderIndex).getCommitIndex()
                    ) {
                        allCommitIndexesMatch = false;
                    }
                }

                check(
                    "All three nodes converge to identical logs",
                    allLogsMatch
                );

                check(
                    "All three nodes have matching commit indexes",
                    allCommitIndexesMatch
                );
            }
        }

    } catch (const std::exception& exception) {
        std::cout << "\n[ERROR] " << exception.what() << '\n';
        failed++;
    }

    std::filesystem::remove_all(testDirectory, error);

    std::cout << "\n===== Randomized Crash Recovery Summary =====\n";
    std::cout << "Scenarios: 30\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
