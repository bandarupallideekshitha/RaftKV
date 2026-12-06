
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

    std::cout << "===== Full Raft Cluster Recovery Tests =====\n\n";

    const std::filesystem::path testDirectory =
        std::filesystem::temp_directory_path() /
        "raftkv_full_cluster_recovery_test";

    std::error_code error;
    std::filesystem::remove_all(testDirectory, error);

    try {

        // Phase 1: Create and operate the original cluster.
        {
            RaftCluster originalCluster(3, testDirectory.string());

            check(
                "Create original three-node cluster",
                originalCluster.getNodeCount() == 3
            );

            bool elected = originalCluster.runElection(0);

            check(
                "Elect original cluster leader",
                elected &&
                originalCluster.getNode(0).getState() == NodeState::LEADER
            );

            bool firstPut = originalCluster.submitCommand(
                0, LogOperation::PUT, "student", "Deekshitha"
            );

            bool secondPut = originalCluster.submitCommand(
                0, LogOperation::PUT, "project", "RaftKV"
            );

            check("Commit first database value", firstPut);
            check("Commit second database value", secondPut);

            check(
                "All original nodes commit both entries",
                originalCluster.getNode(0).getCommitIndex() == 2 &&
                originalCluster.getNode(1).getCommitIndex() == 2 &&
                originalCluster.getNode(2).getCommitIndex() == 2
            );

            // Verify a value before shutting down.
            std::string value;

            bool found = originalCluster.getNode(0).getValue(
                "student", value
            );

            check(
                "Original leader contains student value",
                found && value == "Deekshitha"
            );
        }

        // The original cluster object is now destroyed.

        std::cout << "\n--- Creating a completely new cluster ---\n\n";

        // Phase 2: Reconstruct the cluster from the same disk directory.
        {
            RaftCluster recoveredCluster(3, testDirectory.string());

            check(
                "Create new cluster using existing storage",
                recoveredCluster.getNodeCount() == 3
            );

            for (int i = 0; i < 3; i++) {

                check(
                    "Node " + std::to_string(i + 1) +
                    " restores its saved term",
                    recoveredCluster.getNode(i).getCurrentTerm() == 1
                );

                check(
                    "Node " + std::to_string(i + 1) +
                    " restores its log",
                    recoveredCluster.getNode(i).getLastLogIndex() == 2
                );

                check(
                    "Node " + std::to_string(i + 1) +
                    " restores its commit index",
                    recoveredCluster.getNode(i).getCommitIndex() == 2
                );

                check(
                    "Node " + std::to_string(i + 1) +
                    " starts as FOLLOWER",
                    recoveredCluster.getNode(i).getState() ==
                    NodeState::FOLLOWER
                );
            }

            // Verify recovered state-machine data on every node.
            for (int i = 0; i < 3; i++) {

                std::string value;

                bool studentFound = recoveredCluster.getNode(i).getValue(
                    "student", value
                );

                check(
                    "Node " + std::to_string(i + 1) +
                    " recovers student value",
                    studentFound && value == "Deekshitha"
                );

                value.clear();

                bool projectFound = recoveredCluster.getNode(i).getValue(
                    "project", value
                );

                check(
                    "Node " + std::to_string(i + 1) +
                    " recovers project value",
                    projectFound && value == "RaftKV"
                );
            }

            // Verify that the recovered cluster can elect a new leader.
            bool reelected = recoveredCluster.runElection(1);

            check(
                "Recovered cluster can elect a new leader",
                reelected &&
                recoveredCluster.getNode(1).getState() == NodeState::LEADER
            );

            // Verify that the recovered leader can commit another command.
            bool thirdPut = recoveredCluster.submitCommand(
                1, LogOperation::PUT, "status", "recovered"
            );

            check(
                "Recovered leader commits a new PUT command",
                thirdPut
            );

            check(
                "New command reaches all three nodes",
                recoveredCluster.getNode(0).getCommitIndex() == 3 &&
                recoveredCluster.getNode(1).getCommitIndex() == 3 &&
                recoveredCluster.getNode(2).getCommitIndex() == 3
            );
        }

    } catch (const std::exception& exception) {

        std::cout << "\n[ERROR] " << exception.what() << '\n';
        failed++;
    }

    std::filesystem::remove_all(testDirectory, error);

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
