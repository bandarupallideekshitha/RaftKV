

#include <iostream>
#include <stdexcept>

#include "raft/raft_cluster.h"

int main() {
    int passed = 0;
    int failed = 0;

    auto check = [&](const char* name, bool condition) {
        if (condition) {
            std::cout << "[PASS] " << name << "\n";
            passed++;
        } else {
            std::cout << "[FAIL] " << name << "\n";
            failed++;
        }
    };

    std::cout << "===== RaftKV Cluster Tests =====\n\n";

    // Test 1: Create a three-node cluster.
    RaftCluster cluster(3);

    check("Create three-node cluster",
          cluster.getNodeCount() == 3);

    // Test 2: Check node IDs.
    check("First node has ID 1",
          cluster.getNode(0).getNodeId() == 1);

    check("Second node has ID 2",
          cluster.getNode(1).getNodeId() == 2);

    check("Third node has ID 3",
          cluster.getNode(2).getNodeId() == 3);

    // Test 3: All nodes should initially be followers.
    check("First node starts as FOLLOWER",
          cluster.getNode(0).getState() == NodeState::FOLLOWER);

    check("Second node starts as FOLLOWER",
          cluster.getNode(1).getState() == NodeState::FOLLOWER);

    check("Third node starts as FOLLOWER",
          cluster.getNode(2).getState() == NodeState::FOLLOWER);

    // Test 4: Reject invalid node count.
    bool invalidCountRejected = false;

    try {
        RaftCluster invalidCluster(0);
    } catch (const std::invalid_argument&) {
        invalidCountRejected = true;
    }

    check("Reject zero-node cluster", invalidCountRejected);

    // Test 5: Reject invalid node index.
    bool invalidIndexRejected = false;

    try {
        cluster.getNode(3);
    } catch (const std::out_of_range&) {
        invalidIndexRejected = true;
    }

    check("Reject invalid node index", invalidIndexRejected);

    // Test 6: A candidate should win with a majority.
    RaftCluster electionCluster(3);

    bool electionWon = electionCluster.runElection(0);

    check("Candidate wins election with majority",
          electionWon);

    // Test 7: Winning candidate should become leader.
    check("Winning candidate becomes LEADER",
          electionCluster.getNode(0).getState() == NodeState::LEADER);

    // Test 8: Other nodes should remain followers.
    check("Other nodes remain FOLLOWERS",
          electionCluster.getNode(1).getState() == NodeState::FOLLOWER &&
          electionCluster.getNode(2).getState() == NodeState::FOLLOWER);

    // Test 9: Candidate with an outdated log should lose.
    RaftCluster outdatedCluster(3);

    // Give the followers newer terms and log information.
    outdatedCluster.getNode(1).becomeFollower(2);
    outdatedCluster.getNode(1).updateLogInfo(5, 2);

    outdatedCluster.getNode(2).becomeFollower(2);
    outdatedCluster.getNode(2).updateLogInfo(5, 2);

    bool outdatedElectionWon = outdatedCluster.runElection(0);

    check("Reject election from candidate with outdated log",
          !outdatedElectionWon);

    // Test 10: Failed candidate should not become leader.
    check("Failed candidate does not become LEADER",
          outdatedCluster.getNode(0).getState() == NodeState::FOLLOWER);

    // Test 11: Candidate should step down after discovering a higher term.
    check("Candidate updates to the higher term",
          outdatedCluster.getNode(0).getCurrentTerm() == 2);

    // Test 12: Candidate should remain a follower after stepping down.
    check("Candidate steps down to FOLLOWER",
          outdatedCluster.getNode(0).getState() == NodeState::FOLLOWER);

    // Test 13: Candidate should clear its old vote after higher term.
    check("Candidate clears its old vote",
          outdatedCluster.getNode(0).getVotedFor() == -1);

    // Print test summary.
    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << "\n";
    std::cout << "Failed: " << failed << "\n";

    return failed == 0 ? 0 : 1;
}
