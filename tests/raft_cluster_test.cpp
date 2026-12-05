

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

    // Test 3: All nodes initially start as followers.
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

    // Test 6: Candidate wins with a majority.
    RaftCluster electionCluster(3);

    bool electionWon = electionCluster.runElection(0);

    check("Candidate wins election with majority",
          electionWon);

    // Test 7: Winning candidate becomes leader.
    check("Winning candidate becomes LEADER",
          electionCluster.getNode(0).getState() == NodeState::LEADER);

    // Test 8: Other nodes remain followers.
    check("Other nodes remain FOLLOWERS",
          electionCluster.getNode(1).getState() == NodeState::FOLLOWER &&
          electionCluster.getNode(2).getState() == NodeState::FOLLOWER);

    // Test 9: Candidate with outdated log loses.
    RaftCluster outdatedCluster(3);

    outdatedCluster.getNode(1).becomeFollower(2);
    outdatedCluster.getNode(1).updateLogInfo(5, 2);

    outdatedCluster.getNode(2).becomeFollower(2);
    outdatedCluster.getNode(2).updateLogInfo(5, 2);

    bool outdatedElectionWon = outdatedCluster.runElection(0);

    check("Reject election from candidate with outdated log",
          !outdatedElectionWon);

    // Test 10: Failed candidate does not become leader.
    check("Failed candidate does not become LEADER",
          outdatedCluster.getNode(0).getState() == NodeState::FOLLOWER);

    // Test 11: Candidate discovers higher term.
    check("Candidate updates to the higher term",
          outdatedCluster.getNode(0).getCurrentTerm() == 2);

    // Test 12: Candidate steps down.
    check("Candidate steps down to FOLLOWER",
          outdatedCluster.getNode(0).getState() == NodeState::FOLLOWER);

    // Test 13: Candidate clears its old vote.
    check("Candidate clears its old vote",
          outdatedCluster.getNode(0).getVotedFor() == -1);

    // Test 14: Election succeeds with one unavailable follower.
    RaftCluster oneUnavailableCluster(3);

    oneUnavailableCluster.setNodeAvailability(2, false);

    bool oneUnavailableElection =
        oneUnavailableCluster.runElection(0);

    check("Election succeeds with one unavailable follower",
          oneUnavailableElection);

    check("Candidate becomes LEADER with one unavailable follower",
          oneUnavailableCluster.getNode(0).getState() ==
          NodeState::LEADER);

    // Test 15: Election fails when two followers are unavailable.
    RaftCluster twoUnavailableCluster(3);

    twoUnavailableCluster.setNodeAvailability(1, false);
    twoUnavailableCluster.setNodeAvailability(2, false);

    bool twoUnavailableElection =
        twoUnavailableCluster.runElection(0);

    check("Election fails with two unavailable followers",
          !twoUnavailableElection);

    check("Candidate remains FOLLOWER without majority",
          twoUnavailableCluster.getNode(0).getState() ==
          NodeState::FOLLOWER);

    // Test 16: An unavailable candidate cannot start an election.
    RaftCluster unavailableCandidateCluster(3);

    unavailableCandidateCluster.setNodeAvailability(0, false);

    bool unavailableCandidateElection =
        unavailableCandidateCluster.runElection(0);

    check("Unavailable candidate cannot start election",
          !unavailableCandidateElection);

    check("Unavailable candidate remains FOLLOWER",
          unavailableCandidateCluster.getNode(0).getState() ==
          NodeState::FOLLOWER);

    // Test 17: Reject invalid availability index.
    bool invalidAvailabilityIndexRejected = false;

    try {
        cluster.setNodeAvailability(3, false);
    } catch (const std::out_of_range&) {
        invalidAvailabilityIndexRejected = true;
    }

    check("Reject invalid availability index",
          invalidAvailabilityIndexRejected);

    // Test 18: Simulated clock starts at zero.
    RaftCluster clockCluster(3);

    check("Simulated clock starts at zero",
          clockCluster.getSimulatedTime() == 0);

    // Test 19: Simulated clock advances.
    clockCluster.advanceTime(3);

    check("Simulated clock advances by three units",
          clockCluster.getSimulatedTime() == 3);

    // Test 20: Zero-time advance does not change clock.
    clockCluster.advanceTime(0);

    check("Zero-time advance does not change clock",
          clockCluster.getSimulatedTime() == 3);

    // Test 21: Elect a leader for heartbeat testing.
    RaftCluster heartbeatCluster(3);

    bool heartbeatElection = heartbeatCluster.runElection(0);

    check("Elect leader for heartbeat test",
          heartbeatElection);

    // Test 22: Followers remain followers while receiving heartbeats.
    heartbeatCluster.advanceTime(12);

    check("Follower remains FOLLOWER while receiving heartbeats",
          heartbeatCluster.getNode(1).getState() ==
              NodeState::FOLLOWER &&
          heartbeatCluster.getNode(2).getState() ==
              NodeState::FOLLOWER);

    // Test 23: Leader remains leader while available.
    check("Leader remains LEADER while available",
          heartbeatCluster.getNode(0).getState() ==
          NodeState::LEADER);

    // Test 24: Election starts after follower timeout.
    RaftCluster timeoutCluster(3);

    timeoutCluster.advanceTime(5);

    check("Election starts after follower timeout",
          timeoutCluster.getNode(0).getState() ==
          NodeState::LEADER);

    // Test 25: Initial leader election succeeds.
    RaftCluster failureCluster(3);

    bool initialElection = failureCluster.runElection(0);

    check("Initial leader election succeeds",
          initialElection);

    // Allow followers to receive heartbeats.
    failureCluster.advanceTime(4);

    // Test 26: Make the leader unavailable.
    failureCluster.setNodeAvailability(0, false);

    // Wait for node 2 (index 1) to reach its timeout.
    failureCluster.advanceTime(7);

    check("New leader elected after old leader failure",
          failureCluster.getNode(1).getState() ==
          NodeState::LEADER);

    // Test 27: Restore the old leader.
    failureCluster.setNodeAvailability(0, true);

    failureCluster.advanceTime(2);

    check("Recovered old leader steps down",
          failureCluster.getNode(0).getState() ==
          NodeState::FOLLOWER);

    // Leader-side log replication tests.
    std::cout << "\n===== Leader Log Replication Tests =====\n\n";

    RaftCluster writeCluster(3);

    bool writeElection = writeCluster.runElection(0);

    check("Elect leader for write test",
          writeElection);

    // Test 28: Submit a PUT command.
    bool putResult = writeCluster.submitCommand(
        0,
        LogOperation::PUT,
        "name",
        "Alice"
    );

    check("Leader accepts and commits a PUT command",
          putResult);

    // Test 29: Leader stores its own entry.
    check("Leader stores the new log entry",
          writeCluster.getNode(0).getLogEntries().size() == 1 &&
          writeCluster.getNode(0).getLogEntries()[0].key == "name" &&
          writeCluster.getNode(0).getLogEntries()[0].value == "Alice");

    // Test 30: First follower receives the entry.
    check("First follower receives replicated entry",
          writeCluster.getNode(1).getLogEntries().size() == 1 &&
          writeCluster.getNode(1).getLogEntries()[0].key == "name");

    // Test 31: Second follower receives the entry.
    check("Second follower receives replicated entry",
          writeCluster.getNode(2).getLogEntries().size() == 1 &&
          writeCluster.getNode(2).getLogEntries()[0].key == "name");

    // Test 32: Majority replication commits the entry.
    check("Leader commits entry after majority replication",
          writeCluster.getNode(0).getCommitIndex() == 1);

    // Test 33: Leader informs followers about commitment.
    check("Followers receive updated commit index",
          writeCluster.getNode(1).getCommitIndex() == 1 &&
          writeCluster.getNode(2).getCommitIndex() == 1);

    // Verify that all three nodes apply the committed PUT.
    std::string valueOnNode1;
    std::string valueOnNode2;
    std::string valueOnNode3;

    check("Leader applies committed PUT to its state machine",
          writeCluster.getNode(0).getValue("name", valueOnNode1) &&
          valueOnNode1 == "Alice");

    check("First follower applies committed PUT",
          writeCluster.getNode(1).getValue("name", valueOnNode2) &&
          valueOnNode2 == "Alice");

    check("Second follower applies committed PUT",
          writeCluster.getNode(2).getValue("name", valueOnNode3) &&
          valueOnNode3 == "Alice");
    // Test 34: Submit a DELETE command.
    bool deleteResult = writeCluster.submitCommand(
        0,
        LogOperation::DELETE,
        "name"
    );

    check("Leader accepts and commits a DELETE command",
          deleteResult);

    check("DELETE entry is stored in leader log",
          writeCluster.getNode(0).getLogEntries().size() == 2 &&
          writeCluster.getNode(0).getLogEntries()[1].operation ==
              LogOperation::DELETE);

    check("DELETE entry is replicated to followers",
          writeCluster.getNode(1).getLogEntries().size() == 2 &&
          writeCluster.getNode(2).getLogEntries().size() == 2);

    check("Commit index advances after DELETE replication",
          writeCluster.getNode(0).getCommitIndex() == 2);

    // Verify that all three nodes apply the committed DELETE.
    check("Leader applies committed DELETE",
          !writeCluster.getNode(0).getValue("name", valueOnNode1));

    check("First follower applies committed DELETE",
          !writeCluster.getNode(1).getValue("name", valueOnNode2));

    check("Second follower applies committed DELETE",
          !writeCluster.getNode(2).getValue("name", valueOnNode3));
    // Test 35: Reject a write submitted to a follower.
    bool followerWriteResult = writeCluster.submitCommand(
        1,
        LogOperation::PUT,
        "city",
        "Hyderabad"
    );

    check("Reject write submitted to a follower",
          !followerWriteResult);

    // Test 36: Reject an empty key.
    bool emptyKeyResult = writeCluster.submitCommand(
        0,
        LogOperation::PUT,
        "",
        "value"
    );

    check("Reject client command with empty key",
          !emptyKeyResult);

    // Test 37: Reject an invalid operation.
    bool invalidOperationResult = writeCluster.submitCommand(
        0,
        static_cast<LogOperation>(99),
        "key",
        "value"
    );

    check("Reject client command with invalid operation",
          !invalidOperationResult);

    // Test 38: Reject a write when the leader is unavailable.
    RaftCluster unavailableLeaderWriteCluster(3);

    bool unavailableWriteElection =
        unavailableLeaderWriteCluster.runElection(0);

    unavailableLeaderWriteCluster.setNodeAvailability(0, false);

    bool unavailableWriteResult =
        unavailableLeaderWriteCluster.submitCommand(
            0,
            LogOperation::PUT,
            "name",
            "Alice"
        );

    check("Elect leader before unavailable-leader write test",
          unavailableWriteElection);

    check("Reject write when leader is unavailable",
          !unavailableWriteResult);

    // Test 39: A command without a majority remains uncommitted.
    RaftCluster noMajorityWriteCluster(3);

    bool noMajorityElection =
        noMajorityWriteCluster.runElection(0);

    noMajorityWriteCluster.setNodeAvailability(1, false);
    noMajorityWriteCluster.setNodeAvailability(2, false);

    bool noMajorityResult =
        noMajorityWriteCluster.submitCommand(
            0,
            LogOperation::PUT,
            "course",
            "C++"
        );

    check("Elect leader before no-majority write test",
          noMajorityElection);

    check("Do not report success without a majority",
          !noMajorityResult);

    check("Keep uncommitted entry in leader log",
          noMajorityWriteCluster.getNode(0).getLogEntries().size() == 1);

    check("Do not advance commit index without a majority",
          noMajorityWriteCluster.getNode(0).getCommitIndex() == 0);

    // Verify that uncommitted entries are not applied.
    std::string uncommittedValue;

    check("Uncommitted PUT is not applied to leader database",
          !noMajorityWriteCluster.getNode(0).getValue(
              "course", uncommittedValue));

    check("Uncommitted PUT is not applied to first follower",
          !noMajorityWriteCluster.getNode(1).getValue(
              "course", uncommittedValue));

    check("Uncommitted PUT is not applied to second follower",
          !noMajorityWriteCluster.getNode(2).getValue(
              "course", uncommittedValue));
    // Final summary.
    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << "\n";
    std::cout << "Failed: " << failed << "\n";

    return failed == 0 ? 0 : 1;
}

