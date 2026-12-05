
#include <iostream>

#include "raft/raft_node.h"

int main() {
    int passed = 0;
    int failed = 0;

    std::cout << "===== RaftKV Node Tests =====\n\n";

    // Test 1: Create a Raft node.
    RaftNode node(1);

    if (node.getNodeId() == 1) {
        std::cout << "[PASS] Create Raft node\n";
        passed++;
    } else {
        std::cout << "[FAIL] Create Raft node\n";
        failed++;
    }

    // Test 2: Initial state should be FOLLOWER.
    if (node.getState() == NodeState::FOLLOWER) {
        std::cout << "[PASS] Initial state is FOLLOWER\n";
        passed++;
    } else {
        std::cout << "[FAIL] Initial state is FOLLOWER\n";
        failed++;
    }

    // Test 3: Initial term should be zero.
    if (node.getCurrentTerm() == 0) {
        std::cout << "[PASS] Initial term is zero\n";
        passed++;
    } else {
        std::cout << "[FAIL] Initial term is zero\n";
        failed++;
    }

    // Test 4: Node should initially have no vote.
    if (node.getVotedFor() == -1) {
        std::cout << "[PASS] Initial vote is empty\n";
        passed++;
    } else {
        std::cout << "[FAIL] Initial vote is empty\n";
        failed++;
    }

    // Test 5: Become a candidate.
    node.becomeCandidate();

    if (node.getState() == NodeState::CANDIDATE &&
        node.getCurrentTerm() == 1 &&
        node.getVotedFor() == 1) {
        std::cout << "[PASS] Become candidate and vote for self\n";
        passed++;
    } else {
        std::cout << "[FAIL] Become candidate and vote for self\n";
        failed++;
    }

    // Test 6: Become a leader.
    node.becomeLeader();

    if (node.getState() == NodeState::LEADER) {
        std::cout << "[PASS] Become leader\n";
        passed++;
    } else {
        std::cout << "[FAIL] Become leader\n";
        failed++;
    }

    // Test 7: Become a follower with a higher term.
    node.becomeFollower(2);

    if (node.getState() == NodeState::FOLLOWER &&
        node.getCurrentTerm() == 2 &&
        node.getVotedFor() == -1) {
        std::cout << "[PASS] Become follower with higher term\n";
        passed++;
    } else {
        std::cout << "[FAIL] Become follower with higher term\n";
        failed++;
    }

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << "\n";
    std::cout << "Failed: " << failed << "\n";

    return failed == 0 ? 0 : 1;
}
