

#include <iostream>

#include "raft/raft_node.h"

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

    std::cout << "===== RaftKV Node Tests =====\n\n";

    // Basic node tests
    RaftNode node(1);

    check("Create Raft node", node.getNodeId() == 1);
    check("Initial state is FOLLOWER",
          node.getState() == NodeState::FOLLOWER);
    check("Initial term is zero", node.getCurrentTerm() == 0);
    check("Initial vote is empty", node.getVotedFor() == -1);

    node.becomeCandidate();

    check("Become candidate and vote for self",
          node.getState() == NodeState::CANDIDATE &&
          node.getCurrentTerm() == 1 &&
          node.getVotedFor() == 1);

    node.becomeLeader();

    check("Become leader", node.getState() == NodeState::LEADER);

    node.becomeFollower(2);

    check("Become follower with higher term",
          node.getState() == NodeState::FOLLOWER &&
          node.getCurrentTerm() == 2 &&
          node.getVotedFor() == -1);

    // Voting tests
    std::cout << "\n===== Raft Voting Tests =====\n\n";

    RaftNode voter(10);

    check("Grant vote to first candidate",
          voter.requestVote(20, 1));

    check("Record candidate vote",
          voter.getVotedFor() == 20);

    check("Reject second candidate in same term",
          !voter.requestVote(30, 1));

    check("Allow repeat request from same candidate",
          voter.requestVote(20, 1));

    check("Reject outdated term",
          !voter.requestVote(30, 0));

    check("Accept candidate in newer term",
          voter.requestVote(30, 2));

    check("Update term after newer request",
          voter.getCurrentTerm() == 2);

    check("Update recorded vote",
          voter.getVotedFor() == 30);

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << "\n";
    std::cout << "Failed: " << failed << "\n";

    return failed == 0 ? 0 : 1;
}
