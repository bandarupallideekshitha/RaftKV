


#include <iostream>
#include <stdexcept>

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

    // Basic node tests.
    RaftNode node(1);

    check("Create Raft node", node.getNodeId() == 1);

    check("Initial state is FOLLOWER",
          node.getState() == NodeState::FOLLOWER);

    check("Initial term is zero",
          node.getCurrentTerm() == 0);

    check("Initial vote is empty",
          node.getVotedFor() == -1);

    node.becomeCandidate();

    check("Become candidate and vote for self",
          node.getState() == NodeState::CANDIDATE &&
          node.getCurrentTerm() == 1 &&
          node.getVotedFor() == 1);

    node.becomeLeader();

    check("Become leader",
          node.getState() == NodeState::LEADER);

    node.becomeFollower(2);

    check("Become follower with higher term",
          node.getState() == NodeState::FOLLOWER &&
          node.getCurrentTerm() == 2 &&
          node.getVotedFor() == -1);

    // Voting tests.
    std::cout << "\n===== Raft Voting Tests =====\n\n";

    RaftNode voter(10);

    VoteResponse firstVote = voter.requestVote(20, 1, 0, 0);

    check("Grant vote to first candidate",
          firstVote.voteGranted);

    check("Return correct term in voting response",
          firstVote.term == 1);

    check("Record candidate vote",
          voter.getVotedFor() == 20);

    VoteResponse secondVote = voter.requestVote(30, 1, 0, 0);

    check("Reject second candidate in same term",
          !secondVote.voteGranted);

    VoteResponse repeatedVote = voter.requestVote(20, 1, 0, 0);

    check("Allow repeat request from same candidate",
          repeatedVote.voteGranted);

    VoteResponse outdatedVote = voter.requestVote(30, 0, 0, 0);

    check("Reject outdated term",
          !outdatedVote.voteGranted);

    check("Return current term when rejecting outdated request",
          outdatedVote.term == 1);

    VoteResponse newerVote = voter.requestVote(30, 2, 0, 0);

    check("Accept candidate in newer term",
          newerVote.voteGranted);

    check("Update term after newer request",
          voter.getCurrentTerm() == 2);

    check("Update recorded vote",
          voter.getVotedFor() == 30);

    // Invalid candidate test.
    VoteResponse invalidVote = voter.requestVote(0, 3, 0, 0);

    check("Reject invalid candidate ID",
          !invalidVote.voteGranted);

    // Leader transition test.
    std::cout << "\n===== Leader State Tests =====\n\n";

    RaftNode follower(40);

    bool invalidLeaderTransitionRejected = false;

    try {
        follower.becomeLeader();
    } catch (const std::logic_error&) {
        invalidLeaderTransitionRejected = true;
    }

    check("Reject direct follower-to-leader transition",
          invalidLeaderTransitionRejected);

    // Log freshness tests.
    std::cout << "\n===== Log Freshness Tests =====\n\n";

    RaftNode logVoter(100);

    logVoter.becomeFollower(3);
    logVoter.updateLogInfo(5, 3);

    check("Store latest log information",
          logVoter.getLastLogIndex() == 5 &&
          logVoter.getLastLogTerm() == 3);

    VoteResponse newerLogVote =
        logVoter.requestVote(200, 4, 1, 4);

    check("Accept candidate with newer log term",
          newerLogVote.voteGranted);

    RaftNode indexVoter(101);

    indexVoter.becomeFollower(3);
    indexVoter.updateLogInfo(5, 3);

    VoteResponse longerLogVote =
        indexVoter.requestVote(201, 4, 6, 3);

    check("Accept candidate with longer log in same term",
          longerLogVote.voteGranted);

    RaftNode outdatedVoter(102);

    outdatedVoter.becomeFollower(3);
    outdatedVoter.updateLogInfo(5, 3);

    VoteResponse olderLogVote =
        outdatedVoter.requestVote(202, 4, 10, 2);

    check("Reject candidate with older log term",
          !olderLogVote.voteGranted);

    VoteResponse shorterLogVote =
        outdatedVoter.requestVote(203, 4, 4, 3);

    check("Reject candidate with shorter log in same term",
          !shorterLogVote.voteGranted);

    // Test summary.
    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << "\n";
    std::cout << "Failed: " << failed << "\n";

    return failed == 0 ? 0 : 1;
}
