


#include <iostream>
#include <stdexcept>

#include "raft/raft_node.h"

int main() {
    int passed = 0;
    int failed = 0;

    auto check = [&](const char* name, bool condition) {
        if (condition) {
            std::cout << "[PASS] " << name << '\n';
            passed++;
        } else {
            std::cout << "[FAIL] " << name << '\n';
            failed++;
        }
    };

    std::cout << "===== RaftKV Node Tests =====\n\n";

    // Node creation tests.
    RaftNode node1(1);

    check("Create Raft node", node1.getNodeId() == 1);
    check("Initial state is FOLLOWER",
          node1.getState() == NodeState::FOLLOWER);
    check("Initial term is zero",
          node1.getCurrentTerm() == 0);
    check("Initial vote is empty",
          node1.getVotedFor() == -1);

    // State transition tests.
    node1.becomeCandidate();

    check("Become candidate and vote for self",
          node1.getState() == NodeState::CANDIDATE &&
          node1.getVotedFor() == 1);

    node1.becomeLeader();

    check("Become leader",
          node1.getState() == NodeState::LEADER);

    node1.becomeFollower(5);

    check("Become follower with higher term",
          node1.getState() == NodeState::FOLLOWER &&
          node1.getCurrentTerm() == 5 &&
          node1.getVotedFor() == -1);

    // Voting tests.
    std::cout << "\n===== Raft Voting Tests =====\n\n";

    RaftNode voter(2);

    VoteResponse response = voter.requestVote(1, 1, 0, 0);

    check("Grant vote to first candidate",
          response.voteGranted);

    check("Return correct term in voting response",
          response.term == 1);

    check("Record candidate vote",
          voter.getVotedFor() == 1);

    response = voter.requestVote(3, 1, 0, 0);

    check("Reject second candidate in same term",
          !response.voteGranted);

    response = voter.requestVote(1, 1, 0, 0);

    check("Allow repeat request from same candidate",
          response.voteGranted);

    response = voter.requestVote(3, 0, 0, 0);

    check("Reject outdated term",
          !response.voteGranted);

    check("Return current term when rejecting outdated request",
          response.term == 1);

    response = voter.requestVote(3, 2, 0, 0);

    check("Accept candidate in newer term",
          response.voteGranted);

    check("Update term after newer request",
          voter.getCurrentTerm() == 2);

    check("Update recorded vote",
          voter.getVotedFor() == 3);

    response = voter.requestVote(0, 3, 0, 0);

    check("Reject invalid candidate ID",
          !response.voteGranted);

    // Leader state tests.
    std::cout << "\n===== Leader State Tests =====\n\n";

    RaftNode leaderTest(4);

    bool exceptionThrown = false;

    try {
        leaderTest.becomeLeader();
    } catch (const std::logic_error&) {
        exceptionThrown = true;
    }

    check("Reject direct follower-to-leader transition",
          exceptionThrown);

    // Log freshness tests.
    std::cout << "\n===== Log Freshness Tests =====\n\n";

    RaftNode logVoter(5);

    logVoter.becomeFollower(3);
    logVoter.updateLogInfo(5, 3);

    check("Store latest log information",
          logVoter.getLastLogIndex() == 5 &&
          logVoter.getLastLogTerm() == 3);

    response = logVoter.requestVote(6, 3, 4, 4);

    check("Accept candidate with newer log term",
          response.voteGranted);

    RaftNode longerLogVoter(7);

    longerLogVoter.becomeFollower(3);
    longerLogVoter.updateLogInfo(5, 3);

    response = longerLogVoter.requestVote(8, 3, 6, 3);

    check("Accept candidate with longer log in same term",
          response.voteGranted);

    RaftNode olderLogVoter(9);

    olderLogVoter.becomeFollower(3);
    olderLogVoter.updateLogInfo(5, 3);

    response = olderLogVoter.requestVote(10, 3, 4, 2);

    check("Reject candidate with older log term",
          !response.voteGranted);

    RaftNode shorterLogVoter(11);

    shorterLogVoter.becomeFollower(3);
    shorterLogVoter.updateLogInfo(5, 3);

    response = shorterLogVoter.requestVote(12, 3, 4, 3);

    check("Reject candidate with shorter log in same term",
          !response.voteGranted);

    // Higher-term step-down tests.
    std::cout << "\n===== Higher-Term Step-Down Tests =====\n\n";

    RaftNode higherTermLeader(13);

    higherTermLeader.becomeCandidate();
    higherTermLeader.becomeLeader();

    response = higherTermLeader.requestVote(14, 2, 0, 0);

    check("Leader steps down after receiving higher-term request",
          higherTermLeader.getState() == NodeState::FOLLOWER);

    check("Leader updates to higher term",
          higherTermLeader.getCurrentTerm() == 2);

    check("Leader grants vote in the new term",
          response.voteGranted &&
          higherTermLeader.getVotedFor() == 14);

    // Verify step-down happens even if the candidate's log is outdated.
    RaftNode outdatedRequestLeader(15);

    outdatedRequestLeader.becomeCandidate();
    outdatedRequestLeader.becomeLeader();
    outdatedRequestLeader.updateLogInfo(5, 1);

    response = outdatedRequestLeader.requestVote(16, 2, 1, 0);

    check("Reject higher-term request with outdated log",
          !response.voteGranted);

    check("Step down even when higher-term request is rejected",
          outdatedRequestLeader.getState() == NodeState::FOLLOWER);

    check("Update term even when vote is rejected",
          outdatedRequestLeader.getCurrentTerm() == 2);

    check("Clear previous vote in higher term",
          outdatedRequestLeader.getVotedFor() == -1);

    // Final summary.
    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
