

#include "raft/raft_cluster.h"

#include <stdexcept>

RaftCluster::RaftCluster(int numberOfNodes) {
    if (numberOfNodes <= 0) {
        throw std::invalid_argument(
            "Cluster must contain at least one node."
        );
    }

    for (int i = 1; i <= numberOfNodes; i++) {
        nodes.emplace_back(i);
    }
}

int RaftCluster::getNodeCount() const {
    return static_cast<int>(nodes.size());
}

RaftNode& RaftCluster::getNode(int index) {
    if (index < 0 || index >= getNodeCount()) {
        throw std::out_of_range("Invalid node index.");
    }

    return nodes[index];
}

const RaftNode& RaftCluster::getNode(int index) const {
    if (index < 0 || index >= getNodeCount()) {
        throw std::out_of_range("Invalid node index.");
    }

    return nodes[index];
}

// Run a simulated election for the node at the given index.
bool RaftCluster::runElection(int candidateIndex) {

    // Get the candidate node.
    RaftNode& candidate = getNode(candidateIndex);

    // Start a new election.
    candidate.becomeCandidate();

    // The candidate votes for itself.
    int votesReceived = 1;

    // Calculate the majority required to win.
    int majority = (getNodeCount() / 2) + 1;

    // Ask every other node for its vote.
    for (int i = 0; i < getNodeCount(); i++) {

        // A candidate does not request a vote from itself.
        if (i == candidateIndex) {
            continue;
        }

        RaftNode& otherNode = nodes[i];

        VoteResponse response = otherNode.requestVote(
            candidate.getNodeId(),
            candidate.getCurrentTerm(),
            candidate.getLastLogIndex(),
            candidate.getLastLogTerm()
        );

        // A higher term means this candidate is outdated.
        if (response.term > candidate.getCurrentTerm()) {
            candidate.becomeFollower(response.term);
            return false;
        }

        // Count the vote if it is granted.
        if (response.voteGranted) {
            votesReceived++;
        }
    }

    // Become leader only after receiving a majority.
    if (votesReceived >= majority) {
        candidate.becomeLeader();
        return true;
    }

    // Election failed: candidate returns to follower state.
    candidate.becomeFollower(candidate.getCurrentTerm());

    return false;
}
