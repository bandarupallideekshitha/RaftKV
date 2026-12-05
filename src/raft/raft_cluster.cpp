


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
        network.registerNode(i);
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

// Change node availability using its index.
void RaftCluster::setNodeAvailability(
    int nodeIndex,
    bool available
) {
    RaftNode& node = getNode(nodeIndex);

    network.setNodeAvailability(
        node.getNodeId(),
        available
    );
}

// Run an election using simulated network messages.
bool RaftCluster::runElection(int candidateIndex) {

    RaftNode& candidate = getNode(candidateIndex);

    // An unavailable candidate cannot start an election.
    if (!network.isNodeAvailable(candidate.getNodeId())) {
        return false;
    }

    // Start a new election.
    candidate.becomeCandidate();

    int votesReceived = 1;

    // Calculate the required majority.
    int majority = (getNodeCount() / 2) + 1;

    // Step 1: Send vote requests.
    for (int i = 0; i < getNodeCount(); i++) {

        if (i == candidateIndex) {
            continue;
        }

        RequestVoteMessage request{
            candidate.getNodeId(),
            nodes[i].getNodeId(),
            candidate.getCurrentTerm(),
            candidate.getLastLogIndex(),
            candidate.getLastLogTerm()
        };

        network.sendVoteRequest(request);
    }

    // Step 2: Followers receive and process requests.
    for (int i = 0; i < getNodeCount(); i++) {

        if (i == candidateIndex) {
            continue;
        }

        RaftNode& otherNode = nodes[i];

        RequestVoteMessage request{};

        if (!network.receiveVoteRequest(
                otherNode.getNodeId(),
                request
            )) {
            continue;
        }

        VoteResponse response = otherNode.requestVote(
            request.from,
            request.term,
            request.lastLogIndex,
            request.lastLogTerm
        );

        RequestVoteResponseMessage responseMessage{
            otherNode.getNodeId(),
            request.from,
            response.term,
            response.voteGranted
        };

        network.sendVoteResponse(responseMessage);
    }

    // Step 3: Collect vote responses.
    std::uint64_t highestTerm = candidate.getCurrentTerm();

    for (int i = 0; i < getNodeCount() - 1; i++) {

        RequestVoteResponseMessage response{};

        if (!network.receiveVoteResponse(
                candidate.getNodeId(),
                response
            )) {
            continue;
        }

        if (response.term > highestTerm) {
            highestTerm = response.term;
        }

        if (response.voteGranted) {
            votesReceived++;
        }
    }

    // Step 4: Step down if a higher term is discovered.
    if (highestTerm > candidate.getCurrentTerm()) {
        candidate.becomeFollower(highestTerm);
        return false;
    }

    // Step 5: Become leader only with a majority.
    if (votesReceived >= majority) {
        candidate.becomeLeader();
        return true;
    }

    // Election failed.
    candidate.becomeFollower(candidate.getCurrentTerm());

    return false;
}
