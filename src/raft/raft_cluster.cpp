



#include "raft/raft_cluster.h"

#include <stdexcept>

RaftCluster::RaftCluster(int numberOfNodes)
    : simulatedTime(0) {

    if (numberOfNodes <= 0) {
        throw std::invalid_argument(
            "Cluster must contain at least one node."
        );
    }

    for (int i = 0; i < numberOfNodes; i++) {
        int nodeId = i + 1;

        nodes.emplace_back(nodeId);
        network.registerNode(nodeId);

        lastHeartbeatReceivedAt.push_back(0);
        lastHeartbeatSentAt.push_back(0);

        // Give each node a different election timeout.
        electionTimeouts.push_back(
            BASE_ELECTION_TIMEOUT + (i * 2)
        );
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

bool RaftCluster::runElection(int candidateIndex) {

    RaftNode& candidate = getNode(candidateIndex);

    if (!network.isNodeAvailable(candidate.getNodeId())) {
        return false;
    }

    candidate.becomeCandidate();

    int votesReceived = 1;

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
                otherNode.getNodeId(), request)) {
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

        // Granting a vote resets this follower's election timer.
        if (response.voteGranted) {
            lastHeartbeatReceivedAt[i] = simulatedTime;
        }
    }

    // Step 3: Collect vote responses.
    std::uint64_t highestTerm = candidate.getCurrentTerm();

    for (int i = 0; i < getNodeCount() - 1; i++) {

        RequestVoteResponseMessage response{};

        if (!network.receiveVoteResponse(
                candidate.getNodeId(), response)) {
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
        lastHeartbeatReceivedAt[candidateIndex] = simulatedTime;
        return false;
    }

    // Step 5: Become leader only with a majority.
    if (votesReceived >= majority) {

        candidate.becomeLeader();

        lastHeartbeatSentAt[candidateIndex] = simulatedTime;

        // Reset timers after a successful election.
        for (int i = 0; i < getNodeCount(); i++) {
            if (network.isNodeAvailable(nodes[i].getNodeId())) {
                lastHeartbeatReceivedAt[i] = simulatedTime;
            }
        }

        return true;
    }

    candidate.becomeFollower(candidate.getCurrentTerm());

    lastHeartbeatReceivedAt[candidateIndex] = simulatedTime;

    return false;
}

// Send periodic heartbeats from available leaders.
void RaftCluster::sendHeartbeats() {

    for (int i = 0; i < getNodeCount(); i++) {

        RaftNode& leader = nodes[i];

        if (leader.getState() != NodeState::LEADER) {
            continue;
        }

        if (!network.isNodeAvailable(leader.getNodeId())) {
            continue;
        }

        if (simulatedTime - lastHeartbeatSentAt[i]
            < HEARTBEAT_INTERVAL) {
            continue;
        }

        for (int j = 0; j < getNodeCount(); j++) {

            if (i == j) {
                continue;
            }

            // An empty entries vector represents a heartbeat.
            AppendEntriesMessage heartbeat{
                leader.getNodeId(),
                nodes[j].getNodeId(),
                leader.getCurrentTerm(),
                leader.getLastLogIndex(),
                leader.getLastLogTerm(),
                {},
                0
            };

            network.sendAppendEntries(heartbeat);
        }

        lastHeartbeatSentAt[i] = simulatedTime;
    }
}

// Process heartbeat messages and their responses.
void RaftCluster::processHeartbeats() {

    // Step 1: Followers receive heartbeats.
    for (int i = 0; i < getNodeCount(); i++) {

        RaftNode& follower = nodes[i];

        if (!network.isNodeAvailable(follower.getNodeId())) {
            continue;
        }

        AppendEntriesMessage heartbeat{};

        while (network.receiveAppendEntries(
            follower.getNodeId(), heartbeat)) {

            AppendEntriesResponseMessage response =
                follower.handleAppendEntries(heartbeat);

            network.sendAppendEntriesResponse(response);

            if (response.success) {
                lastHeartbeatReceivedAt[i] = simulatedTime;
            }
        }
    }

    // Step 2: Leaders receive heartbeat responses.
    for (int i = 0; i < getNodeCount(); i++) {

        RaftNode& node = nodes[i];

        if (!network.isNodeAvailable(node.getNodeId())) {
            continue;
        }

        AppendEntriesResponseMessage response{};

        while (network.receiveAppendEntriesResponse(
            node.getNodeId(), response)) {

            if (response.term > node.getCurrentTerm()) {
                node.becomeFollower(response.term);
                lastHeartbeatReceivedAt[i] = simulatedTime;
            }
        }
    }
}

// Advance the simulated clock.
void RaftCluster::advanceTime(std::uint64_t timeUnits) {

    for (std::uint64_t tick = 0; tick < timeUnits; tick++) {

        simulatedTime++;

        // Send and process periodic heartbeats.
        sendHeartbeats();
        processHeartbeats();

        // Check whether available followers have timed out.
        for (int i = 0; i < getNodeCount(); i++) {

            RaftNode& node = nodes[i];

            if (!network.isNodeAvailable(node.getNodeId())) {
                continue;
            }

            if (node.getState() == NodeState::LEADER) {
                continue;
            }

            std::uint64_t elapsedTime =
                simulatedTime - lastHeartbeatReceivedAt[i];

            if (elapsedTime >= electionTimeouts[i]) {

                // Start an election after timeout.
                runElection(i);
            }
        }
    }
}

std::uint64_t RaftCluster::getSimulatedTime() const {
    return simulatedTime;
}
