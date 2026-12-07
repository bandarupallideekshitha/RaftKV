

#include "raft/raft_cluster.h"

#include <algorithm>
#include <filesystem>
#include <limits>
#include <stdexcept>
#include <utility>

RaftCluster::RaftCluster(
    int numberOfNodes,
    const std::string& storageDirectory
)
    : persistenceDirectory(storageDirectory),
      simulatedTime(0) {

    if (numberOfNodes <= 0) {
        throw std::invalid_argument(
            "Cluster must contain at least one node."
        );
    }

    // Create the persistence directory when disk storage is enabled.
    if (!persistenceDirectory.empty()) {
        std::error_code error;

        std::filesystem::create_directories(
            persistenceDirectory,
            error
        );

        if (error) {
            throw std::runtime_error(
                "Unable to create cluster persistence directory."
            );
        }
    }

    for (int i = 0; i < numberOfNodes; i++) {
        int nodeId = i + 1;

        nodes.emplace_back(
            nodeId,
            getNodePersistenceFile(nodeId)
        );

        network.registerNode(nodeId);

        lastHeartbeatReceivedAt.push_back(0);
        lastHeartbeatSentAt.push_back(0);

        electionTimeouts.push_back(
            BASE_ELECTION_TIMEOUT + (i * 2)
        );

        nextIndex.push_back(1);
        matchIndex.push_back(0);
    }
}

// Return the persistence filename for an individual node.
std::string RaftCluster::getNodePersistenceFile(
    int nodeId
) const {

    if (persistenceDirectory.empty()) {
        return "";
    }

    std::filesystem::path filePath =
        std::filesystem::path(persistenceDirectory) /
        ("node_" + std::to_string(nodeId) + ".raft");

    return filePath.string();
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

// Simulate a bidirectional network partition between two cluster nodes.
void RaftCluster::setLinkAvailability(
    int firstNodeIndex,
    int secondNodeIndex,
    bool available
) {
    RaftNode& firstNode = getNode(firstNodeIndex);
    RaftNode& secondNode = getNode(secondNodeIndex);

    if (firstNodeIndex == secondNodeIndex) {
        throw std::invalid_argument(
            "A node cannot be partitioned from itself."
        );
    }

    network.setLinkAvailability(
        firstNode.getNodeId(),
        secondNode.getNodeId(),
        available
    );
}

// Simulate a node crash.
void RaftCluster::crashNode(int nodeIndex) {

    RaftNode& node = getNode(nodeIndex);

    // Mark the node as unavailable.
    network.setNodeAvailability(
        node.getNodeId(),
        false
    );

    // Remove pending messages for this node.
    network.clearMessagesForNode(
        node.getNodeId()
    );
}

// Restart a crashed node using its persistent state.
void RaftCluster::restartNode(int nodeIndex) {

    // Validate the requested node index.
    getNode(nodeIndex);

    if (persistenceDirectory.empty()) {
        throw std::logic_error(
            "Node restart requires persistent cluster storage."
        );
    }

    RaftNode& oldNode = nodes[nodeIndex];

    if (network.isNodeAvailable(oldNode.getNodeId())) {
        throw std::logic_error(
            "Cannot restart a node that is already available."
        );
    }

    int nodeId = oldNode.getNodeId();

    // Clear any remaining messages before recovery.
    network.clearMessagesForNode(nodeId);

    // Construct a new node using its original persistence file.
    // Its constructor restores term, vote, log and committed state.
    RaftNode recoveredNode(
        nodeId,
        getNodePersistenceFile(nodeId)
    );

    // Replace the old node object with the recovered node.
    nodes[nodeIndex] = std::move(recoveredNode);

    // Reset election and heartbeat timers.
    lastHeartbeatReceivedAt[nodeIndex] = simulatedTime;
    lastHeartbeatSentAt[nodeIndex] = simulatedTime;

    // Force the current leader to send the recovered node
    // the log entries it needs.
    nextIndex[nodeIndex] = 1;
    matchIndex[nodeIndex] = 0;

    // Make the recovered node available again.
    network.setNodeAvailability(
        nodeId,
        true
    );
}

// Initialize replication tracking after a successful election.
void RaftCluster::initializeLeaderReplication(int leaderIndex) {

    const RaftNode& leader = nodes[leaderIndex];

    std::uint64_t initialNextIndex =
        leader.getLastLogIndex() + 1;

    for (int i = 0; i < getNodeCount(); i++) {
        nextIndex[i] = initialNextIndex;
        matchIndex[i] = 0;
    }

    // The leader already has its own log entries.
    matchIndex[leaderIndex] = leader.getLastLogIndex();
}

// Run a Raft leader election.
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

        initializeLeaderReplication(candidateIndex);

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

// Replicate the leader's complete log suffix to followers.
bool RaftCluster::replicateToFollowers(int leaderIndex) {

    RaftNode& leader = nodes[leaderIndex];

    if (leader.getState() != NodeState::LEADER ||
        !network.isNodeAvailable(leader.getNodeId())) {
        return false;
    }

    const std::uint64_t leaderLastIndex =
        leader.getLastLogIndex();

    const std::vector<LogEntry>& leaderLog =
        leader.getLogEntries();

    for (int followerIndex = 0;
         followerIndex < getNodeCount();
         followerIndex++) {

        if (followerIndex == leaderIndex) {
            continue;
        }

        RaftNode& follower = nodes[followerIndex];

        if (!network.isNodeAvailable(follower.getNodeId())) {
            continue;
        }

        // Retry with an earlier previous-log index if necessary.
        while (nextIndex[followerIndex] > 0) {

            if (leader.getState() != NodeState::LEADER) {
                return false;
            }

            std::uint64_t followerNextIndex =
                nextIndex[followerIndex];

            if (followerNextIndex > leaderLastIndex + 1) {
                followerNextIndex = leaderLastIndex + 1;
                nextIndex[followerIndex] = followerNextIndex;
            }

            std::uint64_t previousIndex =
                followerNextIndex - 1;

            std::uint64_t previousTerm = 0;

            if (previousIndex > 0) {
                previousTerm =
                    leaderLog[previousIndex - 1].term;
            }

            // Copy the entries that this follower still needs.
            std::vector<LogEntry> entriesToSend;

            for (std::uint64_t index = followerNextIndex;
                 index <= leaderLastIndex;
                 index++) {

                entriesToSend.push_back(
                    leaderLog[index - 1]
                );
            }

            AppendEntriesMessage message{
                leader.getNodeId(),
                follower.getNodeId(),
                leader.getCurrentTerm(),
                previousIndex,
                previousTerm,
                entriesToSend,
                leader.getCommitIndex()
            };

            if (!network.sendAppendEntries(message)) {
                break;
            }

            // Follower processes all pending AppendEntries messages.
            while (true) {

                AppendEntriesMessage received{};

                if (!network.receiveAppendEntries(
                        follower.getNodeId(), received)) {
                    break;
                }

                AppendEntriesResponseMessage response =
                    follower.handleAppendEntries(received);

                network.sendAppendEntriesResponse(response);

                if (response.success) {
                    lastHeartbeatReceivedAt[followerIndex] =
                        simulatedTime;
                }
            }

            // Read the response sent by this follower.
            bool receivedResponse = false;
            AppendEntriesResponseMessage followerResponse{};

            AppendEntriesResponseMessage response{};

            while (network.receiveAppendEntriesResponse(
                       leader.getNodeId(), response)) {

                if (response.from == follower.getNodeId() &&
                    response.to == leader.getNodeId()) {

                    followerResponse = response;
                    receivedResponse = true;
                }
            }

            if (!receivedResponse) {
                break;
            }

            // A higher term means this node must step down.
            if (followerResponse.term > leader.getCurrentTerm()) {
                leader.becomeFollower(followerResponse.term);
                return false;
            }

            if (leader.getState() != NodeState::LEADER) {
                return false;
            }

            if (followerResponse.success) {

                matchIndex[followerIndex] = leaderLastIndex;

                if (leaderLastIndex ==
                    std::numeric_limits<std::uint64_t>::max()) {
                    nextIndex[followerIndex] = leaderLastIndex;
                } else {
                    nextIndex[followerIndex] = leaderLastIndex + 1;
                }

                break;
            }

            // Previous log information did not match.
            if (nextIndex[followerIndex] == 1) {
                break;
            }

            nextIndex[followerIndex]--;
        }
    }

    return leader.getState() == NodeState::LEADER;
}

// Advance the leader's commit index when a majority has replicated
// an entry from the leader's current term.
bool RaftCluster::updateLeaderCommitIndex(int leaderIndex) {

    RaftNode& leader = nodes[leaderIndex];

    if (leader.getState() != NodeState::LEADER) {
        return false;
    }

    const std::uint64_t lastIndex = leader.getLastLogIndex();
    const std::vector<LogEntry>& log = leader.getLogEntries();

    const int majority = (getNodeCount() / 2) + 1;

    for (std::uint64_t index = lastIndex;
         index > leader.getCommitIndex();
         index--) {

        if (log[index - 1].term != leader.getCurrentTerm()) {
            continue;
        }

        int replicatedCount = 0;

        for (int i = 0; i < getNodeCount(); i++) {

            if (matchIndex[i] >= index) {
                replicatedCount++;
            }
        }

        if (replicatedCount >= majority) {
            leader.advanceCommitIndex(index);
            return true;
        }
    }

    return false;
}

// Send the updated commit index to followers.
void RaftCluster::notifyFollowersOfCommit(int leaderIndex) {

    RaftNode& leader = nodes[leaderIndex];

    if (leader.getState() != NodeState::LEADER) {
        return;
    }

    const std::vector<LogEntry>& leaderLog =
        leader.getLogEntries();

    for (int i = 0; i < getNodeCount(); i++) {

        if (i == leaderIndex) {
            continue;
        }

        RaftNode& follower = nodes[i];

        if (!network.isNodeAvailable(follower.getNodeId())) {
            continue;
        }

        std::uint64_t previousIndex = matchIndex[i];

        if (previousIndex > leader.getLastLogIndex()) {
            previousIndex = leader.getLastLogIndex();
        }

        std::uint64_t previousTerm = 0;

        if (previousIndex > 0) {
            previousTerm = leaderLog[previousIndex - 1].term;
        }

        AppendEntriesMessage commitMessage{
            leader.getNodeId(),
            follower.getNodeId(),
            leader.getCurrentTerm(),
            previousIndex,
            previousTerm,
            {},
            leader.getCommitIndex()
        };

        network.sendAppendEntries(commitMessage);
    }

    // Followers process commit notifications.
    for (int i = 0; i < getNodeCount(); i++) {

        if (i == leaderIndex) {
            continue;
        }

        RaftNode& follower = nodes[i];

        if (!network.isNodeAvailable(follower.getNodeId())) {
            continue;
        }

        AppendEntriesMessage message{};

        while (network.receiveAppendEntries(
                   follower.getNodeId(), message)) {

            AppendEntriesResponseMessage response =
                follower.handleAppendEntries(message);

            network.sendAppendEntriesResponse(response);
        }
    }

    // Process responses, including higher-term responses.
    AppendEntriesResponseMessage response{};

    while (network.receiveAppendEntriesResponse(
               leader.getNodeId(), response)) {

        if (response.term > leader.getCurrentTerm()) {
            leader.becomeFollower(response.term);
            lastHeartbeatReceivedAt[leaderIndex] = simulatedTime;
        }
    }
}

// Submit a client command to the leader.
bool RaftCluster::submitCommand(
    int leaderIndex,
    LogOperation operation,
    const std::string& key,
    const std::string& value
) {

    RaftNode& leader = getNode(leaderIndex);

    if (leader.getState() != NodeState::LEADER) {
        return false;
    }

    if (!network.isNodeAvailable(leader.getNodeId())) {
        return false;
    }

    if (key.empty()) {
        return false;
    }

    if (operation != LogOperation::PUT &&
        operation != LogOperation::DELETE) {
        return false;
    }

    if (leader.getLastLogIndex() ==
        std::numeric_limits<std::uint64_t>::max()) {
        return false;
    }

    LogEntry entry{
        leader.getLastLogIndex() + 1,
        leader.getCurrentTerm(),
        operation,
        key,
        value
    };

    if (!leader.appendLogEntry(entry)) {
        return false;
    }

    // The leader has its own copy of the entry.
    matchIndex[leaderIndex] = entry.index;
    nextIndex[leaderIndex] = entry.index + 1;

    // Replicate the entry to followers.
    if (!replicateToFollowers(leaderIndex)) {
        return false;
    }

    // Attempt to commit after collecting replication responses.
    bool commitAdvanced =
        updateLeaderCommitIndex(leaderIndex);

    if (commitAdvanced) {
        notifyFollowersOfCommit(leaderIndex);
    }

    return leader.getCommitIndex() >= entry.index;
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

            AppendEntriesMessage heartbeat{
                leader.getNodeId(),
                nodes[j].getNodeId(),
                leader.getCurrentTerm(),
                leader.getLastLogIndex(),
                leader.getLastLogTerm(),
                {},
                leader.getCommitIndex()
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

        sendHeartbeats();
        processHeartbeats();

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
                runElection(i);
            }
        }
    }
}

std::uint64_t RaftCluster::getSimulatedTime() const {
    return simulatedTime;
}
