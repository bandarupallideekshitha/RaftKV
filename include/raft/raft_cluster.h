
#ifndef RAFT_CLUSTER_H
#define RAFT_CLUSTER_H

#include <cstdint>
#include <string>
#include <vector>

#include "raft/raft_node.h"
#include "network/simulated_network.h"

class RaftCluster {
private:
    // Stores all Raft nodes.
    std::vector<RaftNode> nodes;

    // Handles communication between nodes.
    SimulatedNetwork network;

    // Directory used to store individual node persistence files.
    std::string persistenceDirectory;

    // Simulated clock.
    std::uint64_t simulatedTime;

    // Time when each node last received a heartbeat.
    std::vector<std::uint64_t> lastHeartbeatReceivedAt;

    // Time when each node last sent a heartbeat.
    std::vector<std::uint64_t> lastHeartbeatSentAt;

    // Election timeout assigned to each node.
    std::vector<std::uint64_t> electionTimeouts;

    // Leader replication state.
    std::vector<std::uint64_t> nextIndex;
    std::vector<std::uint64_t> matchIndex;

    static constexpr std::uint64_t HEARTBEAT_INTERVAL = 2;
    static constexpr std::uint64_t BASE_ELECTION_TIMEOUT = 5;

    void sendHeartbeats();
    void processHeartbeats();

    // Initialize replication tracking after an election.
    void initializeLeaderReplication(int leaderIndex);

    // Replicate the leader's log to available followers.
    bool replicateToFollowers(int leaderIndex);

    // Find the highest index that can be committed by a majority.
    bool updateLeaderCommitIndex(int leaderIndex);

    // Tell followers about the updated commit index.
    void notifyFollowersOfCommit(int leaderIndex);

    // Get the persistence filename for a node.
    std::string getNodePersistenceFile(int nodeId) const;

public:
    explicit RaftCluster(
        int numberOfNodes,
        const std::string& storageDirectory = ""
    );

    int getNodeCount() const;

    RaftNode& getNode(int index);
    const RaftNode& getNode(int index) const;

    void setNodeAvailability(int nodeIndex, bool available);

    // Simulate a bidirectional network partition between two nodes.
    // Arguments are zero-based cluster indexes.
    void setLinkAvailability(
        int firstNodeIndex,
        int secondNodeIndex,
        bool available
    );

    // Simulate a node crash and clear its pending messages.
    void crashNode(int nodeIndex);

    // Restart a node and restore its saved Raft state.
    void restartNode(int nodeIndex);

    bool runElection(int candidateIndex);

    // Submit a PUT or DELETE command to the leader.
    // Returns true only if the command becomes committed.
    bool submitCommand(
        int leaderIndex,
        LogOperation operation,
        const std::string& key,
        const std::string& value = ""
    );

    void advanceTime(std::uint64_t timeUnits = 1);

    std::uint64_t getSimulatedTime() const;
};

#endif
