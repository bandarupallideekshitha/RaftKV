
#ifndef RAFT_CLUSTER_H
#define RAFT_CLUSTER_H

#include <cstdint>
#include <vector>

#include "raft/raft_node.h"
#include "network/simulated_network.h"

class RaftCluster {
private:
    // Stores all Raft nodes.
    std::vector<RaftNode> nodes;

    // Handles communication between nodes.
    SimulatedNetwork network;

    // Simulated clock.
    std::uint64_t simulatedTime;

    // Time when each node last received a heartbeat.
    std::vector<std::uint64_t> lastHeartbeatReceivedAt;

    // Time when each node last sent a heartbeat.
    std::vector<std::uint64_t> lastHeartbeatSentAt;

    // Election timeout assigned to each node.
    std::vector<std::uint64_t> electionTimeouts;

    // Heartbeat interval in simulated time units.
    static constexpr std::uint64_t HEARTBEAT_INTERVAL = 2;

    // Base election timeout.
    static constexpr std::uint64_t BASE_ELECTION_TIMEOUT = 5;

    // Send heartbeats from available leaders.
    void sendHeartbeats();

    // Process heartbeat messages received by nodes.
    void processHeartbeats();

public:
    // Create a cluster.
    explicit RaftCluster(int numberOfNodes);

    // Get the number of nodes.
    int getNodeCount() const;

    // Access nodes using their index.
    RaftNode& getNode(int index);

    const RaftNode& getNode(int index) const;

    // Change the availability of a node using its index.
    void setNodeAvailability(int nodeIndex, bool available);

    // Run an election.
    bool runElection(int candidateIndex);

    // Advance simulated time and process Raft events.
    void advanceTime(std::uint64_t timeUnits = 1);

    // Get current simulated time.
    std::uint64_t getSimulatedTime() const;
};

#endif

