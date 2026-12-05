


#ifndef RAFT_CLUSTER_H
#define RAFT_CLUSTER_H

#include <vector>

#include "raft/raft_node.h"
#include "network/simulated_network.h"

class RaftCluster {
private:
    // Stores all Raft nodes.
    std::vector<RaftNode> nodes;

    // Handles communication between nodes.
    SimulatedNetwork network;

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
};

#endif
