

#ifndef RAFT_CLUSTER_H
#define RAFT_CLUSTER_H

#include <vector>
#include "raft/raft_node.h"

class RaftCluster {
private:
    std::vector<RaftNode> nodes;

public:
    // Create a cluster with the given number of nodes.
    explicit RaftCluster(int numberOfNodes);

    // Get the number of nodes.
    int getNodeCount() const;

    // Access a node using its index.
    RaftNode& getNode(int index);

    const RaftNode& getNode(int index) const;

    // Run a simulated election for the node at the given index.
    bool runElection(int candidateIndex);
};

#endif
