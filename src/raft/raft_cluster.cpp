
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
