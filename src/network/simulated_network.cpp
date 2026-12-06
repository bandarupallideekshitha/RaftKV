
#include "network/simulated_network.h"

// Register a node in the network.
void SimulatedNetwork::registerNode(int nodeId) {
    if (nodeId <= 0) {
        throw std::invalid_argument("Node ID must be positive.");
    }

    if (nodeAvailability.find(nodeId) != nodeAvailability.end()) {
        throw std::invalid_argument("Node is already registered.");
    }

    nodeAvailability[nodeId] = true;

    voteRequests[nodeId] = {};
    voteResponses[nodeId] = {};

    appendEntriesRequests[nodeId] = {};
    appendEntriesResponses[nodeId] = {};
}

// Change node availability.
void SimulatedNetwork::setNodeAvailability(
    int nodeId,
    bool available
) {
    auto it = nodeAvailability.find(nodeId);

    if (it == nodeAvailability.end()) {
        throw std::invalid_argument("Node is not registered.");
    }

    it->second = available;
}

// Clear all pending messages for a node.
void SimulatedNetwork::clearMessagesForNode(int nodeId) {
    auto it = nodeAvailability.find(nodeId);

    if (it == nodeAvailability.end()) {
        throw std::invalid_argument("Node is not registered.");
    }

    voteRequests[nodeId] = {};
    voteResponses[nodeId] = {};

    appendEntriesRequests[nodeId] = {};
    appendEntriesResponses[nodeId] = {};
}

// Check whether a node is available.
bool SimulatedNetwork::isNodeAvailable(int nodeId) const {
    auto it = nodeAvailability.find(nodeId);

    if (it == nodeAvailability.end()) {
        return false;
    }

    return it->second;
}

// Send a vote request.
bool SimulatedNetwork::sendVoteRequest(
    const RequestVoteMessage& message
) {
    if (!isNodeAvailable(message.from) ||
        !isNodeAvailable(message.to)) {
        return false;
    }

    voteRequests[message.to].push(message);

    return true;
}

// Receive the next vote request.
bool SimulatedNetwork::receiveVoteRequest(
    int nodeId,
    RequestVoteMessage& message
) {
    if (!isNodeAvailable(nodeId)) {
        return false;
    }

    auto& messages = voteRequests[nodeId];

    if (messages.empty()) {
        return false;
    }

    message = messages.front();
    messages.pop();

    return true;
}

// Send a vote response.
bool SimulatedNetwork::sendVoteResponse(
    const RequestVoteResponseMessage& message
) {
    if (!isNodeAvailable(message.from) ||
        !isNodeAvailable(message.to)) {
        return false;
    }

    voteResponses[message.to].push(message);

    return true;
}

// Receive the next vote response.
bool SimulatedNetwork::receiveVoteResponse(
    int nodeId,
    RequestVoteResponseMessage& message
) {
    if (!isNodeAvailable(nodeId)) {
        return false;
    }

    auto& messages = voteResponses[nodeId];

    if (messages.empty()) {
        return false;
    }

    message = messages.front();
    messages.pop();

    return true;
}

// Send an AppendEntries message or heartbeat.
bool SimulatedNetwork::sendAppendEntries(
    const AppendEntriesMessage& message
) {
    if (!isNodeAvailable(message.from) ||
        !isNodeAvailable(message.to)) {
        return false;
    }

    appendEntriesRequests[message.to].push(message);

    return true;
}

// Receive the next AppendEntries message.
bool SimulatedNetwork::receiveAppendEntries(
    int nodeId,
    AppendEntriesMessage& message
) {
    if (!isNodeAvailable(nodeId)) {
        return false;
    }

    auto& messages = appendEntriesRequests[nodeId];

    if (messages.empty()) {
        return false;
    }

    message = messages.front();
    messages.pop();

    return true;
}

// Send an AppendEntries response.
bool SimulatedNetwork::sendAppendEntriesResponse(
    const AppendEntriesResponseMessage& message
) {
    if (!isNodeAvailable(message.from) ||
        !isNodeAvailable(message.to)) {
        return false;
    }

    appendEntriesResponses[message.to].push(message);

    return true;
}

// Receive the next AppendEntries response.
bool SimulatedNetwork::receiveAppendEntriesResponse(
    int nodeId,
    AppendEntriesResponseMessage& message
) {
    if (!isNodeAvailable(nodeId)) {
        return false;
    }

    auto& messages = appendEntriesResponses[nodeId];

    if (messages.empty()) {
        return false;
    }

    message = messages.front();
    messages.pop();

    return true;
}
