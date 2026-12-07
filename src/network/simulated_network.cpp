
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

// Enable or disable communication between two nodes.
void SimulatedNetwork::setLinkAvailability(
    int from,
    int to,
    bool available
) {
    if (nodeAvailability.find(from) == nodeAvailability.end() ||
        nodeAvailability.find(to) == nodeAvailability.end()) {
        throw std::invalid_argument("Both nodes must be registered.");
    }

    if (available) {
        blockedLinks.erase({from, to});
        blockedLinks.erase({to, from});
    } else {
        blockedLinks.insert({from, to});
        blockedLinks.insert({to, from});
    }
}

// Check whether two nodes can communicate.
bool SimulatedNetwork::isLinkAvailable(int from, int to) const {
    if (!isNodeAvailable(from) || !isNodeAvailable(to)) {
        return false;
    }

    return blockedLinks.find({from, to}) == blockedLinks.end();
}

// Send a vote request.
bool SimulatedNetwork::sendVoteRequest(
    const RequestVoteMessage& message
) {
    if (!isLinkAvailable(message.from, message.to)) {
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

    while (!messages.empty() &&
           !isLinkAvailable(messages.front().from, messages.front().to)) {
        messages.pop();
    }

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
    if (!isLinkAvailable(message.from, message.to)) {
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

    while (!messages.empty() &&
           !isLinkAvailable(messages.front().from, messages.front().to)) {
        messages.pop();
    }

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
    if (!isLinkAvailable(message.from, message.to)) {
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

    while (!messages.empty() &&
           !isLinkAvailable(messages.front().from, messages.front().to)) {
        messages.pop();
    }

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
    if (!isLinkAvailable(message.from, message.to)) {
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

    while (!messages.empty() &&
           !isLinkAvailable(messages.front().from, messages.front().to)) {
        messages.pop();
    }

    if (messages.empty()) {
        return false;
    }

    message = messages.front();
    messages.pop();

    return true;
}
