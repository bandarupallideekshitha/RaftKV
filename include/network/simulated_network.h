
#ifndef SIMULATED_NETWORK_H
#define SIMULATED_NETWORK_H

#include <unordered_map>
#include <queue>
#include <stdexcept>

#include "network/raft_message.h"

class SimulatedNetwork {
private:
    // Messages waiting to be received by each node.
    std::unordered_map<int, std::queue<RequestVoteMessage>> voteRequests;

    std::unordered_map<int, std::queue<RequestVoteResponseMessage>> voteResponses;

    // AppendEntries messages, including heartbeats.
    std::unordered_map<int, std::queue<AppendEntriesMessage>> appendEntriesRequests;

    // Responses to AppendEntries messages.
    std::unordered_map<int, std::queue<AppendEntriesResponseMessage>> appendEntriesResponses;

    // Nodes that are currently available.
    std::unordered_map<int, bool> nodeAvailability;

public:
    // Register a node in the simulated network.
    void registerNode(int nodeId);

    // Change node availability.
    void setNodeAvailability(int nodeId, bool available);

    // Clear all pending messages for a node.
    void clearMessagesForNode(int nodeId);

    // Check whether a node is available.
    bool isNodeAvailable(int nodeId) const;

    // Send a vote request.
    bool sendVoteRequest(const RequestVoteMessage& message);

    // Receive the next vote request.
    bool receiveVoteRequest(
        int nodeId,
        RequestVoteMessage& message
    );

    // Send a vote response.
    bool sendVoteResponse(const RequestVoteResponseMessage& message);

    // Receive the next vote response.
    bool receiveVoteResponse(
        int nodeId,
        RequestVoteResponseMessage& message
    );

    // Send an AppendEntries message or heartbeat.
    bool sendAppendEntries(
        const AppendEntriesMessage& message
    );

    // Receive the next AppendEntries message.
    bool receiveAppendEntries(
        int nodeId,
        AppendEntriesMessage& message
    );

    // Send an AppendEntries response.
    bool sendAppendEntriesResponse(
        const AppendEntriesResponseMessage& message
    );

    // Receive the next AppendEntries response.
    bool receiveAppendEntriesResponse(
        int nodeId,
        AppendEntriesResponseMessage& message
    );
};

#endif
