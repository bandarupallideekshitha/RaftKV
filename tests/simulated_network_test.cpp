

#include <iostream>
#include <stdexcept>

#include "network/simulated_network.h"

int main() {
    int passed = 0;
    int failed = 0;

    auto check = [&](const char* name, bool condition) {
        if (condition) {
            std::cout << "[PASS] " << name << "\n";
            passed++;
        } else {
            std::cout << "[FAIL] " << name << "\n";
            failed++;
        }
    };

    std::cout << "===== Simulated Network Tests =====\n\n";

    SimulatedNetwork network;

    // Register three nodes.
    network.registerNode(1);
    network.registerNode(2);
    network.registerNode(3);

    check("Register three nodes",
          network.isNodeAvailable(1) &&
          network.isNodeAvailable(2) &&
          network.isNodeAvailable(3));

    // Test vote request delivery.
    RequestVoteMessage request{1, 2, 1, 0, 0};

    check("Send vote request",
          network.sendVoteRequest(request));

    RequestVoteMessage receivedRequest{};

    check("Receive vote request",
          network.receiveVoteRequest(2, receivedRequest));

    check("Verify received vote request",
          receivedRequest.from == 1 &&
          receivedRequest.to == 2 &&
          receivedRequest.term == 1);

    check("Reject receiving from empty queue",
          !network.receiveVoteRequest(2, receivedRequest));

    // Test vote response delivery.
    RequestVoteResponseMessage response{2, 1, 1, true};

    check("Send vote response",
          network.sendVoteResponse(response));

    RequestVoteResponseMessage receivedResponse{};

    check("Receive vote response",
          network.receiveVoteResponse(1, receivedResponse));

    check("Verify received vote response",
          receivedResponse.from == 2 &&
          receivedResponse.to == 1 &&
          receivedResponse.term == 1 &&
          receivedResponse.voteGranted);

    // Test unavailable receiver.
    network.setNodeAvailability(2, false);

    check("Mark node unavailable",
          !network.isNodeAvailable(2));

    check("Reject message to unavailable node",
          !network.sendVoteRequest(request));

    // Test unavailable sender.
    network.setNodeAvailability(2, true);
    network.setNodeAvailability(1, false);

    check("Reject message from unavailable sender",
          !network.sendVoteRequest(request));

    // Restore node availability.
    network.setNodeAvailability(1, true);

    check("Restore node availability",
          network.isNodeAvailable(1));

    // Test invalid node registration.
    bool invalidNodeRejected = false;

    try {
        network.registerNode(0);
    } catch (const std::invalid_argument&) {
        invalidNodeRejected = true;
    }

    check("Reject invalid node ID",
          invalidNodeRejected);

    // Test duplicate node registration.
    bool duplicateNodeRejected = false;

    try {
        network.registerNode(1);
    } catch (const std::invalid_argument&) {
        duplicateNodeRejected = true;
    }

    check("Reject duplicate node registration",
          duplicateNodeRejected);

    // Heartbeat transport tests.
    std::cout << "\n===== Heartbeat Transport Tests =====\n\n";

    AppendEntriesMessage heartbeat{
        1,
        2,
        2,
        0,
        0,
        {},
        0
    };

    check("Send heartbeat from leader to follower",
          network.sendAppendEntries(heartbeat));

    AppendEntriesMessage receivedHeartbeat{};

    check("Follower receives heartbeat",
          network.receiveAppendEntries(2, receivedHeartbeat));

    check("Verify received heartbeat fields",
          receivedHeartbeat.from == 1 &&
          receivedHeartbeat.to == 2 &&
          receivedHeartbeat.term == 2 &&
          receivedHeartbeat.prevLogIndex == 0 &&
          receivedHeartbeat.prevLogTerm == 0 &&
          receivedHeartbeat.entries.empty() &&
          receivedHeartbeat.leaderCommit == 0);

    AppendEntriesResponseMessage heartbeatResponse{
        2,
        1,
        2,
        true
    };

    check("Follower sends heartbeat acknowledgement",
          network.sendAppendEntriesResponse(heartbeatResponse));

    AppendEntriesResponseMessage receivedHeartbeatResponse{};

    check("Leader receives heartbeat acknowledgement",
          network.receiveAppendEntriesResponse(
              1,
              receivedHeartbeatResponse
          ));

    check("Verify heartbeat acknowledgement",
          receivedHeartbeatResponse.from == 2 &&
          receivedHeartbeatResponse.to == 1 &&
          receivedHeartbeatResponse.term == 2 &&
          receivedHeartbeatResponse.success);

    check("Reject receiving from empty heartbeat queue",
          !network.receiveAppendEntries(2, receivedHeartbeat));

    // Test unavailable follower.
    network.setNodeAvailability(2, false);

    check("Reject heartbeat to unavailable follower",
          !network.sendAppendEntries(heartbeat));

    // Test unavailable leader.
    network.setNodeAvailability(2, true);
    network.setNodeAvailability(1, false);

    check("Reject heartbeat from unavailable leader",
          !network.sendAppendEntries(heartbeat));

    // Message cleanup tests.
    std::cout << "\n===== Message Cleanup Tests =====\n\n";

    // Restore all nodes.
    network.setNodeAvailability(1, true);
    network.setNodeAvailability(2, true);

    // Queue a vote request for node 2.
    check("Queue vote request for cleanup",
          network.sendVoteRequest(request));

    // Queue a vote response for node 2.
    RequestVoteResponseMessage cleanupVoteResponse{
        1, 2, 3, true
    };

    check("Queue vote response for cleanup",
          network.sendVoteResponse(cleanupVoteResponse));

    // Queue an AppendEntries request for node 2.
    AppendEntriesMessage cleanupAppendEntries{
        1, 2, 3, 0, 0, {}, 0
    };

    check("Queue AppendEntries request for cleanup",
          network.sendAppendEntries(cleanupAppendEntries));

    // Queue an AppendEntries response for node 2.
    AppendEntriesResponseMessage cleanupAppendEntriesResponse{
        1, 2, 3, true
    };

    check("Queue AppendEntries response for cleanup",
          network.sendAppendEntriesResponse(
              cleanupAppendEntriesResponse
          ));

    // Clear all pending messages for node 2.
    network.clearMessagesForNode(2);

    check("Clear pending vote requests",
          !network.receiveVoteRequest(2, receivedRequest));

    check("Clear pending vote responses",
          !network.receiveVoteResponse(2, receivedResponse));

    check("Clear pending AppendEntries requests",
          !network.receiveAppendEntries(2, receivedHeartbeat));

    check("Clear pending AppendEntries responses",
          !network.receiveAppendEntriesResponse(
              2,
              receivedHeartbeatResponse
          ));

    check("Keep node registered after message cleanup",
          network.isNodeAvailable(2));

    // Test summary.
    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << "\n";
    std::cout << "Failed: " << failed << "\n";

    return failed == 0 ? 0 : 1;
}
