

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


    // Network partition tests.
    std::cout << "\n===== Network Partition Tests =====\n\n";

    // Isolate Node 1 from Node 3.
    network.setLinkAvailability(1, 3, false);

    check("Block communication from Node 1 to Node 3",
          !network.isLinkAvailable(1, 3));

    check("Block communication from Node 3 to Node 1",
          !network.isLinkAvailable(3, 1));

    RequestVoteMessage partitionVoteRequest{1, 3, 4, 0, 0};

    check("Reject vote request across partition",
          !network.sendVoteRequest(partitionVoteRequest));

    RequestVoteResponseMessage partitionVoteResponse{3, 1, 4, true};

    check("Reject vote response across partition",
          !network.sendVoteResponse(partitionVoteResponse));

    AppendEntriesMessage partitionAppendEntries{
        1, 3, 4, 0, 0, {}, 0
    };

    check("Reject heartbeat across partition",
          !network.sendAppendEntries(partitionAppendEntries));

    AppendEntriesResponseMessage partitionAppendEntriesResponse{
        3, 1, 4, true
    };

    check("Reject replication response across partition",
          !network.sendAppendEntriesResponse(
              partitionAppendEntriesResponse
          ));

    // Restore communication.
    network.setLinkAvailability(1, 3, true);

    check("Restore communication in both directions",
          network.isLinkAvailable(1, 3) &&
          network.isLinkAvailable(3, 1));

    check("Send vote request after link restoration",
          network.sendVoteRequest(partitionVoteRequest));

    check("Receive vote request after link restoration",
          network.receiveVoteRequest(3, receivedRequest));

    check("Send vote response after link restoration",
          network.sendVoteResponse(partitionVoteResponse));

    check("Receive vote response after link restoration",
          network.receiveVoteResponse(1, receivedResponse));

    check("Send heartbeat after link restoration",
          network.sendAppendEntries(partitionAppendEntries));

    check("Receive heartbeat after link restoration",
          network.receiveAppendEntries(3, receivedHeartbeat));

    check("Send replication response after link restoration",
          network.sendAppendEntriesResponse(
              partitionAppendEntriesResponse
          ));

    check("Receive replication response after link restoration",
          network.receiveAppendEntriesResponse(
              1,
              receivedHeartbeatResponse
          ));

    // A queued message must not cross a newly created partition.
    RequestVoteMessage queuedBeforePartition{1, 3, 5, 0, 0};

    check("Queue message before creating partition",
          network.sendVoteRequest(queuedBeforePartition));

    network.setLinkAvailability(1, 3, false);

    check("Discard queued message after link is partitioned",
          !network.receiveVoteRequest(3, receivedRequest));

    network.setLinkAvailability(1, 3, true);

    // Invalid link endpoints must be rejected.
    bool invalidLinkRejected = false;

    try {
        network.setLinkAvailability(1, 99, false);
    } catch (const std::invalid_argument&) {
        invalidLinkRejected = true;
    }

    check("Reject link to unregistered node",
          invalidLinkRejected);


    // Test summary.
    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << "\n";
    std::cout << "Failed: " << failed << "\n";

    return failed == 0 ? 0 : 1;
}
