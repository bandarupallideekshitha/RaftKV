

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

    // Test empty request queue.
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

    // Leader node 1 sends a heartbeat to follower node 2.
    AppendEntriesMessage heartbeat{
        1,      // Leader ID
        2,      // Follower ID
        2,      // Current term
        0,      // Previous log index
        0,      // Previous log term
        {},     // Empty entries: this is a heartbeat
        0       // Leader commit index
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

    // Follower sends an acknowledgement.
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

    // Test empty heartbeat queue.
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

    // Test summary.
    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << "\n";
    std::cout << "Failed: " << failed << "\n";

    return failed == 0 ? 0 : 1;
}
