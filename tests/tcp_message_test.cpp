

#include "network/tcp_network.h"

#include <iostream>
#include <thread>
#include <string>

int passed = 0;
int failed = 0;

void check(bool condition, const std::string& description) {
    if (condition) {
        std::cout << "[PASS] " << description << '\n';
        passed++;
    } else {
        std::cout << "[FAIL] " << description << '\n';
        failed++;
    }
}

int main() {
    std::cout << "===== TCP Raft Message Tests =====\n\n";

    // Create two independent TCP nodes.
    TcpNetwork node1(1, 55012);
    TcpNetwork node2(2, 55011);

    check(node1.start(), "Start node 1 TCP server");
    check(node2.start(), "Start node 2 TCP server");

    // Test 1: RequestVote (Node 1 -> Node 2)
    RequestVoteMessage voteRequest{
        1, 2, 5, 10, 4
    };

    RequestVoteMessage receivedVote{};
    bool voteReceived = false;

    std::thread voteThread([&]() {
        voteReceived = node2.receiveMessage(receivedVote);
    });

    bool voteSent = node1.sendMessage(
        "127.0.0.1", 55011, voteRequest
    );

    voteThread.join();

    check(voteSent, "Send RequestVote message");
    check(voteReceived, "Receive RequestVote message");
    check(
        receivedVote.from == 1 &&
        receivedVote.to == 2 &&
        receivedVote.term == 5 &&
        receivedVote.lastLogIndex == 10 &&
        receivedVote.lastLogTerm == 4,
        "RequestVote message contents match"
    );

    // Test 2: RequestVoteResponse (Node 2 -> Node 1)
    RequestVoteResponseMessage voteResponse{
        2, 1, 5, true
    };

    RequestVoteResponseMessage receivedVoteResponse{};
    bool voteResponseReceived = false;

    std::thread voteResponseThread([&]() {
        voteResponseReceived =
            node1.receiveMessage(receivedVoteResponse);
    });

    bool voteResponseSent = node2.sendMessage(
        "127.0.0.1", 55012, voteResponse
    );

    voteResponseThread.join();

    check(voteResponseSent, "Send RequestVoteResponse message");
    check(voteResponseReceived, "Receive RequestVoteResponse message");
    check(
        receivedVoteResponse.from == 2 &&
        receivedVoteResponse.to == 1 &&
        receivedVoteResponse.term == 5 &&
        receivedVoteResponse.voteGranted,
        "RequestVoteResponse contents match"
    );

    // Test 3: AppendEntries with request ID.
    AppendEntriesMessage appendEntries{
        1, 2, 6, 3, 5,
        {
            LogEntry{
                4, 6, LogOperation::PUT,
                "name", "Deekshitha"
            },
            LogEntry{
                5, 6, LogOperation::PUT,
                "city", "Hyderabad"
            }
        },
        2,
        45678
    };

    AppendEntriesMessage receivedAppendEntries{};
    bool appendReceived = false;

    std::thread appendThread([&]() {
        appendReceived =
            node2.receiveMessage(receivedAppendEntries);
    });

    bool appendSent = node1.sendMessage(
        "127.0.0.1", 55011, appendEntries
    );

    appendThread.join();

    check(appendSent, "Send AppendEntries message");
    check(appendReceived, "Receive AppendEntries message");
    check(
        receivedAppendEntries.from == 1 &&
        receivedAppendEntries.to == 2 &&
        receivedAppendEntries.term == 6 &&
        receivedAppendEntries.prevLogIndex == 3 &&
        receivedAppendEntries.prevLogTerm == 5 &&
        receivedAppendEntries.entries.size() == 2 &&
        receivedAppendEntries.entries[0].key == "name" &&
        receivedAppendEntries.entries[0].value == "Deekshitha" &&
        receivedAppendEntries.entries[1].key == "city" &&
        receivedAppendEntries.entries[1].value == "Hyderabad" &&
        receivedAppendEntries.leaderCommit == 2 &&
        receivedAppendEntries.requestId == 45678,
        "AppendEntries contents and request ID match"
    );

    // Test 4: AppendEntriesResponse with request ID and match index.
    AppendEntriesResponseMessage appendResponse{
        2, 1, 6, true, 45678, 5
    };

    AppendEntriesResponseMessage receivedAppendResponse{};
    bool appendResponseReceived = false;

    std::thread appendResponseThread([&]() {
        appendResponseReceived =
            node1.receiveMessage(receivedAppendResponse);
    });

    bool appendResponseSent = node2.sendMessage(
        "127.0.0.1", 55012, appendResponse
    );

    appendResponseThread.join();

    check(appendResponseSent, "Send AppendEntriesResponse message");
    check(appendResponseReceived, "Receive AppendEntriesResponse message");
    check(
        receivedAppendResponse.from == 2 &&
        receivedAppendResponse.to == 1 &&
        receivedAppendResponse.term == 6 &&
        receivedAppendResponse.success &&
        receivedAppendResponse.requestId == 45678 &&
        receivedAppendResponse.matchIndex == 5,
        "AppendEntriesResponse contents and replication fields match"
    );

    node1.stop();
    node2.stop();

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
