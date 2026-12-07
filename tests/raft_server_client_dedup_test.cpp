#include "raft/raft_server.h"
#include "client/client_network.h"
#include "client/client_serializer.h"
#include "storage/raft_storage.h"

#include <chrono>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

int passed = 0;
int failed = 0;

void check(const std::string& description, bool condition) {
    if (condition) {
        std::cout << "[PASS] " << description << '\n';
        passed++;
    } else {
        std::cout << "[FAIL] " << description << '\n';
        failed++;
    }
}

bool sendRequest(
    ClientNetwork& client,
    int serverPort,
    const ClientRequest& request,
    ClientResponse& response
) {
    std::vector<char> requestBytes;
    std::vector<char> responseBytes;

    if (!ClientMessageSerializer::serializeRequest(
            request, requestBytes)) {
        return false;
    }

    if (!client.exchangeMessage(
            "127.0.0.1",
            serverPort,
            requestBytes,
            responseBytes)) {
        return false;
    }

    return ClientMessageSerializer::deserializeResponse(
        responseBytes, response
    );
}

int main() {
    std::cout << "===== Raft Server Client Deduplication Tests =====\n\n";

    constexpr int SERVER_ID = 91;
    constexpr int RAFT_PORT = 56321;
    constexpr int CLIENT_PORT = RAFT_PORT + 1000;
    constexpr int LOCAL_CLIENT_PORT = 59099;

    const std::filesystem::path persistencePath =
        std::filesystem::temp_directory_path() /
        "raftkv_server_client_dedup_test.state";

    std::error_code cleanupError;
    std::filesystem::remove(persistencePath, cleanupError);
    std::filesystem::remove(
        persistencePath.string() + ".tmp",
        cleanupError
    );

    RaftServer server(SERVER_ID, RAFT_PORT, persistencePath.string());

    if (!server.start()) {
        check("Start single-node Raft server", false);
        return 1;
    }

    std::thread serverThread([&server]() {
        server.run();
    });

    ClientNetwork client(LOCAL_CLIENT_PORT);

    // The election timeout is randomized between 800 and 1400 ms.
    // Wait long enough for the single-node election to finish.
    std::this_thread::sleep_for(std::chrono::milliseconds(1800));

    ClientRequest original;
    original.requestId = 1001;
    original.operation = ClientOperation::PUT;
    original.key = "dedup-integration-key";
    original.value = "original-value";
    original.clientId = "dedup-integration-client";

    ClientResponse firstResponse;

    bool firstExchange = sendRequest(
        client, CLIENT_PORT, original, firstResponse
    );

    check(
        "First PUT receives a response",
        firstExchange
    );

    check(
        "First PUT commits successfully",
        firstExchange &&
        firstResponse.status == ClientStatus::SUCCESS
    );

    ClientResponse duplicateResponse;

    bool duplicateExchange = sendRequest(
        client, CLIENT_PORT, original, duplicateResponse
    );

    check(
        "Duplicate PUT receives a response",
        duplicateExchange
    );

    check(
        "Committed duplicate returns SUCCESS",
        duplicateExchange &&
        duplicateResponse.status == ClientStatus::SUCCESS
    );

    ClientRequest conflicting = original;
    conflicting.value = "different-value";

    ClientResponse conflictResponse;

    bool conflictExchange = sendRequest(
        client, CLIENT_PORT, conflicting, conflictResponse
    );

    check(
        "Conflicting request receives a response",
        conflictExchange
    );

    check(
        "Reused identity with different data returns INVALID_REQUEST",
        conflictExchange &&
        conflictResponse.status == ClientStatus::INVALID_REQUEST
    );

    server.stop();
    serverThread.join();

    PersistentRaftState recoveredState;
    RaftStorage storage(persistencePath.string());

    bool loaded = storage.load(recoveredState);

    check(
        "Reload persisted Raft state",
        loaded
    );

    if (loaded) {
        std::size_t matchingEntries = 0;
        std::uint64_t matchingIndex = 0;

        for (const LogEntry& entry : recoveredState.logEntries) {
            if (entry.clientId == original.clientId &&
                entry.requestId == original.requestId) {
                matchingEntries++;
                matchingIndex = entry.index;
            }
        }

        check(
            "Original client request appears exactly once in persisted log",
            matchingEntries == 1
        );

        check(
            "Original client request is committed",
            matchingEntries == 1 &&
            matchingIndex <= recoveredState.commitIndex
        );

        check(
            "Persisted value belongs to the original request",
            matchingEntries == 1 &&
            recoveredState.logEntries[matchingIndex - 1].value ==
                original.value
        );
    }

    std::filesystem::remove(persistencePath, cleanupError);
    std::filesystem::remove(
        persistencePath.string() + ".tmp",
        cleanupError
    );

    std::cout << "\nPassed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}