#include "raft/raft_server.h"
#include "client/client_network.h"
#include "client/client_serializer.h"
#include "network/message_serializer.h"
#include "storage/raft_storage.h"
#include "tcp_test_proxy.h"

#include <winsock2.h>
#include <ws2tcpip.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

int passed = 0;
int failed = 0;

void check(const std::string& description, bool condition) {
    std::cout << (condition ? "[PASS] " : "[FAIL] ")
              << description << '\n';
    condition ? ++passed : ++failed;
}

bool sendAllBytes(SOCKET socket, const char* data, std::size_t size) {
    std::size_t sent = 0;

    while (sent < size) {
        int result = send(
            socket, data + sent,
            static_cast<int>(size - sent), 0
        );

        if (result <= 0) return false;
        sent += static_cast<std::size_t>(result);
    }

    return true;
}

bool receiveAllBytes(SOCKET socket, char* data, std::size_t size) {
    std::size_t received = 0;

    while (received < size) {
        int result = recv(
            socket, data + received,
            static_cast<int>(size - received), 0
        );

        if (result <= 0) return false;
        received += static_cast<std::size_t>(result);
    }

    return true;
}

bool connectClientSocket(int port, SOCKET& socket) {
    socket = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (socket == INVALID_SOCKET) return false;

    DWORD timeout = 12000;
    setsockopt(
        socket, SOL_SOCKET, SO_RCVTIMEO,
        reinterpret_cast<const char*>(&timeout), sizeof(timeout)
    );

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(static_cast<u_short>(port));

    if (InetPtonA(AF_INET, "127.0.0.1", &address.sin_addr) != 1 ||
        connect(
            socket, reinterpret_cast<sockaddr*>(&address),
            sizeof(address)
        ) == SOCKET_ERROR) {
        closesocket(socket);
        socket = INVALID_SOCKET;
        return false;
    }

    return true;
}

bool sendRawRequest(SOCKET socket, const ClientRequest& request) {
    std::vector<char> payload;

    if (!ClientMessageSerializer::serializeRequest(request, payload)) {
        return false;
    }

    std::uint32_t length =
        htonl(static_cast<std::uint32_t>(payload.size()));

    return sendAllBytes(
        socket, reinterpret_cast<const char*>(&length), sizeof(length)
    ) && sendAllBytes(socket, payload.data(), payload.size());
}

bool receiveRawResponse(SOCKET socket, ClientResponse& response) {
    std::uint32_t networkLength = 0;

    if (!receiveAllBytes(
            socket, reinterpret_cast<char*>(&networkLength),
            sizeof(networkLength))) {
        return false;
    }

    std::uint32_t length = ntohl(networkLength);

    if (length == 0 || length > 10 * 1024 * 1024) {
        return false;
    }

    std::vector<char> payload(length);

    if (!receiveAllBytes(socket, payload.data(), payload.size())) {
        return false;
    }

    return ClientMessageSerializer::deserializeResponse(
        payload, response
    );
}

bool loadState(
    const std::filesystem::path& path,
    PersistentRaftState& state
) {
    RaftStorage storage(path.string());
    return storage.load(state);
}

bool findRequest(
    const PersistentRaftState& state,
    const std::string& clientId,
    std::uint64_t requestId,
    LogEntry& result,
    int& count
) {
    count = 0;

    for (const auto& entry : state.snapshot.deduplicationEntries) {
        if (entry.clientId == clientId &&
            entry.requestId == requestId) {
            result = entry;
            ++count;
        }
    }

    for (const auto& entry : state.logEntries) {
        if (entry.clientId == clientId &&
            entry.requestId == requestId) {
            result = entry;
            ++count;
        }
    }

    return count > 0;
}

bool sendProbe(
    ClientNetwork& client,
    int port,
    std::uint64_t requestId,
    int expectedNodeId
) {
    ClientRequest request;
    request.requestId = requestId;
    request.operation = ClientOperation::GET;
    request.key = "tcp-partition-probe";
    request.clientId = "tcp-partition-probe-client";

    std::vector<char> requestBytes;
    std::vector<char> responseBytes;

    if (!ClientMessageSerializer::serializeRequest(
            request, requestBytes)) {
        return false;
    }

    if (!client.exchangeMessage(
            "127.0.0.1", port, requestBytes, responseBytes)) {
        return false;
    }

    ClientResponse response;

    return ClientMessageSerializer::deserializeResponse(
               responseBytes, response
           ) &&
           response.leaderId == expectedNodeId &&
           response.status != ClientStatus::NOT_LEADER;
}

int main() {
    std::cout << "===== Real TCP Network Partition Tests =====\n\n";

    WSADATA winsockData{};

    if (WSAStartup(MAKEWORD(2, 2), &winsockData) != 0) {
        check("Initialize Winsock", false);
        return 1;
    }

    constexpr int NODE_COUNT = 3;
    constexpr int BASE_PORT = 56621;
    constexpr int PROXY_BASE_PORT = 58621;

    const std::array<int, NODE_COUNT> nodeIds = {
        121, 122, 123
    };

    const std::array<int, NODE_COUNT> raftPorts = {
        BASE_PORT, BASE_PORT + 1, BASE_PORT + 2
    };

    const std::array<int, NODE_COUNT> clientPorts = {
        BASE_PORT + 1000,
        BASE_PORT + 1001,
        BASE_PORT + 1002
    };

    const std::array<std::filesystem::path, NODE_COUNT> statePaths = {
        std::filesystem::temp_directory_path() /
            "raftkv_tcp_partition_node121.state",
        std::filesystem::temp_directory_path() /
            "raftkv_tcp_partition_node122.state",
        std::filesystem::temp_directory_path() /
            "raftkv_tcp_partition_node123.state"
    };

    std::error_code cleanupError;

    for (const auto& path : statePaths) {
        std::filesystem::remove(path, cleanupError);
        std::filesystem::remove(path.string() + ".tmp", cleanupError);
    }

    // Each directed peer connection gets its own proxy.
    std::array<std::array<int, NODE_COUNT>, NODE_COUNT> proxyPorts{};
    std::array<std::unique_ptr<TcpTestProxy>, 6> proxies;

    int nextProxyPort = PROXY_BASE_PORT;
    int proxyIndex = 0;

    for (int source = 0; source < NODE_COUNT; ++source) {
        for (int destination = 0;
             destination < NODE_COUNT; ++destination) {
            if (source == destination) continue;

            proxyPorts[source][destination] = nextProxyPort;

            proxies[proxyIndex] = std::make_unique<TcpTestProxy>(
                nextProxyPort, raftPorts[destination]
            );

            ++nextProxyPort;
            ++proxyIndex;
        }
    }

    bool allProxiesStarted = true;

    for (auto& proxy : proxies) {
        if (!proxy->start()) {
            allProxiesStarted = false;
            break;
        }
    }

    check("Start all six directed TCP proxies", allProxiesStarted);

    if (!allProxiesStarted) {
        for (auto& proxy : proxies) {
            if (proxy) proxy->stop();
        }
        WSACleanup();
        return 1;
    }

    std::array<std::unique_ptr<RaftServer>, NODE_COUNT> servers;
    std::array<std::thread, NODE_COUNT> serverThreads;
    std::array<bool, NODE_COUNT> active = {false, false, false};

    auto configureNode = [&](int index) {
        servers[index] = std::make_unique<RaftServer>(
            nodeIds[index], raftPorts[index], statePaths[index].string()
        );

        for (int peer = 0; peer < NODE_COUNT; ++peer) {
            if (peer != index) {
                servers[index]->addPeer(
                    nodeIds[peer],
                    "127.0.0.1",
                    proxyPorts[index][peer]
                );
            }
        }
    };

    auto startNode = [&](int index) {
        if (!servers[index]) {
            configureNode(index);
        }

        if (!servers[index]->start()) {
            return false;
        }

        serverThreads[index] = std::thread([&, index]() {
            servers[index]->run();
        });

        active[index] = true;
        return true;
    };

    auto stopNode = [&](int index) {
        if (!active[index]) return;

        servers[index]->stop();

        if (serverThreads[index].joinable()) {
            serverThreads[index].join();
        }

        active[index] = false;
    };

    auto stopAll = [&]() {
        for (int i = 0; i < NODE_COUNT; ++i) {
            stopNode(i);
        }
    };

    bool allStarted = true;

    for (int i = 0; i < NODE_COUNT; ++i) {
        if (!startNode(i)) {
            allStarted = false;
            break;
        }
    }

    check("Start all three real TCP Raft servers", allStarted);

    if (!allStarted) {
        stopAll();

        for (auto& proxy : proxies) {
            proxy->stop();
        }

        for (auto& server : servers) {
            server.reset();
        }

        WSACleanup();
        return 1;
    }

    ClientNetwork probeClient(59212);
    std::uint64_t probeId = 20000;

    int initialLeader = -1;

    for (int attempt = 0; attempt < 60 && initialLeader == -1;
         ++attempt) {
        for (int i = 0; i < NODE_COUNT; ++i) {
            if (sendProbe(
                    probeClient, clientPorts[i],
                    probeId++, nodeIds[i])) {
                initialLeader = i;
                break;
            }
        }

        if (initialLeader == -1) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(250)
            );
        }
    }

    check("Elect an initial leader before partition", initialLeader != -1);

    if (initialLeader != -1) {
        std::cout << "Initial leader: Node "
                  << nodeIds[initialLeader] << '\n';
    }

    if (initialLeader == -1) {
        stopAll();

        for (auto& proxy : proxies) {
            proxy->stop();
        }

        for (auto& server : servers) {
            server.reset();
        }

        for (const auto& path : statePaths) {
            std::filesystem::remove(path, cleanupError);
            std::filesystem::remove(path.string() + ".tmp", cleanupError);
        }

        WSACleanup();
        return 1;
    }

    // Isolate the actual elected leader by blocking all four directed links.
    int isolatedNode = initialLeader;

    proxyIndex = 0;

    for (int source = 0; source < NODE_COUNT; ++source) {
        for (int destination = 0;
             destination < NODE_COUNT; ++destination) {
            if (source == destination) continue;

            if (source == isolatedNode || destination == isolatedNode) {
                proxies[proxyIndex]->setEnabled(false);
            }

            ++proxyIndex;
        }
    }

    std::cout << "Partition active: Node "
              << nodeIds[isolatedNode] << " (the original leader) is isolated.\n";

    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    // Attempt a write through the isolated node.
    ClientRequest minorityRequest;
    minorityRequest.requestId = 92001;
    minorityRequest.operation = ClientOperation::PUT;
    minorityRequest.key = "minority-only-key";
    minorityRequest.value = "must-not-commit";
    minorityRequest.clientId = "tcp-partition-minority-client";

    SOCKET minoritySocket = INVALID_SOCKET;
    bool minorityConnected = connectClientSocket(
        clientPorts[isolatedNode], minoritySocket
    );

    bool minoritySent =
        minorityConnected &&
        sendRawRequest(minoritySocket, minorityRequest);

    check("Send a write request to the isolated node", minoritySent);

    std::this_thread::sleep_for(std::chrono::milliseconds(700));

    if (minoritySocket != INVALID_SOCKET) {
        closesocket(minoritySocket);
    }

    PersistentRaftState minorityState;
    LogEntry minorityEntry;
    int minorityCount = 0;

    bool minorityRequestFound =
        loadState(statePaths[isolatedNode], minorityState) &&
        findRequest(
            minorityState,
            minorityRequest.clientId,
            minorityRequest.requestId,
            minorityEntry,
            minorityCount
        );

    bool minorityNotCommitted =
        !minorityRequestFound ||
        minorityEntry.index > minorityState.commitIndex;

    check("The isolated node does not commit its write",
          minorityNotCommitted);

    // Find the leader in the two connected majority nodes.
    int majorityLeader = -1;

    for (int attempt = 0; attempt < 60 && majorityLeader == -1;
         ++attempt) {
        for (int i = 0; i < NODE_COUNT; ++i) {
            if (i == isolatedNode) continue;
            if (sendProbe(
                    probeClient, clientPorts[i],
                    probeId++, nodeIds[i])) {
                majorityLeader = i;
                break;
            }
        }

        if (majorityLeader == -1) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(250)
            );
        }
    }

    check("The connected majority elects a leader",
          majorityLeader != -1);

    ClientRequest majorityRequest;
    majorityRequest.requestId = 92002;
    majorityRequest.operation = ClientOperation::PUT;
    majorityRequest.key = "majority-partition-key";
    majorityRequest.value = "majority-committed-value";
    majorityRequest.clientId = "tcp-partition-majority-client";

    bool majorityWriteSucceeded = false;

    if (majorityLeader != -1) {
        SOCKET majoritySocket = INVALID_SOCKET;

        if (connectClientSocket(
                clientPorts[majorityLeader], majoritySocket)) {
            bool sent = sendRawRequest(majoritySocket, majorityRequest);

            ClientResponse response;

            majorityWriteSucceeded =
                sent &&
                receiveRawResponse(majoritySocket, response) &&
                response.requestId == majorityRequest.requestId &&
                response.status == ClientStatus::SUCCESS;

            closesocket(majoritySocket);
        }
    }

    check("The majority commits a PUT while the partition is active",
          majorityWriteSucceeded);

    bool majorityNodesCommitted = false;

    const auto majorityDeadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(12);

    while (majorityWriteSucceeded &&
           std::chrono::steady_clock::now() < majorityDeadline) {
        bool bothCommitted = true;

        for (int i = 0; i < NODE_COUNT; ++i) {
            if (i == isolatedNode) continue;
            PersistentRaftState state;
            LogEntry entry;
            int count = 0;

            if (!loadState(statePaths[i], state) ||
                !findRequest(
                    state,
                    majorityRequest.clientId,
                    majorityRequest.requestId,
                    entry,
                    count
                ) ||
                count != 1 ||
                entry.index > state.commitIndex) {
                bothCommitted = false;
                break;
            }
        }

        if (bothCommitted) {
            majorityNodesCommitted = true;
            break;
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(100)
        );
    }

    check("Both majority nodes persist one committed copy",
          majorityNodesCommitted);

    // Generate enough committed writes to trigger automatic snapshotting.
    std::vector<ClientRequest> snapshotRequests;
    bool snapshotWritesSucceeded = majorityNodesCommitted;

    for (int requestNumber = 0;
         requestNumber < 110 && snapshotWritesSucceeded;
         ++requestNumber) {

        ClientRequest request;
        request.requestId = 93000 + requestNumber;
        request.operation = ClientOperation::PUT;
        request.key =
            "snapshot-transfer-key-" + std::to_string(requestNumber);
        request.value = requestNumber < 2
            ? std::string(600 * 1024, static_cast<char>('A' + requestNumber))
            : "snapshot-transfer-value-" + std::to_string(requestNumber);
        request.clientId = "tcp-snapshot-transfer-client";

        SOCKET clientSocket = INVALID_SOCKET;

        if (!connectClientSocket(
                clientPorts[majorityLeader], clientSocket)) {
            snapshotWritesSucceeded = false;
            break;
        }

        ClientResponse response;

        snapshotWritesSucceeded =
            sendRawRequest(clientSocket, request) &&
            receiveRawResponse(clientSocket, response) &&
            response.requestId == request.requestId &&
            response.status == ClientStatus::SUCCESS;

        closesocket(clientSocket);

        if (snapshotWritesSucceeded) {
            snapshotRequests.push_back(request);
        }
    }

    check("Majority commits 110 writes during the partition",
          snapshotWritesSucceeded &&
          snapshotRequests.size() == 110);

    PersistentRaftState leaderSnapshotState;
    std::uint64_t expectedSnapshotIndex = 0;
    LogEntry firstSnapshotRequestEntry;
    int firstSnapshotRequestCount = 0;

    bool leaderSnapshotCreated =
        snapshotWritesSucceeded &&
        loadState(
            statePaths[majorityLeader],
            leaderSnapshotState
        ) &&
        leaderSnapshotState.snapshot.lastIncludedIndex > 0 &&
        leaderSnapshotState.snapshot.keyValues.count(
            snapshotRequests.front().key
        ) == 1 &&
        findRequest(
            leaderSnapshotState,
            snapshotRequests.front().clientId,
            snapshotRequests.front().requestId,
            firstSnapshotRequestEntry,
            firstSnapshotRequestCount
        ) &&
        firstSnapshotRequestCount == 1;

    if (leaderSnapshotCreated) {
        expectedSnapshotIndex =
            leaderSnapshotState.snapshot.lastIncludedIndex;
    }

    check("Majority leader creates a snapshot containing client data",
          leaderSnapshotCreated);

    std::vector<char> leaderSnapshotPayload;
    if (leaderSnapshotCreated) {
        leaderSnapshotPayload = MessageSerializer::serializeSnapshotPayload(
            leaderSnapshotState.snapshot
        );
    }

    check("Leader snapshot requires multiple TCP chunks",
          leaderSnapshotCreated &&
          leaderSnapshotPayload.size() > 1024 * 1024);

    // Restore every directed connection.
    for (auto& proxy : proxies) {
        proxy->setEnabled(true);
    }

    std::cout << "Network restored. Waiting for log convergence...\n";

    bool allNodesConverged = false;

    const auto recoveryDeadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(18);

    while (majorityNodesCommitted &&
           std::chrono::steady_clock::now() < recoveryDeadline) {
        bool allMatch = true;
        std::uint64_t expectedIndex = 0;
        std::uint64_t expectedTerm = 0;
        bool haveExpectedEntry = false;

        for (int i = 0; i < NODE_COUNT; ++i) {
            PersistentRaftState state;
            LogEntry entry;
            int count = 0;

            if (!loadState(statePaths[i], state) ||
                !findRequest(
                    state,
                    majorityRequest.clientId,
                    majorityRequest.requestId,
                    entry,
                    count
                ) ||
                count != 1 ||
                entry.index > state.commitIndex ||
                entry.key != majorityRequest.key ||
                entry.value != majorityRequest.value) {
                allMatch = false;
                break;
            }

            if (!haveExpectedEntry) {
                expectedIndex = entry.index;
                expectedTerm = entry.term;
                haveExpectedEntry = true;
            } else if (entry.index != expectedIndex ||
                       entry.term != expectedTerm) {
                allMatch = false;
                break;
            }
        }

        if (allMatch) {
            allNodesConverged = true;
            break;
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(150)
        );
    }

    check("The isolated node catches up after reconnection",
          allNodesConverged);

    // Verify that the isolated node installed the leader's snapshot.
    bool isolatedSnapshotInstalled = false;

    const auto snapshotRecoveryDeadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(18);

    while (allNodesConverged &&
           leaderSnapshotCreated &&
           std::chrono::steady_clock::now() <
               snapshotRecoveryDeadline) {

        PersistentRaftState recoveredState;

        if (loadState(statePaths[isolatedNode], recoveredState)) {
            bool hasDeduplicationRecord = false;

            for (const auto& entry :
                 recoveredState.snapshot.deduplicationEntries) {
                if (entry.clientId ==
                        snapshotRequests.front().clientId &&
                    entry.requestId ==
                        snapshotRequests.front().requestId) {
                    hasDeduplicationRecord = true;
                    break;
                }
            }

            auto valueIterator =
                recoveredState.snapshot.keyValues.find(
                    snapshotRequests.front().key
                );

            bool hasSnapshotValue =
                valueIterator !=
                    recoveredState.snapshot.keyValues.end() &&
                valueIterator->second ==
                    snapshotRequests.front().value;

            isolatedSnapshotInstalled =
                recoveredState.snapshot.lastIncludedIndex >=
                    expectedSnapshotIndex &&
                hasSnapshotValue &&
                hasDeduplicationRecord;

            if (isolatedSnapshotInstalled) {
                break;
            }
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(150)
        );
    }

    check("Isolated node installs the snapshot over real TCP",
          isolatedSnapshotInstalled);

    check("Installed snapshot preserves key-value data",
          isolatedSnapshotInstalled);

    check("Installed snapshot preserves client deduplication history",
          isolatedSnapshotInstalled);

    check("All three persisted logs contain exactly one committed copy",
          allNodesConverged);

    stopAll();

    for (auto& proxy : proxies) {
        proxy->stop();
    }

    for (auto& server : servers) {
        server.reset();
    }

    for (const auto& path : statePaths) {
        std::filesystem::remove(path, cleanupError);
        std::filesystem::remove(path.string() + ".tmp", cleanupError);
    }

    WSACleanup();

    std::cout << "\n============================================\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';
    std::cout << "============================================\n";

    return failed == 0 ? 0 : 1;
}
