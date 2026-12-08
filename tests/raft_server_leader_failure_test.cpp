#include "raft/raft_server.h"
#include "client/client_network.h"
#include "client/client_serializer.h"
#include "storage/raft_storage.h"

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
        int result = send(socket, data + sent,
                          static_cast<int>(size - sent), 0);
        if (result <= 0) return false;
        sent += static_cast<std::size_t>(result);
    }

    return true;
}

bool receiveAllBytes(SOCKET socket, char* data, std::size_t size) {
    std::size_t received = 0;

    while (received < size) {
        int result = recv(socket, data + received,
                          static_cast<int>(size - received), 0);
        if (result <= 0) return false;
        received += static_cast<std::size_t>(result);
    }

    return true;
}

bool connectClientSocket(int port, SOCKET& socket) {
    socket = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (socket == INVALID_SOCKET) return false;

    DWORD timeout = 12000;
    setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO,
               reinterpret_cast<const char*>(&timeout),
               sizeof(timeout));

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(static_cast<u_short>(port));

    if (inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) != 1 ||
        connect(socket, reinterpret_cast<sockaddr*>(&address),
                sizeof(address)) == SOCKET_ERROR) {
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
               socket,
               reinterpret_cast<const char*>(&length),
               sizeof(length)
           ) &&
           sendAllBytes(socket, payload.data(), payload.size());
}

bool receiveRawResponse(SOCKET socket, ClientResponse& response) {
    std::uint32_t networkLength = 0;

    if (!receiveAllBytes(socket,
                         reinterpret_cast<char*>(&networkLength),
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

bool loadState(const std::filesystem::path& path,
               PersistentRaftState& state) {
    RaftStorage storage(path.string());
    return storage.load(state);
}

bool findRequest(const PersistentRaftState& state,
                 const std::string& clientId,
                 std::uint64_t requestId,
                 LogEntry& result,
                 int& count) {
    count = 0;

    for (const auto& entry : state.logEntries) {
        if (entry.clientId == clientId &&
            entry.requestId == requestId) {
            result = entry;
            ++count;
        }
    }

    return count > 0;
}

bool sendProbe(ClientNetwork& client, int port,
               std::uint64_t requestId, int expectedNodeId) {
    ClientRequest request;
    request.requestId = requestId;
    request.operation = ClientOperation::GET;
    request.key = "leader-failure-probe";
    request.clientId = "leader-failure-probe-client";

    std::vector<char> requestBytes;
    std::vector<char> responseBytes;

    if (!ClientMessageSerializer::serializeRequest(
            request, requestBytes)) {
        return false;
    }

    if (!client.exchangeMessage("127.0.0.1", port,
                                requestBytes, responseBytes)) {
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
    std::cout << "===== Raft Leader Failure Integration Tests =====\n\n";

    WSADATA winsockData{};

    if (WSAStartup(MAKEWORD(2, 2), &winsockData) != 0) {
        check("Initialize Winsock", false);
        return 1;
    }

    constexpr int NODE_COUNT = 3;
    constexpr int BASE_PORT = 56521;

    const std::array<int, NODE_COUNT> nodeIds = {
        111, 112, 113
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
            "raftkv_leader_failure_node111.state",
        std::filesystem::temp_directory_path() /
            "raftkv_leader_failure_node112.state",
        std::filesystem::temp_directory_path() /
            "raftkv_leader_failure_node113.state"
    };

    std::error_code cleanupError;

    for (const auto& path : statePaths) {
        std::filesystem::remove(path, cleanupError);
        std::filesystem::remove(path.string() + ".tmp", cleanupError);
    }

    std::array<std::unique_ptr<RaftServer>, NODE_COUNT> servers;
    std::array<std::thread, NODE_COUNT> serverThreads;
    std::array<bool, NODE_COUNT> active = {false, false, false};

    auto configureNode = [&](int index) {
        servers[index] = std::make_unique<RaftServer>(
            nodeIds[index], raftPorts[index], statePaths[index].string()
        );

        for (int j = 0; j < NODE_COUNT; ++j) {
            if (j != index) {
                servers[index]->addPeer(
                    nodeIds[j], "127.0.0.1", raftPorts[j]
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
        WSACleanup();
        return 1;
    }

    ClientNetwork probeClient(59211);

    int originalLeader = -1;
    std::uint64_t probeId = 10000;

    for (int attempt = 0; attempt < 40 && originalLeader == -1;
         ++attempt) {
        for (int i = 0; i < NODE_COUNT; ++i) {
            if (sendProbe(probeClient, clientPorts[i],
                          probeId++, nodeIds[i])) {
                originalLeader = i;
                break;
            }
        }

        if (originalLeader == -1) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(250)
            );
        }
    }

    check("Discover the original elected leader",
          originalLeader != -1);

    if (originalLeader == -1) {
        stopAll();
        WSACleanup();
        return 1;
    }

    std::cout << "Original leader: Node "
              << nodeIds[originalLeader] << '\n';

    for (int i = 0; i < NODE_COUNT; ++i) {
        if (i != originalLeader) {
            stopNode(i);
        }
    }

    check("Isolate the original leader from both followers", true);

    ClientRequest request;
    request.requestId = 91001;
    request.operation = ClientOperation::PUT;
    request.key = "leader-failure-key";
    request.value = "leader-failure-value";
    request.clientId = "leader-failure-integration-client";

    SOCKET originalSocket = INVALID_SOCKET;
    bool connected = connectClientSocket(
        clientPorts[originalLeader], originalSocket
    );

    check("Connect client to isolated original leader", connected);

    bool sent = connected && sendRawRequest(originalSocket, request);

    check("Send PUT request to isolated original leader", sent);

    PersistentRaftState originalState;
    LogEntry pendingEntry;
    int pendingCount = 0;
    bool pendingFound = false;
    bool pendingUncommitted = false;

    const auto pendingDeadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(10);

    while (sent &&
           std::chrono::steady_clock::now() < pendingDeadline) {
        if (loadState(statePaths[originalLeader], originalState) &&
            findRequest(originalState, request.clientId,
                        request.requestId, pendingEntry, pendingCount)) {
            pendingFound = true;
            pendingUncommitted =
                pendingEntry.index > originalState.commitIndex;
            break;
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(100)
        );
    }

    check("Persist the pending request on the isolated leader",
          pendingFound);

    check("Verify the isolated leader has not committed the request",
          pendingFound && pendingUncommitted);

    stopNode(originalLeader);

    ClientResponse oldResponse;
    bool oldResponseReceived =
        originalSocket != INVALID_SOCKET &&
        receiveRawResponse(originalSocket, oldResponse);

    check("Old leader does not report an uncommitted write as SUCCESS",
          !oldResponseReceived ||
          oldResponse.status != ClientStatus::SUCCESS);

    if (originalSocket != INVALID_SOCKET) {
        closesocket(originalSocket);
        originalSocket = INVALID_SOCKET;
    }

    // The two surviving followers form a majority of the three-node
    // cluster and should elect a replacement leader.
    bool followersRestarted = true;

    for (int i = 0; i < NODE_COUNT; ++i) {
        if (i != originalLeader && !startNode(i)) {
            followersRestarted = false;
        }
    }

    check("Restore both surviving followers", followersRestarted);

    int replacementLeader = -1;

    for (int attempt = 0;
         attempt < 50 && replacementLeader == -1;
         ++attempt) {
        for (int i = 0; i < NODE_COUNT; ++i) {
            if (i == originalLeader) continue;

            if (sendProbe(probeClient, clientPorts[i],
                          probeId++, nodeIds[i])) {
                replacementLeader = i;
                break;
            }
        }

        if (replacementLeader == -1) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(250)
            );
        }
    }

    check("Elect a replacement leader using the surviving majority",
          replacementLeader != -1);

    bool retrySucceeded = false;

    if (replacementLeader != -1) {
        SOCKET retrySocket = INVALID_SOCKET;

        if (connectClientSocket(
                clientPorts[replacementLeader], retrySocket)) {
            bool retrySent = sendRawRequest(retrySocket, request);

            ClientResponse retryResponse;

            retrySucceeded =
                retrySent &&
                receiveRawResponse(retrySocket, retryResponse) &&
                retryResponse.requestId == request.requestId &&
                retryResponse.status == ClientStatus::SUCCESS;

            closesocket(retrySocket);
        }
    }

    check("Retry the same request identity through the replacement leader",
          retrySucceeded);

    bool survivingNodesCommitted = false;
    PersistentRaftState replacementState;

    const auto commitDeadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(12);

    while (retrySucceeded &&
           std::chrono::steady_clock::now() < commitDeadline) {
        bool allSurvivors = true;

        for (int i = 0; i < NODE_COUNT; ++i) {
            if (i == originalLeader) continue;

            PersistentRaftState state;
            LogEntry entry;
            int count = 0;

            if (!loadState(statePaths[i], state) ||
                !findRequest(state, request.clientId,
                             request.requestId, entry, count) ||
                count != 1 ||
                entry.index > state.commitIndex) {
                allSurvivors = false;
                break;
            }

            if (i == replacementLeader) {
                replacementState = state;
            }
        }

        if (allSurvivors) {
            survivingNodesCommitted = true;
            break;
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(100)
        );
    }

    check("Both surviving nodes persist exactly one committed request",
          survivingNodesCommitted);

    // Destroy the old server object. Reconstructing it causes RaftNode
    // to load its state from the original persistence file.
    servers[originalLeader].reset();

    check("Destroy the old leader server object", true);

    bool oldLeaderRestarted = startNode(originalLeader);

    check("Recreate the old leader from its persistence file",
          oldLeaderRestarted);

    bool allNodesConverged = false;

    const auto recoveryDeadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(15);

    while (oldLeaderRestarted &&
           survivingNodesCommitted &&
           std::chrono::steady_clock::now() < recoveryDeadline) {
        bool allMatch = true;
        std::uint64_t expectedIndex = 0;
        std::uint64_t expectedTerm = 0;

        for (int i = 0; i < NODE_COUNT; ++i) {
            PersistentRaftState state;
            LogEntry entry;
            int count = 0;

            if (!loadState(statePaths[i], state) ||
                !findRequest(state, request.clientId,
                             request.requestId, entry, count) ||
                count != 1 ||
                entry.index > state.commitIndex ||
                entry.key != request.key ||
                entry.value != request.value) {
                allMatch = false;
                break;
            }

            if (i == 0) {
                expectedIndex = entry.index;
                expectedTerm = entry.term;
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

    check("Recovered old leader catches up with the committed request",
          allNodesConverged);

    check("All three persisted logs contain exactly one committed copy",
          allNodesConverged);

    stopAll();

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
