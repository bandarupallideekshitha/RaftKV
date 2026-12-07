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
            socket,
            data + sent,
            static_cast<int>(size - sent),
            0
        );

        if (result <= 0) {
            return false;
        }

        sent += static_cast<std::size_t>(result);
    }

    return true;
}

bool receiveAllBytes(SOCKET socket, char* data, std::size_t size) {
    std::size_t received = 0;

    while (received < size) {
        int result = recv(
            socket,
            data + received,
            static_cast<int>(size - received),
            0
        );

        if (result <= 0) {
            return false;
        }

        received += static_cast<std::size_t>(result);
    }

    return true;
}

bool connectClientSocket(int port, SOCKET& socket) {
    socket = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);

    if (socket == INVALID_SOCKET) {
        return false;
    }

    DWORD timeout = 12000;
    setsockopt(
        socket,
        SOL_SOCKET,
        SO_RCVTIMEO,
        reinterpret_cast<const char*>(&timeout),
        sizeof(timeout)
    );

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(static_cast<u_short>(port));

    if (inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) != 1) {
        closesocket(socket);
        socket = INVALID_SOCKET;
        return false;
    }

    if (connect(
            socket,
            reinterpret_cast<sockaddr*>(&address),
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

    std::uint32_t networkLength =
        htonl(static_cast<std::uint32_t>(payload.size()));

    if (!sendAllBytes(
            socket,
            reinterpret_cast<const char*>(&networkLength),
            sizeof(networkLength)
        )) {
        return false;
    }

    return sendAllBytes(socket, payload.data(), payload.size());
}

bool receiveRawResponse(SOCKET socket, ClientResponse& response) {
    std::uint32_t networkLength = 0;

    if (!receiveAllBytes(
            socket,
            reinterpret_cast<char*>(&networkLength),
            sizeof(networkLength)
        )) {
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

bool sendProbe(
    ClientNetwork& client,
    int port,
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
            port,
            requestBytes,
            responseBytes)) {
        return false;
    }

    return ClientMessageSerializer::deserializeResponse(
        responseBytes, response
    );
}

bool loadState(
    const std::filesystem::path& path,
    PersistentRaftState& state
) {
    RaftStorage storage(path.string());
    return storage.load(state);
}

int main() {
    std::cout << "===== Pending Client Deduplication Tests =====\n\n";

    WSADATA winsockData{};

    if (WSAStartup(MAKEWORD(2, 2), &winsockData) != 0) {
        check("Initialize Winsock", false);
        return 1;
    }

    constexpr int BASE_PORT = 56421;
    constexpr int NODE_COUNT = 3;

    const std::array<int, NODE_COUNT> nodeIds = {
        101, 102, 103
    };

    const std::array<int, NODE_COUNT> raftPorts = {
        BASE_PORT, BASE_PORT + 1, BASE_PORT + 2
    };

    const std::array<int, NODE_COUNT> clientPorts = {
        BASE_PORT + 1000,
        BASE_PORT + 1001,
        BASE_PORT + 1002
    };

    const auto tempDirectory =
        std::filesystem::temp_directory_path();

    const std::array<std::filesystem::path, NODE_COUNT> statePaths = {
        tempDirectory / "raftkv_pending_dedup_node101.state",
        tempDirectory / "raftkv_pending_dedup_node102.state",
        tempDirectory / "raftkv_pending_dedup_node103.state"
    };

    std::error_code cleanupError;

    for (const auto& path : statePaths) {
        std::filesystem::remove(path, cleanupError);
        std::filesystem::remove(
            path.string() + ".tmp",
            cleanupError
        );
    }

    RaftServer server1(nodeIds[0], raftPorts[0], statePaths[0].string());
    RaftServer server2(nodeIds[1], raftPorts[1], statePaths[1].string());
    RaftServer server3(nodeIds[2], raftPorts[2], statePaths[2].string());

    std::array<RaftServer*, NODE_COUNT> servers = {
        &server1, &server2, &server3
    };

    for (int i = 0; i < NODE_COUNT; ++i) {
        for (int j = 0; j < NODE_COUNT; ++j) {
            if (i != j) {
                servers[i]->addPeer(
                    nodeIds[j],
                    "127.0.0.1",
                    raftPorts[j]
                );
            }
        }
    }

    std::array<std::thread, NODE_COUNT> serverThreads;
    std::array<bool, NODE_COUNT> active = {false, false, false};

    auto startNode = [&](int index) {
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
        if (!active[index]) {
            return;
        }

        servers[index]->stop();

        if (serverThreads[index].joinable()) {
            serverThreads[index].join();
        }

        active[index] = false;
    };

    bool allStarted = true;

    for (int i = 0; i < NODE_COUNT; ++i) {
        if (!startNode(i)) {
            allStarted = false;
            break;
        }
    }

    check("Start all three Raft servers", allStarted);

    if (!allStarted) {
        for (int i = 0; i < NODE_COUNT; ++i) {
            stopNode(i);
        }

        WSACleanup();
        return 1;
    }

    ClientNetwork probeClient(59101);

    int leaderIndex = -1;
    std::uint64_t probeRequestId = 3000;

    // Find the leader by sending GET probes while all three nodes are online.
    for (int attempt = 0; attempt < 20 && leaderIndex == -1; ++attempt) {
        for (int i = 0; i < NODE_COUNT; ++i) {
            ClientRequest probe;
            probe.requestId = probeRequestId++;
            probe.operation = ClientOperation::GET;
            probe.key = "pending-dedup-leader-probe";
            probe.clientId = "pending-dedup-probe-client";

            ClientResponse response;

            if (sendProbe(
                    probeClient,
                    clientPorts[i],
                    probe,
                    response
                ) &&
                response.leaderId == nodeIds[i] &&
                response.status != ClientStatus::NOT_LEADER) {
                leaderIndex = i;
                break;
            }
        }

        if (leaderIndex == -1) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(250)
            );
        }
    }

    check("Discover the elected Raft leader", leaderIndex != -1);

    if (leaderIndex == -1) {
        for (int i = 0; i < NODE_COUNT; ++i) {
            stopNode(i);
        }

        WSACleanup();
        return 1;
    }

    std::cout << "Discovered leader: Node "
              << nodeIds[leaderIndex] << '\n';

    // Stop both followers. The leader remains running but cannot reach a
    // majority, so its next PUT must remain uncommitted.
    for (int i = 0; i < NODE_COUNT; ++i) {
        if (i != leaderIndex) {
            stopNode(i);
        }
    }

    check("Stop both followers while keeping the leader running", true);

    ClientRequest original;
    original.requestId = 9001;
    original.operation = ClientOperation::PUT;
    original.key = "pending-dedup-key";
    original.value = "pending-dedup-value";
    original.clientId = "pending-dedup-integration-client";

    SOCKET firstSocket = INVALID_SOCKET;
    SOCKET secondSocket = INVALID_SOCKET;

    bool firstConnected =
        connectClientSocket(clientPorts[leaderIndex], firstSocket);

    bool firstSent =
        firstConnected && sendRawRequest(firstSocket, original);

    check("Send the first PUT while the leader has no quorum", firstSent);

    // Wait until the first request is present in the leader's persisted log.
    bool firstEntryPersisted = false;
    std::uint64_t originalEntryIndex = 0;

    const auto persistenceDeadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(6);

    while (std::chrono::steady_clock::now() < persistenceDeadline) {
        PersistentRaftState state;

        if (loadState(statePaths[leaderIndex], state)) {
            for (const LogEntry& entry : state.logEntries) {
                if (entry.clientId == original.clientId &&
                    entry.requestId == original.requestId) {
                    firstEntryPersisted = true;
                    originalEntryIndex = entry.index;
                    break;
                }
            }
        }

        if (firstEntryPersisted) {
            break;
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(50)
        );
    }

    check("First request is persisted in the leader log", firstEntryPersisted);

    bool firstStillUncommitted = false;

    if (firstEntryPersisted) {
        PersistentRaftState state;

        firstStillUncommitted =
            loadState(statePaths[leaderIndex], state) &&
            originalEntryIndex > state.commitIndex;
    }

    check("First request remains uncommitted without a majority",
          firstStillUncommitted);

    bool secondConnected =
        connectClientSocket(clientPorts[leaderIndex], secondSocket);

    bool secondSent =
        secondConnected && sendRawRequest(secondSocket, original);

    check("Send the identical PUT again before restoring followers",
          secondSent);

    // Allow the server to receive and process the second client connection.
    std::this_thread::sleep_for(std::chrono::milliseconds(1400));

    PersistentRaftState pendingState;
    std::size_t pendingMatches = 0;
    bool pendingStateLoaded =
        loadState(statePaths[leaderIndex], pendingState);

    if (pendingStateLoaded) {
        for (const LogEntry& entry : pendingState.logEntries) {
            if (entry.clientId == original.clientId &&
                entry.requestId == original.requestId) {
                ++pendingMatches;
            }
        }
    }

    check("Duplicate requests have only one log entry before recovery",
          pendingStateLoaded && pendingMatches == 1);

    check("Duplicate request is still uncommitted before recovery",
          pendingStateLoaded &&
          originalEntryIndex > pendingState.commitIndex);

    // Restore both followers. The leader can now replicate and commit.
    bool followersRestarted = true;

    for (int i = 0; i < NODE_COUNT; ++i) {
        if (i != leaderIndex && !startNode(i)) {
            followersRestarted = false;
            break;
        }
    }

    check("Restart both followers", followersRestarted);

    ClientResponse firstResponse;
    ClientResponse secondResponse;

    bool firstReceived =
        firstSocket != INVALID_SOCKET &&
        receiveRawResponse(firstSocket, firstResponse);

    bool secondReceived =
        secondSocket != INVALID_SOCKET &&
        receiveRawResponse(secondSocket, secondResponse);

    check("First waiting client receives a response", firstReceived);
    check("Second waiting client receives a response", secondReceived);

    check("First waiting client receives SUCCESS",
          firstReceived &&
          firstResponse.status == ClientStatus::SUCCESS);

    check("Duplicate waiting client also receives SUCCESS",
          secondReceived &&
          secondResponse.status == ClientStatus::SUCCESS);

    if (firstSocket != INVALID_SOCKET) {
        closesocket(firstSocket);
    }

    if (secondSocket != INVALID_SOCKET) {
        closesocket(secondSocket);
    }

    // Stop every server before inspecting the final persisted state.
    for (int i = 0; i < NODE_COUNT; ++i) {
        stopNode(i);
    }

    PersistentRaftState finalState;
    bool finalStateLoaded =
        loadState(statePaths[leaderIndex], finalState);

    check("Reload the leader's final persisted state", finalStateLoaded);

    if (finalStateLoaded) {
        std::size_t matchingEntries = 0;
        std::uint64_t matchingIndex = 0;

        for (const LogEntry& entry : finalState.logEntries) {
            if (entry.clientId == original.clientId &&
                entry.requestId == original.requestId) {
                ++matchingEntries;
                matchingIndex = entry.index;
            }
        }

        check("Identical pending requests appear exactly once in the log",
              matchingEntries == 1);

        check("The single request is committed",
              matchingEntries == 1 &&
              matchingIndex <= finalState.commitIndex);

        check("The committed entry contains the original value",
              matchingEntries == 1 &&
              finalState.logEntries[matchingIndex - 1].value ==
                  original.value);
    }

    for (const auto& path : statePaths) {
        std::filesystem::remove(path, cleanupError);
        std::filesystem::remove(
            path.string() + ".tmp",
            cleanupError
        );
    }

    WSACleanup();

    std::cout << "\nPassed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
