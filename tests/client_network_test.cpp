#include "client/client_network.h"

#include <chrono>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

int passed = 0;
int failed = 0;

void check(
    const std::string& description,
    bool condition
) {
    if (condition) {
        std::cout << "[PASS] " << description << '\n';
        passed++;
    } else {
        std::cout << "[FAIL] " << description << '\n';
        failed++;
    }
}

int main() {

    std::cout << "===== Client Network Tests =====\n\n";

    // Test 1: Invalid port must be rejected.
    bool invalidPortRejected = false;

    try {
        ClientNetwork invalidServer(0);
    } catch (const std::invalid_argument&) {
        invalidPortRejected = true;
    }

    check(
        "Reject invalid client listening port",
        invalidPortRejected
    );

    // Create client and server.
    ClientNetwork server(55011);
    ClientNetwork client(55012);

    check(
        "Server initially stopped",
        !server.isRunning()
    );

    check(
        "Correct server listening port",
        server.getPort() == 55011
    );

    check(
        "Start client server",
        server.start() && server.isRunning()
    );

    check(
        "Starting an already-running server succeeds",
        server.start()
    );

    // Test 2: Request-response communication.
    std::vector<char> originalRequest = {
        'P', 'U', 'T', ' ', 'n', 'a', 'm', 'e'
    };

    std::vector<char> expectedResponse = {
        'O', 'K', ' ', 'S', 'U', 'C', 'C', 'E', 'S', 'S'
    };

    std::vector<char> receivedRequest;
    std::vector<char> receivedResponse;

    bool serverReceived = false;
    bool serverResponded = false;

    std::thread serverThread([&]() {

        SOCKET acceptedSocket = INVALID_SOCKET;

        serverReceived = server.receiveMessage(
            receivedRequest,
            acceptedSocket
        );

        if (serverReceived) {
            serverResponded = server.sendResponse(
                acceptedSocket,
                expectedResponse
            );
        }
    });

    // Allow the server thread to begin waiting.
    std::this_thread::sleep_for(
        std::chrono::milliseconds(100)
    );

    bool exchangeSucceeded = client.exchangeMessage(
        "127.0.0.1",
        55011,
        originalRequest,
        receivedResponse
    );

    serverThread.join();

    check(
        "Server receives client request",
        serverReceived
    );

    check(
        "Received request matches original request",
        receivedRequest == originalRequest
    );

    check(
        "Server sends response successfully",
        serverResponded
    );

    check(
        "Client receives server response",
        exchangeSucceeded
    );

    check(
        "Received response matches expected response",
        receivedResponse == expectedResponse
    );

    // Test 8: A slowly delivered response must use one absolute deadline.
    SOCKET slowListener = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    bool slowServerReady = false;

    if (slowListener != INVALID_SOCKET) {
        sockaddr_in slowAddress{};
        slowAddress.sin_family = AF_INET;
        slowAddress.sin_port = htons(55013);
        slowAddress.sin_addr.s_addr = inet_addr("127.0.0.1");

        int reuseAddress = 1;
        setsockopt(
            slowListener,
            SOL_SOCKET,
            SO_REUSEADDR,
            reinterpret_cast<const char*>(&reuseAddress),
            sizeof(reuseAddress)
        );

        slowServerReady =
            bind(
                slowListener,
                reinterpret_cast<sockaddr*>(&slowAddress),
                sizeof(slowAddress)
            ) != SOCKET_ERROR &&
            listen(slowListener, 1) != SOCKET_ERROR;
    }

    check(
        "Start slow-response test server",
        slowServerReady
    );

    if (slowServerReady) {
        std::thread slowServerThread([&]() {
            SOCKET acceptedSocket = accept(
                slowListener,
                nullptr,
                nullptr
            );

            if (acceptedSocket != INVALID_SOCKET) {
                std::uint32_t networkLength = htonl(4);

                bool headerSent = send(
                    acceptedSocket,
                    reinterpret_cast<const char*>(&networkLength),
                    sizeof(networkLength),
                    0
                ) == static_cast<int>(sizeof(networkLength));

                const char payload[] = {
                    'O', 'K', 'A', 'Y'
                };

                if (headerSent) {
                    send(acceptedSocket, &payload[0], 1, 0);

                    std::this_thread::sleep_for(
                        std::chrono::milliseconds(400)
                    );

                    send(acceptedSocket, &payload[1], 1, 0);

                    std::this_thread::sleep_for(
                        std::chrono::milliseconds(400)
                    );

                    send(acceptedSocket, &payload[2], 1, 0);

                    std::this_thread::sleep_for(
                        std::chrono::milliseconds(400)
                    );

                    send(acceptedSocket, &payload[3], 1, 0);
                }

                closesocket(acceptedSocket);
            }
        });

        std::this_thread::sleep_for(
            std::chrono::milliseconds(50)
        );

        std::vector<char> slowRequest = {'P'};
        std::vector<char> slowResponse;

        const auto startTime =
            std::chrono::steady_clock::now();

        bool slowExchangeSucceeded = client.exchangeMessage(
            "127.0.0.1",
            55013,
            slowRequest,
            slowResponse
        );

        const auto elapsed =
            std::chrono::steady_clock::now() - startTime;

        slowServerThread.join();
        closesocket(slowListener);

        check(
            "Slow response exceeds the absolute deadline",
            !slowExchangeSucceeded
        );

        check(
            "Slow response times out near the one-second deadline",
            elapsed >= std::chrono::milliseconds(800) &&
            elapsed < std::chrono::milliseconds(1700)
        );
    } else if (slowListener != INVALID_SOCKET) {
        closesocket(slowListener);
    }
    // Test 3: Invalid destination port.
    std::vector<char> unusedResponse;

    check(
        "Reject invalid destination port",
        !client.exchangeMessage(
            "127.0.0.1",
            70000,
            originalRequest,
            unusedResponse
        )
    );

    // Test 4: Empty request must be rejected.
    std::vector<char> emptyRequest;

    check(
        "Reject empty client request",
        !client.exchangeMessage(
            "127.0.0.1",
            55011,
            emptyRequest,
            unusedResponse
        )
    );

    // Test 5: Stop the server.
    server.stop();

    check(
        "Stop client server",
        !server.isRunning()
    );

    // Test 6: Restart the server.
    check(
        "Restart client server",
        server.start() && server.isRunning()
    );

    // Test 7: Stop while another thread is waiting for a request.
    bool receiverResult = true;
    std::vector<char> shutdownMessage;

    std::thread waitingReceiver([&]() {
        SOCKET acceptedSocket = INVALID_SOCKET;

        receiverResult = server.receiveMessage(
            shutdownMessage,
            acceptedSocket
        );
    });

    std::this_thread::sleep_for(
        std::chrono::milliseconds(100)
    );

    server.stop();

    waitingReceiver.join();

    check(
        "Stop safely while receiver is waiting",
        !receiverResult && !server.isRunning()
    );

    std::cout << "\nPassed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
