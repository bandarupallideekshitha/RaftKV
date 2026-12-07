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

