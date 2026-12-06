
#include "network/tcp_network.h"

#include <chrono>
#include <iostream>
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

int main() {
    std::cout << "===== TCP Network Tests =====\n\n";

    // Create a TCP server for node 1.
    TcpNetwork server(1, 55001);

    check(
        "TCP server initially stopped",
        !server.isRunning()
    );

    check(
        "Correct node ID",
        server.getNodeId() == 1
    );

    check(
        "Correct listening port",
        server.getPort() == 55001
    );

    // Start the server.
    bool started = server.start();

    check(
        "Start TCP server",
        started && server.isRunning()
    );

    // Starting an already-running server should succeed.
    check(
        "Starting an already-running server",
        server.start()
    );

    // Prepare a message.
    std::vector<char> originalMessage = {
        'H', 'e', 'l', 'l', 'o',
        ' ', 'R', 'a', 'f', 't', 'K', 'V'
    };

    std::vector<char> receivedMessage;

    bool received = false;

    // Receive in a separate thread because accept() blocks.
    std::thread receiver([&]() {
        received = server.receiveMessage(receivedMessage);
    });

    // Give the receiver thread time to enter accept().
    std::this_thread::sleep_for(
        std::chrono::milliseconds(100)
    );

    // Send a message to the local server.
    TcpNetwork client(2, 55002);

    bool sent = client.sendMessage(
        "127.0.0.1",
        55001,
        originalMessage
    );

    check(
        "Send TCP message",
        sent
    );

    // Wait for the receiver to finish.
    receiver.join();

    check(
        "Receive TCP message",
        received
    );

    check(
        "Received message matches sent message",
        received && receivedMessage == originalMessage
    );

    // Empty messages should be rejected.
    std::vector<char> emptyMessage;

    check(
        "Reject empty TCP message",
        !client.sendMessage(
            "127.0.0.1",
            55001,
            emptyMessage
        )
    );

    // Invalid destination ports should be rejected.
    check(
        "Reject invalid destination port",
        !client.sendMessage(
            "127.0.0.1",
            70000,
            originalMessage
        )
    );

    // Stop the server.
    server.stop();

    check(
        "Stop TCP server",
        !server.isRunning()
    );

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
