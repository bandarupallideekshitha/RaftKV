

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <chrono>

#include "raft/raft_server.h"

static std::atomic<bool> shutdownRequested{false};

void handleSignal(int signal) {
    if (signal == SIGINT || signal == SIGTERM) {
        shutdownRequested = true;
    }
}

int main(int argc, char* argv[]) {

    if (argc != 2) {
        std::cerr
            << "Usage: raft_server <node_id>\n"
            << "Example: raft_server 1\n";
        return 1;
    }

    char* end = nullptr;
    long parsedId = std::strtol(argv[1], &end, 10);

    if (end == argv[1] || *end != '\0' ||
        parsedId < 1 || parsedId > 3) {
        std::cerr << "Node ID must be 1, 2, or 3.\n";
        return 1;
    }

    int nodeId = static_cast<int>(parsedId);

    const int ports[] = {5001, 5002, 5003};
    const int port = ports[nodeId - 1];

    const std::string persistenceFile =
        "node_" + std::to_string(nodeId) + "_raft_data.txt";

    try {
        RaftServer server(nodeId, port, persistenceFile);

        for (int peerId = 1; peerId <= 3; ++peerId) {
            if (peerId == nodeId) {
                continue;
            }

            server.addPeer(
                peerId,
                "127.0.0.1",
                ports[peerId - 1]
            );
        }

        std::signal(SIGINT, handleSignal);
        std::signal(SIGTERM, handleSignal);

        std::cout
            << "================================\n"
            << "       RaftKV TCP Server\n"
            << "================================\n";

        std::cout << "Node ID: " << nodeId << '\n';
        std::cout << "Port: " << port << '\n';
        std::cout << "Storage: " << persistenceFile << '\n';

        if (!server.start()) {
            std::cerr << "Failed to start TCP server.\n";
            return 1;
        }

        std::cout << "TCP server started successfully.\n";
        std::cout << "Waiting for Raft messages...\n";
        std::cout << "Press Ctrl+C to stop.\n";

        std::thread shutdownMonitor([&server]() {
            while (!shutdownRequested.load()) {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(50)
                );
            }

            server.stop();
        });

        server.run();

        if (shutdownMonitor.joinable()) {
            shutdownMonitor.join();
        }

        std::cout << "Raft server stopped safely.\n";
    }
    catch (const std::exception& error) {
        std::cerr << "Server error: " << error.what() << '\n';
        return 1;
    }

    return 0;
}
