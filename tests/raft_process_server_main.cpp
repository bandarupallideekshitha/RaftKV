#include <cstdlib>
#include <iostream>
#include <string>

#include "raft/raft_server.h"

int main(int argc, char* argv[]) {
    if (argc != 4) {
        std::cerr
            << "Usage: raft_process_server <node_id> <base_port> <persistence_file>\n";
        return 1;
    }

    char* end = nullptr;
    long parsedId = std::strtol(argv[1], &end, 10);

    if (end == argv[1] || *end != '\0' ||
        parsedId < 1 || parsedId > 3) {
        std::cerr << "Node ID must be 1, 2, or 3.\n";
        return 1;
    }

    end = nullptr;
    long parsedBasePort = std::strtol(argv[2], &end, 10);

    if (end == argv[2] || *end != '\0' ||
        parsedBasePort < 1 || parsedBasePort > 64533) {
        std::cerr << "Invalid base port.\n";
        return 1;
    }

    const int nodeId = static_cast<int>(parsedId);
    const int basePort = static_cast<int>(parsedBasePort);
    const int port = basePort + nodeId - 1;
    const std::string persistenceFile = argv[3];

    try {
        RaftServer server(nodeId, port, persistenceFile);

        for (int peerId = 1; peerId <= 3; ++peerId) {
            if (peerId == nodeId) {
                continue;
            }

            server.addPeer(
                peerId,
                "127.0.0.1",
                basePort + peerId - 1
            );
        }

        if (!server.start()) {
            std::cerr << "Failed to start process-test server.\n";
            return 1;
        }

        std::cout
            << "PROCESS_TEST_SERVER_READY "
            << nodeId << " " << port << std::endl;

        server.run();
        server.stop();
    }
    catch (const std::exception& error) {
        std::cerr << "Server error: " << error.what() << '\n';
        return 1;
    }

    return 0;
}
