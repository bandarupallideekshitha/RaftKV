#include "client/client_network.h"
#include "client/client_serializer.h"

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>


// Load the persistent identity of this RaftKV client installation.
std::string loadOrCreateClientId() {
    const char* base = std::getenv("APPDATA");

    if (base == nullptr || *base == '\0') {
        base = std::getenv("USERPROFILE");
    }

    if (base == nullptr || *base == '\0') {
        base = std::getenv("HOME");
    }

    std::filesystem::path directory =
        (base != nullptr && *base != '\0')
            ? std::filesystem::path(base) / "RaftKV"
            : std::filesystem::current_path() / ".raftkv";

    std::filesystem::create_directories(directory);

    const std::filesystem::path idFile = directory / "client_id";

    std::ifstream input(idFile);
    std::string existingId;

    if (std::getline(input, existingId) &&
        existingId.size() == 32) {

        bool valid = true;

        for (char character : existingId) {
            if (!((character >= '0' && character <= '9') ||
                  (character >= 'a' && character <= 'f'))) {
                valid = false;
                break;
            }
        }

        if (valid) {
            return existingId;
        }
    }

    std::random_device randomDevice;
    std::mt19937_64 generator(randomDevice());
    std::uniform_int_distribution<int> distribution(0, 15);

    const char* hexadecimal = "0123456789abcdef";

    std::string newId;
    newId.reserve(32);

    for (int i = 0; i < 32; ++i) {
        newId += hexadecimal[distribution(generator)];
    }

    std::ofstream output(idFile, std::ios::trunc);

    if (!output) {
        throw std::runtime_error("Could not create client identity file.");
    }

    output << newId << '\n';

    if (!output) {
        throw std::runtime_error("Could not save client identity.");
    }

    return newId;
}
int main(int argc, char* argv[]) {
    if (argc < 4) {
        std::cout
            << "Usage:\n"
            << "  raftkv_client <node_id> PUT <key> <value>\n"
            << "  raftkv_client <node_id> GET <key>\n"
            << "  raftkv_client <node_id> DELETE <key>\n";
        return 1;
    }

    int nodeId = 0;

    try {
        nodeId = std::stoi(argv[1]);
    }
    catch (...) {
        std::cerr << "Invalid node ID.\n";
        return 1;
    }

    if (nodeId < 1 || nodeId > 3) {
        std::cerr << "Node ID must be 1, 2, or 3.\n";
        return 1;
    }

    std::string operation = argv[2];

    ClientRequest request;

    if (operation == "PUT") {
        if (argc != 5) {
            std::cerr << "PUT requires a key and value.\n";
            return 1;
        }

        request.operation = ClientOperation::PUT;
        request.key = argv[3];
        request.value = argv[4];
    }
    else if (operation == "GET") {
        if (argc != 4) {
            std::cerr << "GET requires a key.\n";
            return 1;
        }

        request.operation = ClientOperation::GET;
        request.key = argv[3];
    }
    else if (operation == "DELETE") {
        if (argc != 4) {
            std::cerr << "DELETE requires a key.\n";
            return 1;
        }

        request.operation = ClientOperation::REMOVE;
        request.key = argv[3];
    }
    else {
        std::cerr << "Unknown operation.\n";
        return 1;
    }

    request.requestId =
        static_cast<std::uint64_t>(
            std::chrono::steady_clock::now()
                .time_since_epoch().count()
        );
    request.clientId = loadOrCreateClientId();

    try {
        ClientNetwork network(6000 + nodeId);

        std::string host = "127.0.0.1";
        int port = 6000 + nodeId;

        // Limit redirects to prevent an endless redirect loop.
        for (int attempt = 0; attempt < 4; ++attempt) {
            std::vector<char> requestData;
            std::vector<char> responseData;

            if (!ClientMessageSerializer::serializeRequest(
                    request, requestData)) {
                std::cerr << "Request serialization failed.\n";
                return 1;
            }

            std::cout << "Connecting to "
                      << host << ":" << port << "...\n";

            if (!network.exchangeMessage(
                    host, port, requestData, responseData)) {
                std::cerr << "TCP request failed.\n";
                return 1;
            }

            ClientResponse response;

            if (!ClientMessageSerializer::deserializeResponse(
                    responseData, response)) {
                std::cerr << "Invalid server response.\n";
                return 1;
            }

            if (response.requestId != request.requestId) {
                std::cerr << "Response request ID mismatch.\n";
                return 1;
            }

            if (response.status == ClientStatus::NOT_LEADER) {
                if (response.leaderHost.empty() ||
                    response.leaderPort == 0) {
                    std::cerr
                        << "Leader address is not available.\n";
                    return 1;
                }

                host = response.leaderHost;
                port = response.leaderPort;

                std::cout << "Redirecting to leader Node "
                          << response.leaderId << "...\n";
                continue;
            }

            std::cout << "\n===== RaftKV Response =====\n";
            std::cout << "Message: " << response.message << '\n';

            switch (response.status) {
                case ClientStatus::SUCCESS:
                    std::cout << "Status: SUCCESS\n";
                    if (request.operation == ClientOperation::GET) {
                        std::cout << "Value: " << response.value << '\n';
                    }
                    return 0;

                case ClientStatus::NOT_FOUND:
                    std::cout << "Status: NOT FOUND\n";
                    return 1;

                case ClientStatus::TIMEOUT:
                    std::cout << "Status: TIMEOUT\n";
                    return 1;

                case ClientStatus::INVALID_REQUEST:
                    std::cout << "Status: INVALID REQUEST\n";
                    return 1;

                case ClientStatus::INTERNAL_ERROR:
                    std::cout << "Status: INTERNAL ERROR\n";
                    return 1;

                case ClientStatus::NOT_LEADER:
                    break;
            }
        }

        std::cerr << "Too many leader redirects.\n";
        return 1;
    }
    catch (const std::exception& error) {
        std::cerr << "Client error: " << error.what() << '\n';
        return 1;
    }

    return 1;
}
