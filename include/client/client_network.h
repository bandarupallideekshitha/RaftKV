#ifndef CLIENT_NETWORK_H
#define CLIENT_NETWORK_H

#include <atomic>
#include <cstdint>
#include <mutex>
#include <string>
#include <vector>

#include <winsock2.h>
#include <ws2tcpip.h>

class ClientNetwork {
private:
    SOCKET serverSocket;
    int port;
    std::atomic<bool> running;

    // Protects listener socket lifecycle and receive operations.
    mutable std::mutex socketMutex;

    static constexpr std::uint32_t MAX_MESSAGE_SIZE =
        10 * 1024 * 1024;

    static constexpr int RECEIVE_TIMEOUT_MS = 1000;

public:
    explicit ClientNetwork(int listeningPort);

    ~ClientNetwork();

    ClientNetwork(const ClientNetwork&) = delete;
    ClientNetwork& operator=(const ClientNetwork&) = delete;

    bool start();

    void stop();

    bool isRunning() const;

    bool receiveMessage(
        std::vector<char>& message,
        SOCKET& clientSocket
    );

    bool sendResponse(
        SOCKET clientSocket,
        const std::vector<char>& message
    );

    bool exchangeMessage(
        const std::string& host,
        int destinationPort,
        const std::vector<char>& request,
        std::vector<char>& response
    );

    int getPort() const;
};

#endif
