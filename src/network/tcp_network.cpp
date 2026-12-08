
#include "network/tcp_network.h"

#include <stdexcept>
#include <iostream>

// Maximum accepted message size: 10 MB.
static constexpr std::uint32_t MAX_MESSAGE_SIZE =
    10 * 1024 * 1024;

// Outgoing TCP timeout settings.
static constexpr int CONNECT_TIMEOUT_MS = 200;
static constexpr int SEND_TIMEOUT_MS = 1000;

// Print Windows socket errors.
static void printSocketError(
    const char* operation,
    int destinationPort,
    int errorCode
) {
    std::cerr
        << "[TCP DEBUG] "
        << operation
        << " failed. Destination port: "
        << destinationPort
        << ", Windows error code: "
        << errorCode
        << std::endl;
}

// Send all bytes, even if send() transmits only part.
static bool sendAll(
    SOCKET socketHandle,
    const char* data,
    int length
) {
    int totalSent = 0;

    while (totalSent < length) {

        int sent = send(
            socketHandle,
            data + totalSent,
            length - totalSent,
            0
        );

        if (sent == SOCKET_ERROR) {

            std::cerr
                << "[TCP DEBUG] send() failed. Windows error: "
                << WSAGetLastError()
                << std::endl;

            return false;
        }

        if (sent == 0) {

            std::cerr
                << "[TCP DEBUG] Connection closed during send."
                << std::endl;

            return false;
        }

        totalSent += sent;
    }

    return true;
}

// Receive all requested bytes.
static bool receiveAll(
    SOCKET socketHandle,
    char* data,
    int length
) {
    int totalReceived = 0;

    while (totalReceived < length) {

        int received = recv(
            socketHandle,
            data + totalReceived,
            length - totalReceived,
            0
        );

        if (received == SOCKET_ERROR || received == 0) {
            return false;
        }

        totalReceived += received;
    }

    return true;
}

// Receive data with a timeout for each wait.
static bool receiveAllWithTimeout(
    SOCKET socketHandle,
    char* data,
    int length,
    int timeoutMilliseconds
) {
    int totalReceived = 0;

    while (totalReceived < length) {

        fd_set readSet;
        FD_ZERO(&readSet);
        FD_SET(socketHandle, &readSet);

        timeval timeout{};

        timeout.tv_sec = timeoutMilliseconds / 1000;
        timeout.tv_usec =
            (timeoutMilliseconds % 1000) * 1000;

        int ready = select(
            0,
            &readSet,
            nullptr,
            nullptr,
            &timeout
        );

        if (ready <= 0) {
            return false;
        }

        int received = recv(
            socketHandle,
            data + totalReceived,
            length - totalReceived,
            0
        );

        if (received == SOCKET_ERROR || received == 0) {
            return false;
        }

        totalReceived += received;
    }

    return true;
}

// Constructor.
TcpNetwork::TcpNetwork(int id, int listeningPort)
    : serverSocket(INVALID_SOCKET),
      nodeId(id),
      port(listeningPort),
      running(false) {

    if (id <= 0) {
        throw std::invalid_argument("Invalid node ID.");
    }

    if (listeningPort <= 0 || listeningPort > 65535) {
        throw std::invalid_argument("Invalid TCP port.");
    }

    WSADATA data{};

    int result = WSAStartup(MAKEWORD(2, 2), &data);

    if (result != 0) {
        throw std::runtime_error(
            "Winsock initialization failed."
        );
    }
}

// Destructor.
TcpNetwork::~TcpNetwork() {
    stop();
    WSACleanup();
}

// Start TCP server.
bool TcpNetwork::start() {

    if (running) {
        return true;
    }

    serverSocket = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    if (serverSocket == INVALID_SOCKET) {

        printSocketError(
            "Server socket creation",
            port,
            WSAGetLastError()
        );

        return false;
    }

    sockaddr_in serverAddress{};

    serverAddress.sin_family = AF_INET;
    serverAddress.sin_addr.s_addr = htonl(INADDR_ANY);
    serverAddress.sin_port = htons(
        static_cast<u_short>(port)
    );

    if (bind(
            serverSocket,
            reinterpret_cast<sockaddr*>(&serverAddress),
            sizeof(serverAddress)
        ) == SOCKET_ERROR) {

        printSocketError(
            "Server bind",
            port,
            WSAGetLastError()
        );

        closesocket(serverSocket);
        serverSocket = INVALID_SOCKET;

        return false;
    }

    if (listen(serverSocket, SOMAXCONN) == SOCKET_ERROR) {

        printSocketError(
            "Server listen",
            port,
            WSAGetLastError()
        );

        closesocket(serverSocket);
        serverSocket = INVALID_SOCKET;

        return false;
    }

    running = true;

    return true;
}

// Stop TCP server.
void TcpNetwork::stop() {

    running = false;

    if (serverSocket != INVALID_SOCKET) {

        closesocket(serverSocket);

        serverSocket = INVALID_SOCKET;
    }
}

// Check server status.
bool TcpNetwork::isRunning() const {
    return running;
}

// Send raw TCP message with a four-byte length prefix.
// Connection establishment and sending have timeouts.
bool TcpNetwork::sendMessage(
    const std::string& host,
    int destinationPort,
    const std::vector<char>& message
) {

    if (destinationPort <= 0 || destinationPort > 65535) {
        return false;
    }

    if (message.empty() ||
        message.size() > MAX_MESSAGE_SIZE) {
        return false;
    }

    SOCKET clientSocket = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    if (clientSocket == INVALID_SOCKET) {

        printSocketError(
            "Client socket creation",
            destinationPort,
            WSAGetLastError()
        );

        return false;
    }

    auto closeClient = [&clientSocket]() {

        if (clientSocket != INVALID_SOCKET) {

            closesocket(clientSocket);

            clientSocket = INVALID_SOCKET;
        }
    };

    sockaddr_in destination{};

    destination.sin_family = AF_INET;

    destination.sin_port = htons(
        static_cast<u_short>(destinationPort)
    );

    if (InetPtonA(
            AF_INET,
            host.c_str(),
            &destination.sin_addr
        ) != 1) {

        printSocketError(
            "Invalid destination IP address",
            destinationPort,
            WSAGetLastError()
        );

        closeClient();

        return false;
    }

    // Enable non-blocking mode for connection establishment.
    u_long nonBlocking = 1;

    if (ioctlsocket(
            clientSocket,
            FIONBIO,
            &nonBlocking
        ) == SOCKET_ERROR) {

        printSocketError(
            "Enable non-blocking mode",
            destinationPort,
            WSAGetLastError()
        );

        closeClient();

        return false;
    }

    int connectResult = connect(
        clientSocket,
        reinterpret_cast<sockaddr*>(&destination),
        sizeof(destination)
    );

    if (connectResult == SOCKET_ERROR) {

        int error = WSAGetLastError();

        if (error != WSAEWOULDBLOCK &&
            error != WSAEINPROGRESS &&
            error != WSAEALREADY) {

            printSocketError(
                "TCP connect",
                destinationPort,
                error
            );

            closeClient();

            return false;
        }

        // Wait for the connection to complete.
        fd_set writeSet;

        FD_ZERO(&writeSet);
        FD_SET(clientSocket, &writeSet);

        timeval connectTimeout{};

        connectTimeout.tv_sec =
            CONNECT_TIMEOUT_MS / 1000;

        connectTimeout.tv_usec =
            (CONNECT_TIMEOUT_MS % 1000) * 1000;

        int ready = select(
            0,
            nullptr,
            &writeSet,
            nullptr,
            &connectTimeout
        );

        if (ready == 0) {

            std::cerr
                << "[TCP DEBUG] Connection timed out. Port: "
                << destinationPort
                << std::endl;

            closeClient();

            return false;
        }

        if (ready == SOCKET_ERROR) {

            printSocketError(
                "Connection select",
                destinationPort,
                WSAGetLastError()
            );

            closeClient();

            return false;
        }

        // Check whether the connection actually succeeded.
        int socketError = 0;

        int socketErrorLength = sizeof(socketError);

        if (getsockopt(
                clientSocket,
                SOL_SOCKET,
                SO_ERROR,
                reinterpret_cast<char*>(&socketError),
                &socketErrorLength
            ) == SOCKET_ERROR) {

            printSocketError(
                "Check connection result",
                destinationPort,
                WSAGetLastError()
            );

            closeClient();

            return false;
        }

        if (socketError != 0) {

            printSocketError(
                "Connection establishment",
                destinationPort,
                socketError
            );

            closeClient();

            return false;
        }
    }

    // Restore blocking mode.
    nonBlocking = 0;

    if (ioctlsocket(
            clientSocket,
            FIONBIO,
            &nonBlocking
        ) == SOCKET_ERROR) {

        printSocketError(
            "Restore blocking mode",
            destinationPort,
            WSAGetLastError()
        );

        closeClient();

        return false;
    }

    // Configure the send timeout.
    DWORD sendTimeout = SEND_TIMEOUT_MS;

    if (setsockopt(
            clientSocket,
            SOL_SOCKET,
            SO_SNDTIMEO,
            reinterpret_cast<const char*>(&sendTimeout),
            sizeof(sendTimeout)
        ) == SOCKET_ERROR) {

        printSocketError(
            "Configure send timeout",
            destinationPort,
            WSAGetLastError()
        );

        closeClient();

        return false;
    }

    // Send message length.
    std::uint32_t messageLength =
        htonl(static_cast<std::uint32_t>(message.size()));

    bool success = sendAll(
        clientSocket,
        reinterpret_cast<const char*>(&messageLength),
        sizeof(messageLength)
    );

    // Send message contents.
    if (success) {

        success = sendAll(
            clientSocket,
            message.data(),
            static_cast<int>(message.size())
        );
    }

    if (!success) {

        std::cerr
            << "[TCP DEBUG] Message transmission failed. "
            << "Destination port: "
            << destinationPort
            << std::endl;
    }

    shutdown(clientSocket, SD_BOTH);

    closeClient();

    return success;
}

// Receive one raw TCP message using blocking accept.
bool TcpNetwork::receiveMessage(
    std::vector<char>& message
) {

    message.clear();

    if (!running || serverSocket == INVALID_SOCKET) {
        return false;
    }

    SOCKET clientSocket = accept(
        serverSocket,
        nullptr,
        nullptr
    );

    if (clientSocket == INVALID_SOCKET) {
        return false;
    }

    std::uint32_t networkLength = 0;

    bool success = receiveAll(
        clientSocket,
        reinterpret_cast<char*>(&networkLength),
        sizeof(networkLength)
    );

    if (!success) {

        closesocket(clientSocket);

        return false;
    }

    std::uint32_t messageLength = ntohl(networkLength);

    if (messageLength == 0 ||
        messageLength > MAX_MESSAGE_SIZE) {

        closesocket(clientSocket);

        return false;
    }

    message.resize(messageLength);

    success = receiveAll(
        clientSocket,
        message.data(),
        static_cast<int>(messageLength)
    );

    shutdown(clientSocket, SD_BOTH);

    closesocket(clientSocket);

    if (!success) {

        message.clear();

        return false;
    }

    return true;
}

// Receive one raw TCP message with a timeout.
bool TcpNetwork::receiveMessage(
    std::vector<char>& message,
    int timeoutMilliseconds
) {
    message.clear();

    if (!running ||
        serverSocket == INVALID_SOCKET ||
        timeoutMilliseconds < 0) {
        return false;
    }

    fd_set readSet;
    FD_ZERO(&readSet);
    FD_SET(serverSocket, &readSet);

    timeval timeout{};
    timeout.tv_sec = timeoutMilliseconds / 1000;
    timeout.tv_usec =
        (timeoutMilliseconds % 1000) * 1000;

    int ready = select(
        0, &readSet, nullptr, nullptr, &timeout
    );

    if (ready <= 0) {
        return false;
    }

    SOCKET clientSocket = accept(
        serverSocket, nullptr, nullptr
    );

    if (clientSocket == INVALID_SOCKET) {
        std::cout << "[TCP DEBUG] Accept failed on port "
                  << port << std::endl;
        return false;
    }

    std::cout << "[TCP DEBUG] Accepted connection on port "
              << port << std::endl;

    std::uint32_t networkLength = 0;

    bool success = receiveAllWithTimeout(
        clientSocket,
        reinterpret_cast<char*>(&networkLength),
        sizeof(networkLength),
        timeoutMilliseconds
    );

    if (!success) {
        std::cout << "[TCP DEBUG] Message header receive failed on port "
                  << port << std::endl;
        closesocket(clientSocket);
        return false;
    }

    std::uint32_t messageLength = ntohl(networkLength);

    if (messageLength == 0 ||
        messageLength > MAX_MESSAGE_SIZE) {
        std::cout << "[TCP DEBUG] Invalid message length on port "
                  << port << ": " << messageLength << std::endl;
        closesocket(clientSocket);
        return false;
    }

    message.resize(messageLength);

    success = receiveAllWithTimeout(
        clientSocket,
        message.data(),
        static_cast<int>(messageLength),
        timeoutMilliseconds
    );

    shutdown(clientSocket, SD_BOTH);
    closesocket(clientSocket);

    if (!success) {
        std::cout << "[TCP DEBUG] Message payload receive failed on port "
                  << port << std::endl;
        message.clear();
        return false;
    }

    std::cout << "[TCP DEBUG] Complete message received on port "
              << port << std::endl;

    return true;
}

// Helper to send typed Raft messages.
template <typename Message>
static bool sendTypedMessage(
    TcpNetwork& network,
    const std::string& host,
    int destinationPort,
    const Message& message,
    int localNodeId
) {

    if (message.from != localNodeId) {
        return false;
    }

    std::vector<char> data =
        MessageSerializer::serialize(message);

    if (data.empty()) {
        return false;
    }

    return network.sendMessage(
        host,
        destinationPort,
        data
    );
}

// Helper to receive typed Raft messages.
template <typename Message>
static bool receiveTypedMessage(
    TcpNetwork& network,
    Message& message,
    int localNodeId
) {

    std::vector<char> data;

    if (!network.receiveMessage(data)) {
        return false;
    }

    Message receivedMessage{};

    if (!MessageSerializer::deserialize(
            data,
            receivedMessage
        )) {

        return false;
    }

    if (receivedMessage.to != localNodeId) {
        return false;
    }

    message = receivedMessage;

    return true;
}

// Send RequestVote.
bool TcpNetwork::sendMessage(
    const std::string& host,
    int destinationPort,
    const RequestVoteMessage& message
) {
    return sendTypedMessage(
        *this, host, destinationPort, message, nodeId
    );
}

// Send RequestVote response.
bool TcpNetwork::sendMessage(
    const std::string& host,
    int destinationPort,
    const RequestVoteResponseMessage& message
) {
    return sendTypedMessage(
        *this, host, destinationPort, message, nodeId
    );
}

// Send AppendEntries.
bool TcpNetwork::sendMessage(
    const std::string& host,
    int destinationPort,
    const AppendEntriesMessage& message
) {
    return sendTypedMessage(
        *this, host, destinationPort, message, nodeId
    );
}

// Send AppendEntries response.
bool TcpNetwork::sendMessage(
    const std::string& host,
    int destinationPort,
    const AppendEntriesResponseMessage& message
) {
    return sendTypedMessage(
        *this, host, destinationPort, message, nodeId
    );
}

// Receive RequestVote.
bool TcpNetwork::receiveMessage(
    RequestVoteMessage& message
) {
    return receiveTypedMessage(
        *this, message, nodeId
    );
}

// Receive RequestVote response.
bool TcpNetwork::receiveMessage(
    RequestVoteResponseMessage& message
) {
    return receiveTypedMessage(
        *this, message, nodeId
    );
}

// Receive AppendEntries.
bool TcpNetwork::receiveMessage(
    AppendEntriesMessage& message
) {
    return receiveTypedMessage(
        *this, message, nodeId
    );
}

// Receive AppendEntries response.
bool TcpNetwork::receiveMessage(
    AppendEntriesResponseMessage& message
) {
    return receiveTypedMessage(
        *this, message, nodeId
    );
}


// Send InstallSnapshot.
bool TcpNetwork::sendMessage(
    const std::string& host,
    int destinationPort,
    const InstallSnapshotMessage& message
) {
    return sendTypedMessage(
        *this, host, destinationPort, message, nodeId
    );
}

// Send InstallSnapshot response.
bool TcpNetwork::sendMessage(
    const std::string& host,
    int destinationPort,
    const InstallSnapshotResponseMessage& message
) {
    return sendTypedMessage(
        *this, host, destinationPort, message, nodeId
    );
}

// Receive InstallSnapshot.
bool TcpNetwork::receiveMessage(
    InstallSnapshotMessage& message
) {
    return receiveTypedMessage(*this, message, nodeId);
}

// Receive InstallSnapshot response.
bool TcpNetwork::receiveMessage(
    InstallSnapshotResponseMessage& message
) {
    return receiveTypedMessage(*this, message, nodeId);
}
// Get node ID.
int TcpNetwork::getNodeId() const {
    return nodeId;
}

// Get port.
int TcpNetwork::getPort() const {
    return port;
}
