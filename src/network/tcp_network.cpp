#
#include "network/tcp_network.h"

#include <stdexcept>

// Maximum accepted message size: 10 MB.
static constexpr std::uint32_t MAX_MESSAGE_SIZE =
    10 * 1024 * 1024;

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

        if (sent == SOCKET_ERROR || sent == 0) {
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

        closesocket(serverSocket);
        serverSocket = INVALID_SOCKET;
        return false;
    }

    if (listen(serverSocket, SOMAXCONN) == SOCKET_ERROR) {
        closesocket(serverSocket);
        serverSocket = INVALID_SOCKET;
        return false;
    }

    running = true;
    return true;
}

// Stop TCP server.
void TcpNetwork::stop() {
    if (serverSocket != INVALID_SOCKET) {
        closesocket(serverSocket);
        serverSocket = INVALID_SOCKET;
    }

    running = false;
}

// Check server status.
bool TcpNetwork::isRunning() const {
    return running;
}

// Send raw TCP message with a four-byte length prefix.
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
        return false;
    }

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

        closesocket(clientSocket);
        return false;
    }

    if (connect(
            clientSocket,
            reinterpret_cast<sockaddr*>(&destination),
            sizeof(destination)
        ) == SOCKET_ERROR) {

        closesocket(clientSocket);
        return false;
    }

    std::uint32_t messageLength =
        htonl(static_cast<std::uint32_t>(message.size()));

    bool success = sendAll(
        clientSocket,
        reinterpret_cast<const char*>(&messageLength),
        sizeof(messageLength)
    );

    if (success) {
        success = sendAll(
            clientSocket,
            message.data(),
            static_cast<int>(message.size())
        );
    }

    shutdown(clientSocket, SD_BOTH);
    closesocket(clientSocket);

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

    // Wait for an incoming connection.
    fd_set readSet;
    FD_ZERO(&readSet);
    FD_SET(serverSocket, &readSet);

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

    SOCKET clientSocket = accept(
        serverSocket,
        nullptr,
        nullptr
    );

    if (clientSocket == INVALID_SOCKET) {
        return false;
    }

    // Read the four-byte message length with a timeout.
    std::uint32_t networkLength = 0;

    bool success = receiveAllWithTimeout(
        clientSocket,
        reinterpret_cast<char*>(&networkLength),
        sizeof(networkLength),
        timeoutMilliseconds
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

    // Read the actual message with a timeout.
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
        message.clear();
        return false;
    }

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

// Get node ID.
int TcpNetwork::getNodeId() const {
    return nodeId;
}

// Get port.
int TcpNetwork::getPort() const {
    return port;
}
