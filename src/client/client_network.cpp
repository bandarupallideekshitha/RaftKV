#include "client/client_network.h"

#include <stdexcept>
#include <limits>
#include <chrono>

namespace {

constexpr int CONNECT_TIMEOUT_MS = 1000;
constexpr int SEND_TIMEOUT_MS = 1000;

constexpr std::uint32_t MAX_MESSAGE_SIZE =
    10 * 1024 * 1024;

// Sends all bytes, handling partial TCP sends.
bool sendAll(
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

// Receives all bytes before one absolute deadline.
bool receiveAllWithTimeout(
    SOCKET socketHandle,
    char* data,
    int length,
    const std::chrono::steady_clock::time_point& deadline
) {
    int totalReceived = 0;

    while (totalReceived < length) {
        auto remaining =
            std::chrono::duration_cast<std::chrono::microseconds>(
                deadline - std::chrono::steady_clock::now()
            ).count();

        if (remaining <= 0) {
            return false;
        }

        fd_set readSet;
        FD_ZERO(&readSet);
        FD_SET(socketHandle, &readSet);

        timeval timeout{};
        timeout.tv_sec = static_cast<long>(remaining / 1000000);
        timeout.tv_usec = static_cast<long>(remaining % 1000000);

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

// Sends a length-prefixed message.
bool sendFramedMessage(
    SOCKET socketHandle,
    const std::vector<char>& message
) {
    if (message.empty() ||
        message.size() > MAX_MESSAGE_SIZE ||
        message.size() >
            static_cast<std::size_t>(
                std::numeric_limits<int>::max()
            )) {
        return false;
    }

    std::uint32_t networkLength = htonl(
        static_cast<std::uint32_t>(message.size())
    );

    if (!sendAll(
            socketHandle,
            reinterpret_cast<const char*>(&networkLength),
            sizeof(networkLength)
        )) {
        return false;
    }

    return sendAll(
        socketHandle,
        message.data(),
        static_cast<int>(message.size())
    );
}

// Receives a length-prefixed message.
bool receiveFramedMessage(
    SOCKET socketHandle,
    std::vector<char>& message,
    int timeoutMilliseconds
) {
    message.clear();

    const auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(timeoutMilliseconds);

    std::uint32_t networkLength = 0;

    if (!receiveAllWithTimeout(
            socketHandle,
            reinterpret_cast<char*>(&networkLength),
            sizeof(networkLength),
            deadline
        )) {
        return false;
    }

    std::uint32_t messageLength = ntohl(networkLength);

    if (messageLength == 0 ||
        messageLength > MAX_MESSAGE_SIZE) {
        return false;
    }

    message.resize(messageLength);

    if (!receiveAllWithTimeout(
            socketHandle,
            message.data(),
            static_cast<int>(messageLength),
            deadline
        )) {
        message.clear();
        return false;
    }

    return true;
}

// Connects using a bounded connection timeout.
bool connectWithTimeout(
    SOCKET socketHandle,
    sockaddr_in& destination
) {
    u_long nonBlocking = 1;

    if (ioctlsocket(
            socketHandle,
            FIONBIO,
            &nonBlocking
        ) == SOCKET_ERROR) {
        return false;
    }

    int result = connect(
        socketHandle,
        reinterpret_cast<sockaddr*>(&destination),
        sizeof(destination)
    );

    if (result == SOCKET_ERROR) {
        int error = WSAGetLastError();

        if (error != WSAEWOULDBLOCK &&
            error != WSAEINPROGRESS) {
            return false;
        }

        fd_set writeSet;
        FD_ZERO(&writeSet);
        FD_SET(socketHandle, &writeSet);

        timeval timeout{};
        timeout.tv_sec = CONNECT_TIMEOUT_MS / 1000;
        timeout.tv_usec =
            (CONNECT_TIMEOUT_MS % 1000) * 1000;

        result = select(
            0,
            nullptr,
            &writeSet,
            nullptr,
            &timeout
        );

        if (result <= 0) {
            return false;
        }

        int socketError = 0;
        int errorLength = sizeof(socketError);

        if (getsockopt(
                socketHandle,
                SOL_SOCKET,
                SO_ERROR,
                reinterpret_cast<char*>(&socketError),
                &errorLength
            ) == SOCKET_ERROR ||
            socketError != 0) {
            return false;
        }
    }

    nonBlocking = 0;

    return ioctlsocket(
        socketHandle,
        FIONBIO,
        &nonBlocking
    ) != SOCKET_ERROR;
}

} // namespace

ClientNetwork::ClientNetwork(int listeningPort)
    : serverSocket(INVALID_SOCKET),
      port(listeningPort),
      running(false) {

    if (listeningPort <= 0 || listeningPort > 65535) {
        throw std::invalid_argument(
            "Invalid client TCP port."
        );
    }

    WSADATA data{};

    int result = WSAStartup(MAKEWORD(2, 2), &data);

    if (result != 0) {
        throw std::runtime_error(
            "Client network Winsock initialization failed."
        );
    }
}

ClientNetwork::~ClientNetwork() {
    stop();
    WSACleanup();
}

bool ClientNetwork::start() {
    std::lock_guard<std::mutex> lock(socketMutex);

    if (running.load()) {
        return true;
    }

    SOCKET newSocket = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    if (newSocket == INVALID_SOCKET) {
        return false;
    }

    BOOL reuseAddress = TRUE;

    setsockopt(
        newSocket,
        SOL_SOCKET,
        SO_REUSEADDR,
        reinterpret_cast<const char*>(&reuseAddress),
        sizeof(reuseAddress)
    );

    sockaddr_in serverAddress{};

    serverAddress.sin_family = AF_INET;
    serverAddress.sin_addr.s_addr = htonl(INADDR_ANY);
    serverAddress.sin_port = htons(
        static_cast<u_short>(port)
    );

    if (bind(
            newSocket,
            reinterpret_cast<sockaddr*>(&serverAddress),
            sizeof(serverAddress)
        ) == SOCKET_ERROR) {
        closesocket(newSocket);
        return false;
    }

    if (listen(newSocket, SOMAXCONN) == SOCKET_ERROR) {
        closesocket(newSocket);
        return false;
    }

    serverSocket = newSocket;
    running.store(true);

    return true;
}

void ClientNetwork::stop() {
    std::lock_guard<std::mutex> lock(socketMutex);

    running.store(false);

    if (serverSocket != INVALID_SOCKET) {
        closesocket(serverSocket);
        serverSocket = INVALID_SOCKET;
    }
}
bool ClientNetwork::isRunning() const {
    return running.load();
}

bool ClientNetwork::receiveMessage(
    std::vector<char>& message,
    SOCKET& clientSocket
) {
    std::lock_guard<std::mutex> lock(socketMutex);

    message.clear();
    clientSocket = INVALID_SOCKET;

    if (!running.load() ||
        serverSocket == INVALID_SOCKET) {
        return false;
    }

    SOCKET listeningSocket = serverSocket;

    fd_set readSet;
    FD_ZERO(&readSet);
    FD_SET(listeningSocket, &readSet);

    timeval timeout{};
    timeout.tv_sec = RECEIVE_TIMEOUT_MS / 1000;
    timeout.tv_usec =
        (RECEIVE_TIMEOUT_MS % 1000) * 1000;

    int ready = select(
        0,
        &readSet,
        nullptr,
        nullptr,
        &timeout
    );

    if (ready <= 0 || !running.load()) {
        return false;
    }

    SOCKET acceptedSocket = accept(
        listeningSocket,
        nullptr,
        nullptr
    );

    if (acceptedSocket == INVALID_SOCKET) {
        return false;
    }

    if (!receiveFramedMessage(
            acceptedSocket,
            message,
            RECEIVE_TIMEOUT_MS
        )) {
        closesocket(acceptedSocket);
        message.clear();
        return false;
    }

    clientSocket = acceptedSocket;

    return true;
}
bool ClientNetwork::sendResponse(
    SOCKET clientSocket,
    const std::vector<char>& message
) {
    if (clientSocket == INVALID_SOCKET) {
        return false;
    }

    DWORD timeout = SEND_TIMEOUT_MS;

    setsockopt(
        clientSocket,
        SOL_SOCKET,
        SO_SNDTIMEO,
        reinterpret_cast<const char*>(&timeout),
        sizeof(timeout)
    );

    bool success = sendFramedMessage(
        clientSocket,
        message
    );

    shutdown(clientSocket, SD_BOTH);
    closesocket(clientSocket);

    return success;
}

bool ClientNetwork::exchangeMessage(
    const std::string& host,
    int destinationPort,
    const std::vector<char>& request,
    std::vector<char>& response
) {
    response.clear();

    if (destinationPort <= 0 ||
        destinationPort > 65535 ||
        request.empty() ||
        request.size() > MAX_MESSAGE_SIZE ||
        request.size() >
            static_cast<std::size_t>(
                std::numeric_limits<int>::max()
            )) {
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

    if (!connectWithTimeout(
            clientSocket,
            destination
        )) {
        closesocket(clientSocket);
        return false;
    }

    DWORD sendTimeout = SEND_TIMEOUT_MS;

    setsockopt(
        clientSocket,
        SOL_SOCKET,
        SO_SNDTIMEO,
        reinterpret_cast<const char*>(&sendTimeout),
        sizeof(sendTimeout)
    );

    bool success = sendFramedMessage(
        clientSocket,
        request
    );

    if (success) {
        success = receiveFramedMessage(
            clientSocket,
            response,
            RECEIVE_TIMEOUT_MS
        );
    }

    shutdown(clientSocket, SD_BOTH);
    closesocket(clientSocket);

    if (!success) {
        response.clear();
    }

    return success;
}

int ClientNetwork::getPort() const {
    return port;
}
