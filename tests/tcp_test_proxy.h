#pragma once

#include <winsock2.h>
#include <ws2tcpip.h>

#include <atomic>
#include <string>
#include <thread>

class TcpTestProxy {
public:
    TcpTestProxy(int listenPort, int targetPort)
        : listenPort(listenPort),
          targetPort(targetPort),
          running(false),
          enabled(true),
          serverSocket(INVALID_SOCKET) {
    }

    TcpTestProxy(const TcpTestProxy&) = delete;
    TcpTestProxy& operator=(const TcpTestProxy&) = delete;

    ~TcpTestProxy() {
        stop();
    }

    bool start() {
        if (running.load()) {
            return true;
        }

        serverSocket = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);

        if (serverSocket == INVALID_SOCKET) {
            return false;
        }

        BOOL reuseAddress = TRUE;

        setsockopt(
            serverSocket,
            SOL_SOCKET,
            SO_REUSEADDR,
            reinterpret_cast<const char*>(&reuseAddress),
            sizeof(reuseAddress)
        );

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(static_cast<u_short>(listenPort));

        if (InetPtonA(AF_INET, "127.0.0.1", &address.sin_addr) != 1 ||
            bind(
                serverSocket,
                reinterpret_cast<sockaddr*>(&address),
                sizeof(address)
            ) == SOCKET_ERROR ||
            listen(serverSocket, SOMAXCONN) == SOCKET_ERROR) {

            closesocket(serverSocket);
            serverSocket = INVALID_SOCKET;
            return false;
        }

        enabled.store(true);
        running.store(true);

        worker = std::thread([this]() {
            acceptLoop();
        });

        return true;
    }

    void setEnabled(bool value) {
        enabled.store(value);
    }

    bool isEnabled() const {
        return enabled.load();
    }

    void stop() {
        running.store(false);

        if (worker.joinable()) {
            worker.join();
        }

        if (serverSocket != INVALID_SOCKET) {
            closesocket(serverSocket);
            serverSocket = INVALID_SOCKET;
        }
    }

private:
    static bool sendAll(SOCKET socket, const char* data, int length) {
        int sent = 0;

        while (sent < length) {
            int result = send(
                socket,
                data + sent,
                length - sent,
                0
            );

            if (result <= 0) {
                return false;
            }

            sent += result;
        }

        return true;
    }

    void closeSocket(SOCKET& socket) {
        if (socket != INVALID_SOCKET) {
            shutdown(socket, SD_BOTH);
            closesocket(socket);
            socket = INVALID_SOCKET;
        }
    }

    void forwardConnection(SOCKET incomingSocket) {
        if (!enabled.load()) {
            closeSocket(incomingSocket);
            return;
        }

        SOCKET outgoingSocket = socket(
            AF_INET,
            SOCK_STREAM,
            IPPROTO_TCP
        );

        if (outgoingSocket == INVALID_SOCKET) {
            closeSocket(incomingSocket);
            return;
        }

        sockaddr_in destination{};
        destination.sin_family = AF_INET;
        destination.sin_port =
            htons(static_cast<u_short>(targetPort));

        InetPtonA(
            AF_INET,
            "127.0.0.1",
            &destination.sin_addr
        );

        if (connect(
                outgoingSocket,
                reinterpret_cast<sockaddr*>(&destination),
                sizeof(destination)
            ) == SOCKET_ERROR) {

            closeSocket(outgoingSocket);
            closeSocket(incomingSocket);
            return;
        }

        DWORD receiveTimeout = 200;

        setsockopt(
            incomingSocket,
            SOL_SOCKET,
            SO_RCVTIMEO,
            reinterpret_cast<const char*>(&receiveTimeout),
            sizeof(receiveTimeout)
        );

        char buffer[8192];

        while (running.load() && enabled.load()) {
            int received = recv(
                incomingSocket,
                buffer,
                sizeof(buffer),
                0
            );

            if (received <= 0) {
                break;
            }

            if (!sendAll(outgoingSocket, buffer, received)) {
                break;
            }
        }

        shutdown(outgoingSocket, SD_SEND);

        closeSocket(outgoingSocket);
        closeSocket(incomingSocket);
    }

    void acceptLoop() {
        while (running.load()) {
            fd_set readSet;
            FD_ZERO(&readSet);
            FD_SET(serverSocket, &readSet);

            timeval timeout{};
            timeout.tv_sec = 0;
            timeout.tv_usec = 100000;

            int ready = select(
                0,
                &readSet,
                nullptr,
                nullptr,
                &timeout
            );

            if (!running.load()) {
                break;
            }

            if (ready <= 0) {
                continue;
            }

            SOCKET incomingSocket = accept(
                serverSocket,
                nullptr,
                nullptr
            );

            if (incomingSocket == INVALID_SOCKET) {
                continue;
            }

            forwardConnection(incomingSocket);
        }
    }

    int listenPort;
    int targetPort;

    std::atomic<bool> running;
    std::atomic<bool> enabled;

    SOCKET serverSocket;
    std::thread worker;
};