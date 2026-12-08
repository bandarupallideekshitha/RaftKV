
#ifndef TCP_NETWORK_H
#define TCP_NETWORK_H

#include <cstdint>
#include <string>
#include <vector>

#include <winsock2.h>
#include <ws2tcpip.h>

#ifdef DELETE
#undef DELETE
#endif

#include "network/message_serializer.h"
#include "network/raft_message.h"

class TcpNetwork {
private:
    SOCKET serverSocket;
    int nodeId;
    int port;
    bool running;

public:
    TcpNetwork(int id, int listeningPort);
    ~TcpNetwork();

    TcpNetwork(const TcpNetwork&) = delete;
    TcpNetwork& operator=(const TcpNetwork&) = delete;

    bool start();
    void stop();
    bool isRunning() const;

    bool sendMessage(
        const std::string& host,
        int destinationPort,
        const std::vector<char>& message
    );

    // Existing blocking receive function.
    bool receiveMessage(std::vector<char>& message);

    // New receive function with a timeout.
    bool receiveMessage(
        std::vector<char>& message,
        int timeoutMilliseconds
    );

    bool sendMessage(
        const std::string& host,
        int destinationPort,
        const RequestVoteMessage& message
    );

    bool sendMessage(
        const std::string& host,
        int destinationPort,
        const RequestVoteResponseMessage& message
    );

    bool sendMessage(
        const std::string& host,
        int destinationPort,
        const AppendEntriesMessage& message
    );

    bool sendMessage(
        const std::string& host,
        int destinationPort,
        const AppendEntriesResponseMessage& message
    );

    bool receiveMessage(RequestVoteMessage& message);
    bool receiveMessage(RequestVoteResponseMessage& message);
    bool receiveMessage(AppendEntriesMessage& message);
    bool receiveMessage(AppendEntriesResponseMessage& message);

    bool sendMessage(
        const std::string& host,
        int destinationPort,
        const InstallSnapshotMessage& message
    );

    bool sendMessage(
        const std::string& host,
        int destinationPort,
        const InstallSnapshotResponseMessage& message
    );

    bool receiveMessage(InstallSnapshotMessage& message);
    bool receiveMessage(InstallSnapshotResponseMessage& message);
    int getNodeId() const;
    int getPort() const;
};

#endif
