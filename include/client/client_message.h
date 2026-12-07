#ifndef CLIENT_MESSAGE_H
#define CLIENT_MESSAGE_H

#include <cstdint>
#include <string>

// Operations supported by RaftKV clients.
enum class ClientOperation : std::uint8_t {
    PUT = 1,
    GET = 2,
    REMOVE = 3
};

// Results returned to clients.
enum class ClientStatus : std::uint8_t {
    SUCCESS = 1,
    NOT_LEADER = 2,
    NOT_FOUND = 3,
    INVALID_REQUEST = 4,
    INTERNAL_ERROR = 5,
    TIMEOUT = 6
};

// Request sent from a client to a RaftKV node.
struct ClientRequest {
    std::uint64_t requestId = 0;
    ClientOperation operation = ClientOperation::GET;
    std::string key;
    std::string value;

    // Stable identity used to recognize repeated client requests.
    std::string clientId;
};

// Response sent from a RaftKV node to a client.
struct ClientResponse {
    std::uint64_t requestId = 0;
    ClientStatus status = ClientStatus::INTERNAL_ERROR;

    int leaderId = -1;
    std::string leaderHost;
    std::uint16_t leaderPort = 0;

    std::string value;
    std::string message;
};

#endif
