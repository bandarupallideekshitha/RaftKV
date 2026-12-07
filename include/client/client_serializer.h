#ifndef CLIENT_SERIALIZER_H
#define CLIENT_SERIALIZER_H

#include "client/client_message.h"

#include <vector>

class ClientMessageSerializer {
public:
    static bool serializeRequest(
        const ClientRequest& request,
        std::vector<char>& output
    );

    static bool deserializeRequest(
        const std::vector<char>& input,
        ClientRequest& request
    );

    static bool serializeResponse(
        const ClientResponse& response,
        std::vector<char>& output
    );

    static bool deserializeResponse(
        const std::vector<char>& input,
        ClientResponse& response
    );
};

#endif
