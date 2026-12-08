#ifndef CLIENT_REQUEST_EXECUTOR_H
#define CLIENT_REQUEST_EXECUTOR_H

#include "client/client_message.h"

#include <string>

struct ClientExecutionResult {
    bool success = false;
    ClientResponse response;
    std::string error;
};

class ClientRequestExecutor {
public:
    static ClientExecutionResult execute(
        const ClientRequest& request,
        const std::string& initialHost,
        int initialPort
    );

private:
    static constexpr int MAX_REDIRECTS = 4;
    static constexpr int MAX_NETWORK_RETRIES = 3;
    static constexpr int RETRY_DELAY_MS = 250;
};

#endif
