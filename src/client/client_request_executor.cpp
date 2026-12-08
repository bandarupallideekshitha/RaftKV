#include "client/client_request_executor.h"

#include "client/client_network.h"
#include "client/client_serializer.h"

#include <chrono>
#include <thread>
#include <utility>
#include <vector>

ClientExecutionResult ClientRequestExecutor::execute(
    const ClientRequest& request,
    const std::string& initialHost,
    int initialPort
) {
    ClientExecutionResult result;

    if (initialHost.empty() || initialPort <= 0 || initialPort > 65535) {
        result.error = "Invalid initial server address.";
        return result;
    }

    std::vector<char> requestData;

    if (!ClientMessageSerializer::serializeRequest(
            request, requestData)) {
        result.error = "Request serialization failed.";
        return result;
    }

    ClientNetwork network(initialPort);

    std::string host = initialHost;
    int port = initialPort;

    int redirects = 0;
    int networkRetries = 0;
    int unknownLeaderRetries = 0;

    while (true) {
        std::vector<char> responseData;

        if (!network.exchangeMessage(
                host, port, requestData, responseData)) {

            if (networkRetries >= MAX_NETWORK_RETRIES) {
                result.error =
                    "TCP request failed after " +
                    std::to_string(networkRetries + 1) +
                    " attempts. The operation outcome may be unknown.";
                return result;
            }

            ++networkRetries;

            std::this_thread::sleep_for(
                std::chrono::milliseconds(RETRY_DELAY_MS)
            );

            continue;
        }

        networkRetries = 0;

        ClientResponse response;

        if (!ClientMessageSerializer::deserializeResponse(
                responseData, response)) {
            result.error = "Invalid server response.";
            return result;
        }

        if (response.requestId != request.requestId) {
            result.error = "Response request ID mismatch.";
            return result;
        }

        if (response.status == ClientStatus::NOT_LEADER) {
            if (response.leaderHost.empty() ||
                response.leaderPort == 0) {

                if (unknownLeaderRetries >= MAX_NETWORK_RETRIES) {
                    result.error =
                        "Leader is still unknown after " +
                        std::to_string(unknownLeaderRetries + 1) +
                        " attempts. Please try again later.";
                    return result;
                }

                ++unknownLeaderRetries;

                std::this_thread::sleep_for(
                    std::chrono::milliseconds(RETRY_DELAY_MS)
                );

                continue;
            }

            if (++redirects > MAX_REDIRECTS) {
                result.error = "Too many leader redirects.";
                return result;
            }

            host = response.leaderHost;
            port = response.leaderPort;

            networkRetries = 0;
            unknownLeaderRetries = 0;

            continue;
        }

        result.success = true;
        result.response = std::move(response);
        return result;
    }
}
