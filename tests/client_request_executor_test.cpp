#include "client/client_request_executor.h"
#include "client/client_network.h"
#include "client/client_serializer.h"

#include <iostream>
#include <string>
#include <thread>
#include <vector>

int passed = 0;
int failed = 0;

void check(bool condition, const std::string& message) {
    if (condition) {
        ++passed;
        std::cout << "[PASS] " << message << '\n';
    }
    else {
        ++failed;
        std::cout << "[FAIL] " << message << '\n';
    }
}

int main() {
    constexpr int TEST_PORT = 55121;

    ClientNetwork server(TEST_PORT);

    if (!server.start()) {
        std::cerr << "Could not start retry test server.\n";
        return 1;
    }

    ClientRequest originalRequest;
    originalRequest.requestId = 987654321;
    originalRequest.clientId = "0123456789abcdef0123456789abcdef";
    originalRequest.operation = ClientOperation::PUT;
    originalRequest.key = "retry_test_key";
    originalRequest.value = "retry_test_value";

    std::vector<char> firstRequestData;
    std::vector<char> secondRequestData;

    bool firstRequestReceived = false;
    bool secondRequestReceived = false;
    bool secondRequestMatched = false;
    bool responseSent = false;

    std::thread serverThread([&]() {
        SOCKET firstSocket = INVALID_SOCKET;

        firstRequestReceived = server.receiveMessage(
            firstRequestData,
            firstSocket
        );

        if (!firstRequestReceived) {
            return;
        }

        // Simulate a lost response by closing the first connection.
        closesocket(firstSocket);

        SOCKET secondSocket = INVALID_SOCKET;

        secondRequestReceived = server.receiveMessage(
            secondRequestData,
            secondSocket
        );

        if (!secondRequestReceived) {
            return;
        }

        secondRequestMatched =
            (firstRequestData == secondRequestData);

        ClientRequest retryRequest;

        if (!ClientMessageSerializer::deserializeRequest(
                secondRequestData,
                retryRequest)) {
            closesocket(secondSocket);
            return;
        }

        if (retryRequest.requestId != originalRequest.requestId ||
            retryRequest.clientId != originalRequest.clientId ||
            retryRequest.operation != originalRequest.operation ||
            retryRequest.key != originalRequest.key ||
            retryRequest.value != originalRequest.value) {
            closesocket(secondSocket);
            return;
        }

        ClientResponse response;
        response.requestId = retryRequest.requestId;
        response.status = ClientStatus::SUCCESS;
        response.message = "Retry completed successfully.";

        std::vector<char> responseData;

        if (!ClientMessageSerializer::serializeResponse(
                response,
                responseData)) {
            closesocket(secondSocket);
            return;
        }

        responseSent = server.sendResponse(
            secondSocket,
            responseData
        );
    });

    ClientExecutionResult result =
        ClientRequestExecutor::execute(
            originalRequest,
            "127.0.0.1",
            TEST_PORT
        );

    serverThread.join();
    server.stop();

    check(firstRequestReceived,
          "Server received the original request.");

    check(secondRequestReceived,
          "Client retried after the first connection closed.");

    check(secondRequestMatched,
          "Retry sent byte-for-byte identical request data.");

    check(responseSent,
          "Server sent the successful retry response.");

    check(result.success,
          "Executor completed successfully after retry.");

    check(result.response.status == ClientStatus::SUCCESS,
          "Executor received SUCCESS response.");

    check(result.response.requestId == originalRequest.requestId,
          "Response request ID matches the original request.");

    // Verify retries stop after the configured maximum.
    ClientExecutionResult exhaustedResult =
        ClientRequestExecutor::execute(
            originalRequest,
            "127.0.0.1",
            55122
        );

    check(!exhaustedResult.success,
          "Executor reports failure when the server is unreachable.");

    check(
        exhaustedResult.error.find("after 4 attempts") !=
            std::string::npos,
        "Executor stops after exactly four connection attempts."
    );
    std::cout << "\n===== Client Request Executor Tests =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
