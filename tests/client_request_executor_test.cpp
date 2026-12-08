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

        // Verify automatic redirection to the known Raft leader.
    constexpr int REDIRECT_PORT = 55123;
    constexpr int LEADER_PORT = 55124;

    ClientNetwork redirectServer(REDIRECT_PORT);
    ClientNetwork leaderServer(LEADER_PORT);

    bool redirectServersStarted =
        redirectServer.start() && leaderServer.start();

    check(
        redirectServersStarted,
        "Both redirect test servers started."
    );

    if (redirectServersStarted) {
        std::vector<char> expectedRequestData;

        bool requestSerialized =
            ClientMessageSerializer::serializeRequest(
                originalRequest,
                expectedRequestData
            );

        bool redirectRequestReceived = false;
        bool redirectRequestMatched = false;
        bool redirectResponseSent = false;

        bool leaderRequestReceived = false;
        bool leaderRequestMatched = false;
        bool leaderResponseSent = false;

        std::thread redirectThread([&]() {
            SOCKET clientSocket = INVALID_SOCKET;
            std::vector<char> receivedData;

            redirectRequestReceived =
                redirectServer.receiveMessage(
                    receivedData,
                    clientSocket
                );

            if (!redirectRequestReceived) {
                return;
            }

            redirectRequestMatched =
                receivedData == expectedRequestData;

            ClientRequest receivedRequest;

            if (!ClientMessageSerializer::deserializeRequest(
                    receivedData,
                    receivedRequest)) {
                closesocket(clientSocket);
                return;
            }

            ClientResponse response;
            response.requestId = receivedRequest.requestId;
            response.status = ClientStatus::NOT_LEADER;
            response.leaderId = 2;
            response.leaderHost = "127.0.0.1";
            response.leaderPort = LEADER_PORT;
            response.message = "Redirecting to the current leader.";

            std::vector<char> responseData;

            if (!ClientMessageSerializer::serializeResponse(
                    response,
                    responseData)) {
                closesocket(clientSocket);
                return;
            }

            redirectResponseSent =
                redirectServer.sendResponse(
                    clientSocket,
                    responseData
                );
        });

        std::thread leaderThread([&]() {
            SOCKET clientSocket = INVALID_SOCKET;
            std::vector<char> receivedData;

            leaderRequestReceived =
                leaderServer.receiveMessage(
                    receivedData,
                    clientSocket
                );

            if (!leaderRequestReceived) {
                return;
            }

            leaderRequestMatched =
                receivedData == expectedRequestData;

            ClientRequest receivedRequest;

            if (!ClientMessageSerializer::deserializeRequest(
                    receivedData,
                    receivedRequest)) {
                closesocket(clientSocket);
                return;
            }

            ClientResponse response;
            response.requestId = receivedRequest.requestId;
            response.status = ClientStatus::SUCCESS;
            response.leaderId = 2;
            response.message = "Leader accepted the request.";

            std::vector<char> responseData;

            if (!ClientMessageSerializer::serializeResponse(
                    response,
                    responseData)) {
                closesocket(clientSocket);
                return;
            }

            leaderResponseSent =
                leaderServer.sendResponse(
                    clientSocket,
                    responseData
                );
        });

        ClientExecutionResult redirectResult;

        if (requestSerialized) {
            redirectResult = ClientRequestExecutor::execute(
                originalRequest,
                "127.0.0.1",
                REDIRECT_PORT
            );
        }

        redirectThread.join();
        leaderThread.join();

        redirectServer.stop();
        leaderServer.stop();

        check(
            requestSerialized,
            "Original request serialized for redirect test."
        );

        check(
            redirectRequestReceived,
            "Initial server received the client request."
        );

        check(
            redirectRequestMatched,
            "Initial server received the original request unchanged."
        );

        check(
            redirectResponseSent,
            "Initial server sent a NOT_LEADER redirect."
        );

        check(
            leaderRequestReceived,
            "Client contacted the redirected leader."
        );

        check(
            leaderRequestMatched,
            "Redirected request retained identical serialized bytes."
        );

        check(
            leaderResponseSent,
            "New leader sent a SUCCESS response."
        );

        check(
            redirectResult.success &&
            redirectResult.response.status == ClientStatus::SUCCESS,
            "Executor completed successfully after leader redirection."
        );
    }
    else {
        redirectServer.stop();
        leaderServer.stop();
    }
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
