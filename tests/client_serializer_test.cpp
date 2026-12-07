#include "client/client_serializer.h"

#include <iostream>
#include <string>
#include <vector>

int passed = 0;
int failed = 0;

void check(bool condition, const std::string& description) {
    if (condition) {
        std::cout << "[PASS] " << description << '\n';
        passed++;
    } else {
        std::cout << "[FAIL] " << description << '\n';
        failed++;
    }
}

int main() {
    std::cout << "===== RaftKV Client Serializer Tests =====\n\n";

    std::vector<char> bytes;

    ClientRequest putRequest{
        1001, ClientOperation::PUT, "username", "Deekshitha", "client-test"
    };

    check(
        ClientMessageSerializer::serializeRequest(putRequest, bytes),
        "Serialize PUT request"
    );

    ClientRequest decodedRequest;

    check(
        ClientMessageSerializer::deserializeRequest(bytes, decodedRequest),
        "Deserialize PUT request"
    );

    check(
        decodedRequest.requestId == 1001 &&
        decodedRequest.operation == ClientOperation::PUT &&
        decodedRequest.key == "username" &&
        decodedRequest.value == "Deekshitha" &&
        decodedRequest.clientId == "client-test",
        "PUT request fields match"
    );

    ClientRequest getRequest{
        1002, ClientOperation::GET, "username", "", "client-test"
    };

    check(
        ClientMessageSerializer::serializeRequest(getRequest, bytes) &&
        ClientMessageSerializer::deserializeRequest(bytes, decodedRequest) &&
        decodedRequest.operation == ClientOperation::GET &&
        decodedRequest.key == "username",
        "GET request round trip"
    );

    ClientRequest deleteRequest{
        1003, ClientOperation::REMOVE, "username", "", "client-test"
    };

    check(
        ClientMessageSerializer::serializeRequest(deleteRequest, bytes) &&
        ClientMessageSerializer::deserializeRequest(bytes, decodedRequest) &&
        decodedRequest.operation == ClientOperation::REMOVE,
        "DELETE request round trip"
    );

    ClientResponse successResponse;
    successResponse.requestId = 1001;
    successResponse.status = ClientStatus::SUCCESS;
    successResponse.leaderId = 1;
    successResponse.leaderHost = "127.0.0.1";
    successResponse.leaderPort = 6001;
    successResponse.message = "Write committed";

    check(
        ClientMessageSerializer::serializeResponse(successResponse, bytes),
        "Serialize success response"
    );

    ClientResponse decodedResponse;

    check(
        ClientMessageSerializer::deserializeResponse(bytes, decodedResponse),
        "Deserialize success response"
    );

    check(
        decodedResponse.requestId == 1001 &&
        decodedResponse.status == ClientStatus::SUCCESS &&
        decodedResponse.leaderId == 1 &&
        decodedResponse.leaderHost == "127.0.0.1" &&
        decodedResponse.leaderPort == 6001 &&
        decodedResponse.message == "Write committed",
        "Success response fields match"
    );

    ClientResponse getResponse;
    getResponse.requestId = 1002;
    getResponse.status = ClientStatus::SUCCESS;
    getResponse.value = "Deekshitha";

    check(
        ClientMessageSerializer::serializeResponse(getResponse, bytes) &&
        ClientMessageSerializer::deserializeResponse(bytes, decodedResponse) &&
        decodedResponse.value == "Deekshitha",
        "GET response preserves returned value"
    );

    ClientResponse redirectResponse;
    redirectResponse.requestId = 1004;
    redirectResponse.status = ClientStatus::NOT_LEADER;
    redirectResponse.leaderId = 2;
    redirectResponse.leaderHost = "127.0.0.1";
    redirectResponse.leaderPort = 6002;

    check(
        ClientMessageSerializer::serializeResponse(redirectResponse, bytes) &&
        ClientMessageSerializer::deserializeResponse(bytes, decodedResponse) &&
        decodedResponse.status == ClientStatus::NOT_LEADER &&
        decodedResponse.leaderId == 2 &&
        decodedResponse.leaderPort == 6002,
        "Leader redirect response round trip"
    );

    ClientRequest invalidRequest{
        0, ClientOperation::PUT, "key", "value", "client-test"
    };

    check(
        !ClientMessageSerializer::serializeRequest(invalidRequest, bytes),
        "Reject request with zero request ID"
    );

    invalidRequest = {
        1005, ClientOperation::PUT, "", "value", "client-test"
    };

    check(
        !ClientMessageSerializer::serializeRequest(invalidRequest, bytes),
        "Reject request with empty key"
    );

    invalidRequest = {
        1006, ClientOperation::GET, "key", "unexpected", "client-test"
    };

    check(
        !ClientMessageSerializer::serializeRequest(invalidRequest, bytes),
        "Reject GET request containing a value"
    );

    ClientRequest validRequest{
        1007, ClientOperation::GET, "key", "", "client-test"
    };

    ClientRequest emptyClientIdRequest{
        1008, ClientOperation::GET, "key", "", ""
    };

    check(
        !ClientMessageSerializer::serializeRequest(emptyClientIdRequest, bytes),
        "Reject request with empty client ID"
    );

    ClientMessageSerializer::serializeRequest(validRequest, bytes);
    bytes.pop_back();

    check(
        !ClientMessageSerializer::deserializeRequest(bytes, decodedRequest),
        "Reject truncated request"
    );


    ClientMessageSerializer::serializeRequest(validRequest, bytes);
    bytes.push_back(0);

    check(
        !ClientMessageSerializer::deserializeRequest(bytes, decodedRequest),
        "Reject request with trailing bytes"
    );

    ClientResponse invalidResponse;
    invalidResponse.requestId = 0;

    check(
        !ClientMessageSerializer::serializeResponse(invalidResponse, bytes),
        "Reject response with zero request ID"
    );

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
