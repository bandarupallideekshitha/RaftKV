#ifndef NOMINMAX
#define NOMINMAX
#endif

#include <winsock2.h>
#include <windows.h>

#ifdef DELETE
#undef DELETE
#endif

#include "client/client_request_executor.h"
#include "storage/raft_storage.h"

#include <array>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

constexpr int BASE_PORT = 59321;
constexpr int NODE_COUNT = 3;
constexpr int CLIENT_PORT_OFFSET = 1000;

constexpr std::uint64_t FIRST_REQUEST_ID = 10001;
constexpr std::uint64_t SECOND_REQUEST_ID = 10002;

constexpr const char* CLIENT_ID =
    "raftkv-windows-process-crash-test";

using Clock = std::chrono::steady_clock;

struct ChildProcess {
    PROCESS_INFORMATION info{};
    bool started = false;
};

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void stopChild(ChildProcess& child) {
    if (!child.started) {
        return;
    }

    DWORD exitCode = 0;

    if (GetExitCodeProcess(child.info.hProcess, &exitCode) &&
        exitCode == STILL_ACTIVE) {

        TerminateProcess(child.info.hProcess, 99);
    }

    WaitForSingleObject(child.info.hProcess, 5000);

    CloseHandle(child.info.hThread);
    CloseHandle(child.info.hProcess);

    child.info = {};
    child.started = false;
}

std::filesystem::path getTestServerExecutable() {
    std::vector<wchar_t> buffer(32768);

    DWORD length = GetModuleFileNameW(
        nullptr,
        buffer.data(),
        static_cast<DWORD>(buffer.size())
    );

    require(
        length > 0 && length < buffer.size(),
        "Could not determine test executable path."
    );

    std::filesystem::path testExecutable(
        std::wstring(buffer.data(), length)
    );

    std::filesystem::path serverExecutable =
        testExecutable.parent_path() /
        L"raft_process_server.exe";

    require(
        std::filesystem::exists(serverExecutable),
        "raft_process_server.exe was not found beside the test executable."
    );

    return serverExecutable;
}

void startChild(
    ChildProcess& child,
    const std::filesystem::path& executable,
    const std::filesystem::path& workingDirectory,
    const std::filesystem::path& persistenceFile,
    int nodeId
) {
    require(!child.started, "Child process is already running.");

    const std::wstring command =
        L"\"" + executable.wstring() + L"\" " +
        std::to_wstring(nodeId) + L" " +
        std::to_wstring(BASE_PORT) + L" \"" +
        persistenceFile.wstring() + L"\"";

    std::vector<wchar_t> commandBuffer(
        command.begin(),
        command.end()
    );

    commandBuffer.push_back(L'\0');

    STARTUPINFOW startup{};
    startup.cb = sizeof(startup);

    PROCESS_INFORMATION process{};

    BOOL created = CreateProcessW(
        executable.c_str(),
        commandBuffer.data(),
        nullptr,
        nullptr,
        FALSE,
        CREATE_NO_WINDOW,
        nullptr,
        workingDirectory.c_str(),
        &startup,
        &process
    );

    require(
        created != FALSE,
        "CreateProcessW failed for node " +
        std::to_string(nodeId) +
        ". Windows error: " +
        std::to_string(GetLastError())
    );

    child.info = process;
    child.started = true;

    std::cout
        << "Started node process " << nodeId
        << ", PID " << process.dwProcessId
        << std::endl;
}

ClientRequest makeRequest(
    std::uint64_t requestId,
    ClientOperation operation,
    const std::string& key,
    const std::string& value = ""
) {
    ClientRequest request;

    request.requestId = requestId;
    request.operation = operation;
    request.key = key;
    request.value = value;
    request.clientId = CLIENT_ID;

    return request;
}

ClientResponse waitForSuccessfulPut(
    const ClientRequest& request,
    int initialNodeId,
    std::chrono::seconds timeout
) {
    const auto deadline = Clock::now() + timeout;

    while (Clock::now() < deadline) {
        ClientExecutionResult result =
            ClientRequestExecutor::execute(
                request,
                "127.0.0.1",
                BASE_PORT + CLIENT_PORT_OFFSET +
                    initialNodeId - 1
            );

        if (result.success &&
            result.response.status == ClientStatus::SUCCESS) {

            return result.response;
        }

        if (result.success &&
            (result.response.status == ClientStatus::INVALID_REQUEST ||
             result.response.status == ClientStatus::INTERNAL_ERROR)) {

            throw std::runtime_error(
                "PUT returned a permanent error: " +
                result.response.message
            );
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(250)
        );
    }

    throw std::runtime_error(
        "PUT did not succeed before its deadline. " +
        request.key
    );
}

ClientResponse waitForSuccessfulGet(
    const ClientRequest& request,
    int initialNodeId,
    std::chrono::seconds timeout
) {
    const auto deadline = Clock::now() + timeout;

    while (Clock::now() < deadline) {
        ClientExecutionResult result =
            ClientRequestExecutor::execute(
                request,
                "127.0.0.1",
                BASE_PORT + CLIENT_PORT_OFFSET +
                    initialNodeId - 1
            );

        if (result.success &&
            result.response.status == ClientStatus::SUCCESS) {

            return result.response;
        }

        if (result.success &&
            result.response.status == ClientStatus::INVALID_REQUEST) {

            throw std::runtime_error(
                "GET returned an invalid request response."
            );
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(250)
        );
    }

    throw std::runtime_error(
        "GET did not succeed before its deadline. " +
        request.key
    );
}

bool hasExactlyOneCommittedRequest(
    const PersistentRaftState& state,
    std::uint64_t requestId
) {
    std::size_t matches = 0;

    for (const LogEntry& entry : state.logEntries) {
        if (entry.clientId == CLIENT_ID &&
            entry.requestId == requestId) {

            if (entry.index > state.commitIndex) {
                return false;
            }

            ++matches;
        }
    }

    return matches == 1;
}

bool allNodesRecoveredBothWrites(
    const std::array<std::filesystem::path, NODE_COUNT>& files
) {
    for (const auto& file : files) {
        PersistentRaftState state;
        RaftStorage storage(file.string());

        if (!storage.load(state)) {
            return false;
        }

        if (!hasExactlyOneCommittedRequest(
                state, FIRST_REQUEST_ID) ||
            !hasExactlyOneCommittedRequest(
                state, SECOND_REQUEST_ID)) {

            return false;
        }
    }

    return true;
}

void waitForAllNodesToRecover(
    const std::array<std::filesystem::path, NODE_COUNT>& files,
    std::chrono::seconds timeout
) {
    const auto deadline = Clock::now() + timeout;

    while (Clock::now() < deadline) {
        if (allNodesRecoveredBothWrites(files)) {
            return;
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(250)
        );
    }

    throw std::runtime_error(
        "Not all nodes recovered both committed requests."
    );
}

} // namespace

int main() {
    std::array<ChildProcess, NODE_COUNT> children{};

    std::filesystem::path dataDirectory;

    try {
        const auto uniqueSuffix =
            std::to_string(GetCurrentProcessId()) + "_" +
            std::to_string(
                Clock::now().time_since_epoch().count()
            );

        dataDirectory =
            std::filesystem::temp_directory_path() /
            ("RaftKV_ProcessCrashRecovery_" + uniqueSuffix);

        std::filesystem::create_directories(dataDirectory);

        const auto executable = getTestServerExecutable();

        std::array<std::filesystem::path, NODE_COUNT> stateFiles;

        for (int i = 0; i < NODE_COUNT; ++i) {
            const int nodeId = i + 1;

            stateFiles[i] =
                dataDirectory /
                ("node_" + std::to_string(nodeId) +
                 "_raft_data.txt");

            startChild(
                children[i],
                executable,
                dataDirectory,
                stateFiles[i],
                nodeId
            );
        }

        std::cout
            << "\n[1] Waiting for the initial cluster and committing a write..."
            << std::endl;

        ClientRequest firstPut = makeRequest(
            FIRST_REQUEST_ID,
            ClientOperation::PUT,
            "before_crash",
            "durable_value"
        );

        ClientResponse firstResponse =
            waitForSuccessfulPut(
                firstPut,
                1,
                std::chrono::seconds(25)
            );

        const int oldLeaderId = firstResponse.leaderId;

        require(
            oldLeaderId >= 1 && oldLeaderId <= NODE_COUNT,
            "The successful response did not identify a valid leader."
        );

        std::cout
            << "Initial write committed. Leader: "
            << oldLeaderId << std::endl;

        std::cout
            << "\n[2] Forcefully terminating the leader process..."
            << std::endl;

        stopChild(children[oldLeaderId - 1]);

        std::cout
            << "Leader process terminated." << std::endl;

        const int survivingNodeId =
            oldLeaderId == 1 ? 2 : 1;

        std::cout
            << "\n[3] Verifying that the surviving majority elects a leader "
            << "and commits another write..."
            << std::endl;

        ClientRequest secondPut = makeRequest(
            SECOND_REQUEST_ID,
            ClientOperation::PUT,
            "after_crash",
            "majority_write_value"
        );

        ClientResponse secondResponse =
            waitForSuccessfulPut(
                secondPut,
                survivingNodeId,
                std::chrono::seconds(30)
            );

        require(
            secondResponse.leaderId >= 1 &&
            secondResponse.leaderId <= NODE_COUNT &&
            secondResponse.leaderId != oldLeaderId,
            "The replacement leader was not a surviving node."
        );

        std::cout
            << "Replacement leader committed the second write. Leader: "
            << secondResponse.leaderId << std::endl;

        std::cout
            << "\n[4] Verifying reads through the surviving cluster..."
            << std::endl;

        ClientRequest firstGet = makeRequest(
            20001,
            ClientOperation::GET,
            "before_crash"
        );

        ClientResponse firstGetResponse =
            waitForSuccessfulGet(
                firstGet,
                survivingNodeId,
                std::chrono::seconds(15)
            );

        require(
            firstGetResponse.value == "durable_value",
            "The first committed value was not readable."
        );

        ClientRequest secondGet = makeRequest(
            20002,
            ClientOperation::GET,
            "after_crash"
        );

        ClientResponse secondGetResponse =
            waitForSuccessfulGet(
                secondGet,
                survivingNodeId,
                std::chrono::seconds(15)
            );

        require(
            secondGetResponse.value == "majority_write_value",
            "The second committed value was not readable."
        );

        std::cout
            << "Both committed values are readable." << std::endl;

        std::cout
            << "\n[5] Restarting the crashed process from its original "
            << "persistence file..."
            << std::endl;

        startChild(
            children[oldLeaderId - 1],
            executable,
            dataDirectory,
            stateFiles[oldLeaderId - 1],
            oldLeaderId
        );

        ClientRequest recoveredGet = makeRequest(
            20003,
            ClientOperation::GET,
            "after_crash"
        );

        ClientResponse recoveredResponse =
            waitForSuccessfulGet(
                recoveredGet,
                oldLeaderId,
                std::chrono::seconds(25)
            );

        require(
            recoveredResponse.value == "majority_write_value",
            "Restarted node could not read the recovered value."
        );

        std::cout
            << "Restarted node can access the committed value."
            << std::endl;

        std::cout
            << "\n[6] Checking persisted logs and commit indexes on all nodes..."
            << std::endl;

        waitForAllNodesToRecover(
            stateFiles,
            std::chrono::seconds(25)
        );

        for (int i = 0; i < NODE_COUNT; ++i) {
            PersistentRaftState state;
            RaftStorage storage(stateFiles[i].string());

            require(
                storage.load(state),
                "Could not load recovered state for node " +
                std::to_string(i + 1)
            );

            require(
                hasExactlyOneCommittedRequest(
                    state, FIRST_REQUEST_ID
                ),
                "First request is missing or duplicated on node " +
                std::to_string(i + 1)
            );

            require(
                hasExactlyOneCommittedRequest(
                    state, SECOND_REQUEST_ID
                ),
                "Second request is missing or duplicated on node " +
                std::to_string(i + 1)
            );

            std::cout
                << "Node " << i + 1
                << ": term=" << state.currentTerm
                << ", commitIndex=" << state.commitIndex
                << ", logEntries=" << state.logEntries.size()
                << std::endl;
        }

        std::cout
            << "\nPASS: Independent Windows process crash/restart recovery."
            << std::endl;

        for (auto& child : children) {
            stopChild(child);
        }

        std::error_code cleanupError;
        std::filesystem::remove_all(
            dataDirectory,
            cleanupError
        );

        return 0;
    }
    catch (const std::exception& error) {
        std::cerr
            << "\nFAIL: " << error.what()
            << std::endl;

        for (auto& child : children) {
            stopChild(child);
        }

        if (!dataDirectory.empty()) {
            std::error_code cleanupError;

            std::filesystem::remove_all(
                dataDirectory,
                cleanupError
            );
        }

        return 1;
    }
}
