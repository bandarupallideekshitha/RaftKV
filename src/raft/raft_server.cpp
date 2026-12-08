

#include "raft/raft_server.h"
#include "client/client_serializer.h"

#include <algorithm>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace {

// Election timeout range in milliseconds.
constexpr int MIN_ELECTION_TIMEOUT_MS = 800;
constexpr int MAX_ELECTION_TIMEOUT_MS = 1400;

// Heartbeat interval in milliseconds.
constexpr int HEARTBEAT_INTERVAL_MS = 150;

// Receiver thread timeout.
constexpr int RECEIVE_TIMEOUT_MS = 100;

// Replication response timeout and retry delay.
constexpr int REPLICATION_RETRY_MS = 500;
constexpr int READ_INDEX_TIMEOUT_MS = 1000;

// Compact the log after this many remaining entries.
constexpr std::size_t SNAPSHOT_LOG_THRESHOLD = 100;

// Snapshot transfer limits.
constexpr std::size_t SNAPSHOT_CHUNK_SIZE = 1024 * 1024;
constexpr std::uint64_t MAX_SNAPSHOT_PAYLOAD = 512ULL * 1024 * 1024;
constexpr int SNAPSHOT_CHUNK_RETRY_MS = 500;

// Calculate FNV-1a 64-bit checksum.
std::uint64_t calculateSnapshotChecksum(
    const std::vector<char>& data
) {
    std::uint64_t hash = 14695981039346656037ULL;

    for (unsigned char byte : data) {
        hash ^= byte;
        hash *= 1099511628211ULL;
    }

    return hash;
}

} // namespace

// Constructor.
RaftServer::RaftServer(
    int id,
    int port,
    const std::string& persistenceFile
)
    : nodeId(id),
      node(id, persistenceFile),
      network(id, port),
      clientNetwork(port + 1000),
      running(false),
      nextRequestId(1),
      leaderId(-1),
      randomEngine(std::random_device{}())
{
    if (id <= 0) {
        throw std::invalid_argument("Invalid Raft server ID.");
    }

    resetElectionDeadline();

    heartbeatDeadline =
        Clock::now() +
        std::chrono::milliseconds(HEARTBEAT_INTERVAL_MS);
}

// Destructor.
RaftServer::~RaftServer() {
    stop();
}

// Add another node to the cluster.
void RaftServer::addPeer(
    int peerId,
    const std::string& host,
    int port
) {
    if (running) {
        throw std::logic_error(
            "Cannot add peers while the server is running."
        );
    }

    if (peerId <= 0 ||
        peerId == nodeId ||
        host.empty() ||
        port <= 0 ||
        port > 65535) {

        throw std::invalid_argument(
            "Invalid Raft peer configuration."
        );
    }

    if (isKnownPeer(peerId)) {
        throw std::invalid_argument(
            "Duplicate Raft peer ID."
        );
    }

    peers.push_back({peerId, host, port});
}

// Check whether a node ID belongs to a configured peer.
bool RaftServer::isKnownPeer(int peerId) const {

    for (const RaftPeer& peer : peers) {
        if (peer.nodeId == peerId) {
            return true;
        }
    }

    return false;
}

// Clear replication tracking when leadership changes.
void RaftServer::resetReplicationState() {

    nextIndex.clear();
    matchIndex.clear();

    pendingRequestId.clear();
    pendingSentIndex.clear();

    replicationDeadline.clear();
    retryDeadline.clear();

    // Discard transfers belonging to the previous leadership or term.
    outgoingSnapshotTransfers.clear();
    incomingSnapshotTransfers.clear();

    nextRequestId = 1;
}

// Start the TCP server.
bool RaftServer::start() {

    if (running) {
        return false;
    }

    if (!network.start()) {
        return false;
    }

    if (!clientNetwork.start()) {
        network.stop();
        return false;
    }

    running = true;

    resetElectionDeadline();

    heartbeatDeadline =
        Clock::now() +
        std::chrono::milliseconds(HEARTBEAT_INTERVAL_MS);

    try {
        receiverThread =
            std::thread(&RaftServer::receiveMessages, this);

        clientReceiverThread =
            std::thread(&RaftServer::receiveClientRequests, this);
    }
    catch (...) {
        running = false;

        clientNetwork.stop();
        network.stop();

        if (receiverThread.joinable()) {
            receiverThread.join();
        }

        if (clientReceiverThread.joinable()) {
            clientReceiverThread.join();
        }

        throw;
    }

    return true;
}

// Request the main Raft processing loop to exit.
void RaftServer::requestStop() {
    running = false;
}

// Stop both TCP servers and join their receiver threads.
void RaftServer::stop() {

    requestStop();

    clientNetwork.stop();
    network.stop();

    if (receiverThread.joinable()) {
        receiverThread.join();
    }

    if (clientReceiverThread.joinable()) {
        clientReceiverThread.join();
    }

    // Close requests that were received but not processed.
    {
        std::lock_guard<std::mutex> lock(clientMessageMutex);

        while (!incomingClientRequests.empty()) {
            IncomingClientRequest request =
                std::move(incomingClientRequests.front());

            incomingClientRequests.pop();

            if (request.clientSocket != INVALID_SOCKET) {
                closesocket(request.clientSocket);
            }
        }
    }
}

// Receive messages in the background.
void RaftServer::receiveMessages() {

    while (running) {

        std::vector<char> data;

        bool received = network.receiveMessage(
            data,
            RECEIVE_TIMEOUT_MS
        );

        if (!received || data.empty()) {
            continue;
        }

        IncomingRaftMessage incoming;
        bool validMessage = false;

        RequestVoteMessage voteRequest;

        if (MessageSerializer::deserialize(
                data,
                voteRequest
            )) {

            incoming = voteRequest;
            validMessage = true;
        }

        if (!validMessage) {

            RequestVoteResponseMessage voteResponse;

            if (MessageSerializer::deserialize(
                    data,
                    voteResponse
                )) {

                incoming = voteResponse;
                validMessage = true;
            }
        }

        if (!validMessage) {

            AppendEntriesMessage appendRequest;

            if (MessageSerializer::deserialize(
                    data,
                    appendRequest
                )) {

                incoming = std::move(appendRequest);
                validMessage = true;
            }
        }

        if (!validMessage) {

            AppendEntriesResponseMessage appendResponse;

            if (MessageSerializer::deserialize(
                    data,
                    appendResponse
                )) {

                incoming = std::move(appendResponse);
                validMessage = true;
            }
        }

        if (!validMessage) {

            InstallSnapshotMessage snapshotRequest;

            if (MessageSerializer::deserialize(
                    data,
                    snapshotRequest
                )) {

                incoming = std::move(snapshotRequest);
                validMessage = true;
            }
        }

        if (!validMessage) {

            InstallSnapshotResponseMessage snapshotResponse;

            if (MessageSerializer::deserialize(
                    data,
                    snapshotResponse
                )) {

                incoming = std::move(snapshotResponse);
                validMessage = true;
            }
        }
        if (!validMessage) {
            InstallSnapshotChunkMessage snapshotChunk;

            if (MessageSerializer::deserialize(data, snapshotChunk)) {
                incoming = std::move(snapshotChunk);
                validMessage = true;
            }
        }

        if (!validMessage) {
            InstallSnapshotChunkResponseMessage snapshotChunkResponse;

            if (MessageSerializer::deserialize(data, snapshotChunkResponse)) {
                incoming = std::move(snapshotChunkResponse);
                validMessage = true;
            }
        }

        if (!validMessage) {
            continue;
        }

        {
            std::lock_guard<std::mutex> lock(messageMutex);

            incomingMessages.push(std::move(incoming));
        }
    }
}

// Process messages on the main thread.
// Process queued application-client requests on the Raft main thread.
void RaftServer::processClientRequests() {

    while (true) {

        IncomingClientRequest incoming;

        {
            std::lock_guard<std::mutex> lock(clientMessageMutex);

            if (incomingClientRequests.empty()) {
                break;
            }

            incoming = std::move(incomingClientRequests.front());
            incomingClientRequests.pop();
        }

        ClientResponse response;
        response.requestId = incoming.request.requestId;

        // Add the known leader's connection information.
        auto populateLeaderInformation = [&]() {

            response.leaderId = leaderId;

            if (leaderId == nodeId) {
                response.leaderHost = "127.0.0.1";
                response.leaderPort =
                    static_cast<std::uint16_t>(clientNetwork.getPort());
                return;
            }

            for (const RaftPeer& peer : peers) {

                if (peer.nodeId == leaderId) {
                    response.leaderHost = peer.host;
                    response.leaderPort =
                        static_cast<std::uint16_t>(peer.port + 1000);
                    return;
                }
            }
        };

        // Only the current leader may accept client operations.
        if (node.getState() != NodeState::LEADER) {

            response.status = ClientStatus::NOT_LEADER;
            response.message = "This node is not the Raft leader.";

            populateLeaderInformation();

            sendClientResponse(incoming.clientSocket, response);
            continue;
        }

        // Route GET requests through the quorum-confirmed read path.
        if (incoming.request.operation == ClientOperation::GET) {

            startOrJoinReadRound(incoming);
            continue;
        }

        LogEntry entry;

        entry.index = node.getLastLogIndex() + 1;
        entry.term = node.getCurrentTerm();
        entry.key = incoming.request.key;
        entry.value = incoming.request.value;
        entry.clientId = incoming.request.clientId;
        entry.requestId = incoming.request.requestId;

        if (incoming.request.operation == ClientOperation::PUT) {
            entry.operation = LogOperation::PUT;
        }
        else if (incoming.request.operation == ClientOperation::REMOVE) {
            entry.operation = LogOperation::DELETE;
        }
        else {

            response.status = ClientStatus::INVALID_REQUEST;
            response.leaderId = nodeId;
            response.message = "Unsupported client operation.";

            sendClientResponse(incoming.clientSocket, response);
            continue;
        }

        // Check compacted request history before searching the remaining log.
        bool snapshotDuplicateFound = false;

        for (const LogEntry& existingEntry :
             node.getSnapshot().deduplicationEntries) {

            if (existingEntry.clientId != incoming.request.clientId ||
                existingEntry.requestId != incoming.request.requestId) {
                continue;
            }

            snapshotDuplicateFound = true;

            if (existingEntry.operation != entry.operation ||
                existingEntry.key != entry.key ||
                existingEntry.value != entry.value) {

                response.status = ClientStatus::INVALID_REQUEST;
                response.leaderId = nodeId;
                response.message =
                    "Client request ID was already used with different data.";

            } else {

                response.status = ClientStatus::SUCCESS;
                response.leaderId = nodeId;
                response.message =
                    "Duplicate request already committed in snapshot.";
            }

            sendClientResponse(incoming.clientSocket, response);
            break;
        }

        if (snapshotDuplicateFound) {
            continue;
        }

        // Detect a previously submitted request using its stable identity.
        for (const LogEntry& existingEntry : node.getLogEntries()) {

            if (existingEntry.clientId != incoming.request.clientId ||
                existingEntry.requestId != incoming.request.requestId) {
                continue;
            }

            // Reusing an identity for different data is invalid.
            if (existingEntry.operation != entry.operation ||
                existingEntry.key != entry.key ||
                existingEntry.value != entry.value) {

                response.status = ClientStatus::INVALID_REQUEST;
                response.leaderId = nodeId;
                response.message =
                    "Client request ID was already used with different data.";

                sendClientResponse(incoming.clientSocket, response);
                break;
            }

            // A committed duplicate has already succeeded.
            if (existingEntry.index <= node.getCommitIndex()) {

                response.status = ClientStatus::SUCCESS;
                response.leaderId = nodeId;
                response.message =
                    "Duplicate request already committed.";

                sendClientResponse(incoming.clientSocket, response);
                break;
            }

            // An uncommitted duplicate joins the existing log entry.
            auto pending = pendingClientWrites.find(existingEntry.index);

            if (pending == pendingClientWrites.end()) {

                PendingClientWrite pendingWrite;

                pending = pendingClientWrites.emplace(
                    existingEntry.index,
                    std::move(pendingWrite)
                ).first;
            }

            pending->second.waiters.push_back({
                incoming.clientSocket,
                incoming.request.requestId
            });

            // Retry replication of the existing entry.
            for (const RaftPeer& peer : peers) {
                sendAppendEntries(peer.nodeId);
            }

            updateLeaderCommitIndex();
            break;
        }

        // Check whether the request was already present before appending.
        bool duplicateFound = false;

        for (const LogEntry& existingEntry : node.getLogEntries()) {
            if (existingEntry.clientId == incoming.request.clientId &&
                existingEntry.requestId == incoming.request.requestId) {
                duplicateFound = true;
                break;
            }
        }

        if (duplicateFound) {
            continue;
        }
        // Persist the new log entry before accepting it.
        if (!node.appendLogEntry(entry)) {

            response.status = ClientStatus::INTERNAL_ERROR;
            response.leaderId = nodeId;
            response.message = "Could not persist the Raft log entry.";

            sendClientResponse(incoming.clientSocket, response);
            continue;
        }

        // Keep the connection open until Raft commits this entry.
        PendingClientWrite pendingWrite;

        pendingWrite.waiters.push_back({
            incoming.clientSocket,
            incoming.request.requestId
        });

        pendingClientWrites.emplace(
            entry.index,
            std::move(pendingWrite)
        );

        // Replicate the new entry to all configured peers.
        for (const RaftPeer& peer : peers) {
            sendAppendEntries(peer.nodeId);
        }

        // Also handles the single-node cluster case.
        updateLeaderCommitIndex();
    }
}
// Receive application-client requests in a background thread.
void RaftServer::receiveClientRequests() {

    while (running) {

        std::vector<char> data;
        SOCKET clientSocket = INVALID_SOCKET;

        bool received = clientNetwork.receiveMessage(
            data,
            clientSocket
        );

        if (!received) {
            continue;
        }

        ClientRequest request;

        if (!ClientMessageSerializer::deserializeRequest(
                data,
                request
            )) {

            closesocket(clientSocket);
            continue;
        }

        {
            std::lock_guard<std::mutex> lock(clientMessageMutex);

            if (!running) {
                closesocket(clientSocket);
                continue;
            }

            incomingClientRequests.push({
                request,
                clientSocket
            });
        }
    }
}
// Serialize and send a response to an application client.
void RaftServer::sendClientResponse(
    SOCKET clientSocket,
    const ClientResponse& response
) {

    if (clientSocket == INVALID_SOCKET) {
        return;
    }

    std::vector<char> data;

    if (!ClientMessageSerializer::serializeResponse(
            response,
            data
        )) {

        closesocket(clientSocket);
        return;
    }

    if (!clientNetwork.sendResponse(clientSocket, data)) {
        // ClientNetwork handles the socket cleanup.
        return;
    }
}

// Fail all client writes that are waiting for Raft commitment.
void RaftServer::failPendingClientWrites(
    ClientStatus status,
    const std::string& message
) {

    for (const auto& item : pendingClientWrites) {
        for (const auto& waiter : item.second.waiters) {

            ClientResponse response;

            response.requestId = waiter.requestId;
            response.status = status;
            response.leaderId = leaderId;
            response.message = message;

            if (leaderId == nodeId) {
                response.leaderId = nodeId;
            }
            else {
                for (const RaftPeer& peer : peers) {
                    if (peer.nodeId == leaderId) {
                        response.leaderHost = peer.host;
                        response.leaderPort =
                            static_cast<std::uint16_t>(peer.port + 1000);
                        break;
                    }
                }
            }

            sendClientResponse(waiter.clientSocket, response);
        }
    }

    pendingClientWrites.clear();
}
void RaftServer::startOrJoinReadRound(
    const IncomingClientRequest& incoming
) {

    if (node.getState() != NodeState::LEADER) {

        ClientResponse response;
        response.requestId = incoming.request.requestId;
        response.status = ClientStatus::NOT_LEADER;
        response.leaderId = leaderId;
        response.message = "This node is not the current leader.";

        sendClientResponse(incoming.clientSocket, response);
        return;
    }

    PendingClientRead pending;
    pending.clientSocket = incoming.clientSocket;
    pending.requestId = incoming.request.requestId;
    pending.key = incoming.request.key;

    pendingClientReads.push_back(std::move(pending));

    // All GET requests arriving during one round share its confirmation.
    if (!readRoundActive) {

        readRoundActive = true;
        readRoundTerm = node.getCurrentTerm();
        readRoundCommitIndex = node.getCommitIndex();
        readRoundDeadline =
            Clock::now() +
            std::chrono::milliseconds(READ_INDEX_TIMEOUT_MS);

        readRoundAcknowledgements.clear();
        readRoundAcknowledgements.insert(nodeId);
        pendingReadRequestIds.clear();
    }

    processReadRound();
}


// Complete a read round only after a fresh quorum confirmation
// and application of every entry committed by the leader.
void RaftServer::processReadRound() {

    if (!readRoundActive) {
        return;
    }

    if (pendingClientReads.empty()) {

        readRoundActive = false;
        readRoundAcknowledgements.clear();
        pendingReadRequestIds.clear();
        return;
    }

    if (node.getState() != NodeState::LEADER ||
        node.getCurrentTerm() != readRoundTerm) {

        failPendingClientReads(
            ClientStatus::NOT_LEADER,
            "Leadership changed before the read was confirmed."
        );

        return;
    }

    if (Clock::now() >= readRoundDeadline) {

        failPendingClientReads(
            ClientStatus::TIMEOUT,
            "Timed out waiting for a fresh Raft quorum confirmation."
        );

        return;
    }

    const std::size_t clusterSize = peers.size() + 1;
    const std::size_t majority = clusterSize / 2 + 1;

    if (readRoundAcknowledgements.size() >= majority) {

        bool currentTermEntryCommitted = false;

        const std::uint64_t commitIndex =
            node.getCommitIndex();

        for (const LogEntry& entry : node.getLogEntries()) {

            if (entry.term == readRoundTerm &&
                entry.index <= commitIndex) {

                currentTermEntryCommitted = true;
                break;
            }
        }

        // Raft requires a committed entry from this leader's term
        // before the leader can safely serve linearizable reads.
        if (currentTermEntryCommitted &&
            node.getLastApplied() >= commitIndex) {

            completePendingClientReads();
            return;
        }
    }

    // Request fresh confirmation from peers that have not yet
    // acknowledged this read round. Existing requests are not counted.
    for (const RaftPeer& peer : peers) {

        if (readRoundAcknowledgements.find(peer.nodeId) !=
            readRoundAcknowledgements.end()) {

            continue;
        }

        if (pendingRequestId.find(peer.nodeId) !=
            pendingRequestId.end()) {

            continue;
        }

        sendAppendEntries(peer.nodeId);
    }
}


// Read the state machine only after the read round is safe to complete.
void RaftServer::completePendingClientReads() {

    if (!readRoundActive ||
        node.getState() != NodeState::LEADER ||
        node.getCurrentTerm() != readRoundTerm ||
        node.getLastApplied() < node.getCommitIndex()) {

        return;
    }

    const std::uint64_t currentTerm = node.getCurrentTerm();

    bool currentTermEntryCommitted = false;

    for (const LogEntry& entry : node.getLogEntries()) {

        if (entry.term == currentTerm &&
            entry.index <= node.getCommitIndex()) {

            currentTermEntryCommitted = true;
            break;
        }
    }

    if (!currentTermEntryCommitted) {
        return;
    }

    std::vector<PendingClientRead> completedReads;
    completedReads.swap(pendingClientReads);

    readRoundActive = false;
    readRoundAcknowledgements.clear();
    pendingReadRequestIds.clear();

    for (const PendingClientRead& pending : completedReads) {

        ClientResponse response;
        response.requestId = pending.requestId;
        response.leaderId = nodeId;

        std::string value;

        if (node.getValue(pending.key, value)) {

            response.status = ClientStatus::SUCCESS;
            response.value = value;
            response.message = "Read confirmed by a Raft quorum.";
        }
        else {

            response.status = ClientStatus::NOT_FOUND;
            response.message = "The requested key does not exist.";
        }

        sendClientResponse(
            pending.clientSocket,
            response
        );
    }
}


// Fail every client waiting for the active read round.
void RaftServer::failPendingClientReads(
    ClientStatus status,
    const std::string& message
) {

    for (const PendingClientRead& pending : pendingClientReads) {

        ClientResponse response;
        response.requestId = pending.requestId;
        response.status = status;
        response.leaderId = leaderId;
        response.message = message;

        sendClientResponse(
            pending.clientSocket,
            response
        );
    }

    pendingClientReads.clear();
    readRoundActive = false;
    readRoundAcknowledgements.clear();
    pendingReadRequestIds.clear();
}

void RaftServer::processIncomingMessages() {

    while (true) {

        IncomingRaftMessage message;

        {
            std::lock_guard<std::mutex> lock(messageMutex);

            if (incomingMessages.empty()) {
                break;
            }

            message = std::move(incomingMessages.front());

            incomingMessages.pop();
        }

        std::visit(
            [this](const auto& currentMessage) {

                using T = std::decay_t<
                    decltype(currentMessage)
                >;

                if constexpr (
                    std::is_same_v<T, RequestVoteMessage>
                ) {
                    handleRequestVote(currentMessage);
                }
                else if constexpr (
                    std::is_same_v<T, RequestVoteResponseMessage>
                ) {
                    handleRequestVoteResponse(currentMessage);
                }
                else if constexpr (
                    std::is_same_v<T, AppendEntriesMessage>
                ) {
                    handleAppendEntries(currentMessage);
                }
                else if constexpr (
                    std::is_same_v<T, AppendEntriesResponseMessage>
                ) {
                    handleAppendEntriesResponse(currentMessage);
                }
                else if constexpr (
                    std::is_same_v<T, InstallSnapshotMessage>
                ) {
                    handleInstallSnapshot(currentMessage);
                }
                else if constexpr (
                    std::is_same_v<T, InstallSnapshotResponseMessage>
                ) {
                    handleInstallSnapshotResponse(currentMessage);
                }
                else if constexpr (
                    std::is_same_v<T, InstallSnapshotChunkMessage>
                ) {
                    handleInstallSnapshotChunk(currentMessage);
                }
                else if constexpr (
                    std::is_same_v<T, InstallSnapshotChunkResponseMessage>
                ) {
                    handleInstallSnapshotChunkResponse(currentMessage);
                }

            },
            message
        );
    }
}

// Reset the randomized election timeout.
void RaftServer::resetElectionDeadline() {

    std::uniform_int_distribution<int> distribution(
        MIN_ELECTION_TIMEOUT_MS,
        MAX_ELECTION_TIMEOUT_MS
    );

    int timeout = distribution(randomEngine);

    electionDeadline =
        Clock::now() +
        std::chrono::milliseconds(timeout);
}

// Check whether this node has received a majority.
bool RaftServer::hasMajority() const {

    std::size_t totalNodes = peers.size() + 1;

    std::size_t majority = totalNodes / 2 + 1;

    return votesReceived.size() >= majority;
}

// Start a new leader election.
void RaftServer::startElection() {

    if (!running) {
        return;
    }

    try {
        node.becomeCandidate();
    }
    catch (const std::exception& error) {
        std::cerr << "[Node " << nodeId << "] ELECTION START FAILED: " << error.what() << std::endl;
        resetElectionDeadline();
        return;
    }

    std::cout
        << "[Node " << nodeId
        << "] Became CANDIDATE. Term: "
        << node.getCurrentTerm()
        << ". Requesting votes."
        << std::endl;

    resetReplicationState();

    leaderId = -1;

    votesReceived.clear();

    // A candidate votes for itself.
    votesReceived.insert(nodeId);

    resetElectionDeadline();

    sendVoteRequests();

    // A single-node cluster can elect itself.
    if (hasMajority()) {

        node.becomeLeader();

        leaderId = nodeId;

        std::cout
            << "[Node " << nodeId
            << "] Became LEADER. Term: "
            << node.getCurrentTerm()
            << std::endl;

        const std::uint64_t initialNextIndex =
            node.getLastLogIndex() + 1;

        for (const RaftPeer& peer : peers) {

            nextIndex[peer.nodeId] = initialNextIndex;
            matchIndex[peer.nodeId] = 0;
        }

        if (!appendLeaderNoOp()) {
            return;
        }
        updateLeaderCommitIndex();
        sendHeartbeats();
    }
}

// Append and persist the leader's initial NOOP entry.
bool RaftServer::appendLeaderNoOp() {

    LogEntry entry{
        node.getLastLogIndex() + 1,
        node.getCurrentTerm(),
        LogOperation::NOOP,
        "",
        ""
    };

    if (!node.appendLogEntry(entry)) {

        std::cerr
            << "[Node " << nodeId
            << "] Could not persist leader NOOP. Stepping down."
            << std::endl;

        node.becomeFollower(node.getCurrentTerm());

        leaderId = -1;
        resetReplicationState();
        resetElectionDeadline();

        return false;
    }

    std::cout
        << "[Node " << nodeId
        << "] Appended leader NOOP at index "
        << entry.index
        << std::endl;

    return true;
}
// Send vote requests to all peers.
void RaftServer::sendVoteRequests() {

    RequestVoteMessage message{
        nodeId,
        0,
        node.getCurrentTerm(),
        node.getLastLogIndex(),
        node.getLastLogTerm()
    };

    for (const RaftPeer& peer : peers) {

        message.to = peer.nodeId;

        std::vector<char> data =
            MessageSerializer::serialize(message);

        sendMessage(peer.nodeId, data);
    }
}

// Send a message to a particular node.
bool RaftServer::sendMessage(
    int destinationNodeId,
    const std::vector<char>& message
) {

    for (const RaftPeer& peer : peers) {

        if (peer.nodeId == destinationNodeId) {

            bool success = network.sendMessage(
                peer.host,
                peer.port,
                message
            );

            if (!success) {
                std::cout
                    << "[Node " << nodeId
                    << "] TCP SEND FAILED to Node "
                    << destinationNodeId
                    << std::endl;
            }

            return success;
        }
    }

    std::cout
        << "[Node " << nodeId
        << "] UNKNOWN PEER: "
        << destinationNodeId
        << std::endl;

    return false;
}

// Handle an incoming vote request.
void RaftServer::handleRequestVote(
    const RequestVoteMessage& message
) {

    if (message.to != nodeId ||
        message.from <= 0 ||
        message.from == nodeId ||
        !isKnownPeer(message.from)) {

        return;
    }

    const std::uint64_t previousTerm =
        node.getCurrentTerm();

    const NodeState previousState =
        node.getState();

    VoteResponse response = node.requestVote(
        message.from,
        message.term,
        message.lastLogIndex,
        message.lastLogTerm
    );

    if (node.getCurrentTerm() > previousTerm ||
        (previousState == NodeState::LEADER &&
         node.getState() != NodeState::LEADER)) {

        if (previousState != NodeState::FOLLOWER) {
            std::cout
                << "[Node " << nodeId
                << "] Stepped down to FOLLOWER. Term: "
                << node.getCurrentTerm()
                << std::endl;
        }

        leaderId = -1;
        failPendingClientWrites(
            ClientStatus::NOT_LEADER,
            "Leadership changed before the request was committed."
        );
        resetReplicationState();
        votesReceived.clear();
        resetElectionDeadline();
    }

    if (response.voteGranted) {

        leaderId = -1;

        resetElectionDeadline();

        votesReceived.clear();
    }

    RequestVoteResponseMessage reply{
        nodeId,
        message.from,
        response.term,
        response.voteGranted
    };

    std::vector<char> data =
        MessageSerializer::serialize(reply);

    sendMessage(message.from, data);
}

// Handle an incoming vote response.
void RaftServer::handleRequestVoteResponse(
    const RequestVoteResponseMessage& message
) {

    if (message.to != nodeId ||
        !isKnownPeer(message.from)) {

        return;
    }

    // A higher term must be respected even if this node
    // is no longer a candidate.
    if (message.term > node.getCurrentTerm()) {

        try {
            node.becomeFollower(message.term);
        }
        catch (const std::exception&) {
            return;
        }

        std::cout
            << "[Node " << nodeId
            << "] Stepped down to FOLLOWER. Higher term received: "
            << message.term
            << std::endl;

        leaderId = -1;

        failPendingClientWrites(
            ClientStatus::NOT_LEADER,
            "Leadership changed before the request was committed."
        );

        resetReplicationState();

        votesReceived.clear();

        resetElectionDeadline();

        return;
    }

    if (node.getState() != NodeState::CANDIDATE ||
        message.term != node.getCurrentTerm() ||
        !message.voteGranted) {

        return;
    }

    votesReceived.insert(message.from);

    if (!hasMajority()) {
        return;
    }

    // Become leader after receiving a majority.
    try {
        node.becomeLeader();
    }
    catch (const std::exception&) {
        return;
    }

    resetReplicationState();

    leaderId = nodeId;

    std::cout
        << "[Node " << nodeId
        << "] Became LEADER. Term: "
        << node.getCurrentTerm()
        << ". Votes received: "
        << votesReceived.size()
        << std::endl;

    const std::uint64_t initialNextIndex =
        node.getLastLogIndex() + 1;

    for (const RaftPeer& peer : peers) {

        nextIndex[peer.nodeId] = initialNextIndex;
        matchIndex[peer.nodeId] = 0;
    }

    heartbeatDeadline = Clock::now();

    if (!appendLeaderNoOp()) {
        return;
    }

    sendHeartbeats();
}

// Handle an incoming InstallSnapshot request.
void RaftServer::handleInstallSnapshot(
    const InstallSnapshotMessage& message
) {

    if (message.to != nodeId ||
        message.from <= 0 ||
        message.from == nodeId ||
        !isKnownPeer(message.from) ||
        message.term == 0 ||
        message.requestId == 0) {
        return;
    }

    InstallSnapshotResponseMessage response{
        nodeId,
        message.from,
        node.getCurrentTerm(),
        false,
        message.requestId,
        message.snapshot.lastIncludedIndex
    };

    // Reject requests from outdated leaders.
    if (message.term < node.getCurrentTerm()) {
        std::vector<char> data =
            MessageSerializer::serialize(response);

        sendMessage(message.from, data);
        return;
    }

    const std::uint64_t previousTerm =
        node.getCurrentTerm();

    const NodeState previousState =
        node.getState();

    // Update the term and step down if necessary.
    try {
        node.becomeFollower(message.term);
    }
    catch (const std::exception& error) {
        std::cerr
            << "[Node " << nodeId
            << "] SNAPSHOT TERM UPDATE FAILED: "
            << error.what()
            << std::endl;

        response.term = node.getCurrentTerm();

        std::vector<char> data =
            MessageSerializer::serialize(response);

        sendMessage(message.from, data);
        return;
    }

    resetElectionDeadline();
    votesReceived.clear();

    if (previousState == NodeState::LEADER) {

        std::cout
            << "[Node " << nodeId
            << "] Stepped down to FOLLOWER after receiving "
            << "InstallSnapshot. Term: "
            << node.getCurrentTerm()
            << std::endl;

        failPendingClientWrites(
            ClientStatus::NOT_LEADER,
            "Leadership changed before the request was committed."
        );
    }

    if (previousState == NodeState::LEADER ||
        node.getCurrentTerm() != previousTerm) {
        resetReplicationState();
    }

    leaderId = message.from;

    // Install and persist the received snapshot.
    response.success =
        node.installSnapshot(message.snapshot);

    response.term = node.getCurrentTerm();

    std::cout
        << "[Node " << nodeId
        << "] SNAPSHOT INSTALL "
        << (response.success ? "SUCCEEDED" : "FAILED")
        << ". Leader: " << message.from
        << ", Snapshot index: "
        << message.snapshot.lastIncludedIndex
        << std::endl;

    std::vector<char> data =
        MessageSerializer::serialize(response);

    sendMessage(message.from, data);
}
// Handle incoming AppendEntries.
void RaftServer::handleAppendEntries(
    const AppendEntriesMessage& message
) {

    if (message.to != nodeId ||
        message.from <= 0 ||
        message.from == nodeId ||
        !isKnownPeer(message.from)) {

        return;
    }

    const std::uint64_t previousTerm =
        node.getCurrentTerm();

    const NodeState previousState =
        node.getState();

    if (message.term >= previousTerm) {

        resetElectionDeadline();

        votesReceived.clear();
    }

    AppendEntriesResponseMessage response =
        node.handleAppendEntries(message);

    response.from = nodeId;
    response.to = message.from;

    if (node.getState() != NodeState::LEADER) {

        if (previousState == NodeState::LEADER ||
            node.getCurrentTerm() != previousTerm) {

            if (previousState == NodeState::LEADER) {
                std::cout
                    << "[Node " << nodeId
                    << "] Stepped down to FOLLOWER. Term: "
                    << node.getCurrentTerm()
                    << std::endl;
            }

            if (previousState == NodeState::LEADER) {
                leaderId = message.from;

                failPendingClientWrites(
                    ClientStatus::NOT_LEADER,
                    "Leadership changed before the request was committed."
                );
            }

            resetReplicationState();
        }

        // Only accept a leader ID from a message
        // whose term is not outdated.
        if (message.term >= previousTerm) {

            if (response.success &&
                leaderId != message.from) {

                std::cout
                    << "[Node " << nodeId
                    << "] Recognized Node "
                    << message.from
                    << " as LEADER. Term: "
                    << message.term
                    << std::endl;
            }

            leaderId = message.from;
        }
    }

    std::vector<char> data =
        MessageSerializer::serialize(response);

    sendMessage(message.from, data);
}

// Handle an AppendEntries response.
void RaftServer::handleAppendEntriesResponse(
    const AppendEntriesResponseMessage& message
) {

    if (message.to != nodeId ||
        !isKnownPeer(message.from)) {

        return;
    }

    // A higher term requires stepping down.
    if (message.term > node.getCurrentTerm()) {

        try {
            node.becomeFollower(message.term);
        }
        catch (const std::exception&) {
            return;
        }

        std::cout
            << "[Node " << nodeId
            << "] Stepped down to FOLLOWER. Higher term received: "
            << message.term
            << std::endl;

        leaderId = -1;

        failPendingClientWrites(
            ClientStatus::NOT_LEADER,
            "Leadership changed before the request was committed."
        );

        resetReplicationState();

        votesReceived.clear();

        resetElectionDeadline();

        return;
    }

    if (node.getState() != NodeState::LEADER ||
        message.term != node.getCurrentTerm()) {

        return;
    }

    auto pendingRequest =
        pendingRequestId.find(message.from);

    auto pendingIndex =
        pendingSentIndex.find(message.from);

    auto deadline =
        replicationDeadline.find(message.from);

    // Ignore responses when no request is outstanding.
    if (pendingRequest == pendingRequestId.end() ||
        pendingIndex == pendingSentIndex.end() ||
        deadline == replicationDeadline.end()) {

        return;
    }

    // Ignore responses belonging to older requests.
    if (message.requestId != pendingRequest->second) {
        return;
    }

    auto readRequest = pendingReadRequestIds.find(message.from);
    const bool isReadConfirmation =
        readRequest != pendingReadRequestIds.end() &&
        readRequest->second == message.requestId;

    const std::uint64_t sentIndex =
        pendingIndex->second;

    // Process a successful replication acknowledgement.
    if (message.success) {

        // The follower must acknowledge exactly the index
        // covered by this request.
        if (message.matchIndex != sentIndex) {
            return;
        }

        matchIndex[message.from] =
            std::max(
                matchIndex[message.from],
                message.matchIndex
            );

        if (matchIndex[message.from] ==
            std::numeric_limits<std::uint64_t>::max()) {
            return;
        }

        nextIndex[message.from] =
            matchIndex[message.from] + 1;

        pendingRequestId.erase(message.from);
        pendingSentIndex.erase(message.from);
        replicationDeadline.erase(message.from);
        retryDeadline.erase(message.from);

        if (isReadConfirmation) {
            pendingReadRequestIds.erase(message.from);
            if (readRoundActive &&
                readRoundTerm == message.term &&
                message.term == node.getCurrentTerm()) {
                readRoundAcknowledgements.insert(message.from);
            }
        }

        updateLeaderCommitIndex();
        processReadRound();
    }
    else {

        // The follower rejected this log position.
                if (isReadConfirmation) {
            pendingReadRequestIds.erase(message.from);
        }

pendingRequestId.erase(message.from);
        pendingSentIndex.erase(message.from);
        replicationDeadline.erase(message.from);

        std::uint64_t& followerNextIndex =
            nextIndex[message.from];

        if (followerNextIndex > 1) {
            followerNextIndex--;
        }

        // Retry after a delay instead of creating a tight loop.
        retryDeadline[message.from] =
            Clock::now() +
            std::chrono::milliseconds(REPLICATION_RETRY_MS);
    }
}

// Send one chunk of an outgoing snapshot transfer.
// Receive and assemble a chunked snapshot from a leader.
void RaftServer::handleInstallSnapshotChunk(
    const InstallSnapshotChunkMessage& message
) {
    if (message.to != nodeId ||
        message.from <= 0 ||
        message.from == nodeId ||
        !isKnownPeer(message.from) ||
        message.term == 0 ||
        message.transferId == 0) {
        return;
    }

    auto acknowledge = [&](bool success, bool complete) {
        InstallSnapshotChunkResponseMessage response{};
        response.from = nodeId;
        response.to = message.from;
        response.term = node.getCurrentTerm();
        response.transferId = message.transferId;
        response.chunkIndex = message.chunkIndex;
        response.success = success;
        response.complete = complete;
        response.lastIncludedIndex =
            complete ? message.lastIncludedIndex : 0;

        auto data = MessageSerializer::serialize(response);
        if (!data.empty()) {
            sendMessage(message.from, data);
        }
    };

    if (message.term < node.getCurrentTerm()) {
        acknowledge(false, false);
        return;
    }

    if (message.lastIncludedIndex == 0 ||
        message.lastIncludedTerm == 0 ||
        message.lastIncludedTerm > message.term ||
        message.totalSize == 0 ||
        message.totalSize > MAX_SNAPSHOT_PAYLOAD ||
        message.totalChunks == 0 ||
        message.totalChunks > 512 ||
        message.chunkIndex >= message.totalChunks ||
        message.payload.empty() ||
        message.payload.size() > SNAPSHOT_CHUNK_SIZE) {
        acknowledge(false, false);
        return;
    }

    const std::uint64_t expectedChunks =
        (message.totalSize + SNAPSHOT_CHUNK_SIZE - 1) /
        SNAPSHOT_CHUNK_SIZE;

    const std::uint64_t offset =
        static_cast<std::uint64_t>(message.chunkIndex) *
        SNAPSHOT_CHUNK_SIZE;

    if (expectedChunks != message.totalChunks ||
        offset >= message.totalSize) {
        acknowledge(false, false);
        return;
    }

    const std::size_t expectedSize =
        static_cast<std::size_t>(
            std::min<std::uint64_t>(
                SNAPSHOT_CHUNK_SIZE,
                message.totalSize - offset
            )
        );

    if (message.payload.size() != expectedSize) {
        acknowledge(false, false);
        return;
    }

    const std::uint64_t previousTerm = node.getCurrentTerm();
    const NodeState previousState = node.getState();

    try {
        node.becomeFollower(message.term);
    }
    catch (const std::exception& error) {
        std::cerr << "[Node " << nodeId
                  << "] Snapshot term update failed: "
                  << error.what() << std::endl;
        acknowledge(false, false);
        return;
    }

    resetElectionDeadline();
    votesReceived.clear();

    if (previousState == NodeState::LEADER) {
        failPendingClientWrites(
            ClientStatus::NOT_LEADER,
            "Leadership changed before the request was committed."
        );
    }

    if (previousState == NodeState::LEADER ||
        node.getCurrentTerm() != previousTerm) {
        resetReplicationState();
    }

    leaderId = message.from;

    auto it = incomingSnapshotTransfers.find(message.from);

    if (it == incomingSnapshotTransfers.end() ||
        it->second.transferId != message.transferId) {

        IncomingSnapshotTransfer fresh{};
        fresh.transferId = message.transferId;
        fresh.lastIncludedIndex = message.lastIncludedIndex;
        fresh.lastIncludedTerm = message.lastIncludedTerm;
        fresh.totalSize = message.totalSize;
        fresh.checksum = message.checksum;
        fresh.totalChunks = message.totalChunks;
        fresh.chunks.resize(message.totalChunks);
        fresh.received.assign(message.totalChunks, false);

        incomingSnapshotTransfers[message.from] = std::move(fresh);
        it = incomingSnapshotTransfers.find(message.from);
    }

    IncomingSnapshotTransfer& transfer = it->second;

    if (transfer.lastIncludedIndex != message.lastIncludedIndex ||
        transfer.lastIncludedTerm != message.lastIncludedTerm ||
        transfer.totalSize != message.totalSize ||
        transfer.checksum != message.checksum ||
        transfer.totalChunks != message.totalChunks) {
        acknowledge(false, false);
        return;
    }

    const bool finalChunk =
        message.chunkIndex + 1 == message.totalChunks;

    // Re-acknowledge duplicate chunks after successful installation.
    if (transfer.installed) {
        acknowledge(true, finalChunk);
        return;
    }

    if (transfer.received[message.chunkIndex]) {
        if (transfer.chunks[message.chunkIndex] != message.payload) {
            acknowledge(false, false);
            return;
        }

        if (transfer.receivedCount != transfer.totalChunks) {
            acknowledge(true, false);
            return;
        }
    }
    else {
        if (transfer.receivedBytes > transfer.totalSize ||
            message.payload.size() >
                transfer.totalSize - transfer.receivedBytes) {
            acknowledge(false, false);
            return;
        }

        transfer.chunks[message.chunkIndex] = message.payload;
        transfer.received[message.chunkIndex] = true;
        ++transfer.receivedCount;
        transfer.receivedBytes += message.payload.size();
    }

    if (transfer.receivedCount != transfer.totalChunks) {
        acknowledge(true, false);
        return;
    }

    if (transfer.receivedBytes != transfer.totalSize) {
        incomingSnapshotTransfers.erase(message.from);
        acknowledge(false, false);
        return;
    }

    std::vector<char> payload;
    payload.reserve(static_cast<std::size_t>(transfer.totalSize));

    for (const auto& chunk : transfer.chunks) {
        payload.insert(payload.end(), chunk.begin(), chunk.end());
    }

    if (calculateSnapshotChecksum(payload) != transfer.checksum) {
        incomingSnapshotTransfers.erase(message.from);
        acknowledge(false, false);

        std::cerr << "[Node " << nodeId
                  << "] Snapshot checksum verification failed."
                  << std::endl;
        return;
    }

    RaftSnapshot snapshot{};

    if (!MessageSerializer::deserializeSnapshotPayload(payload, snapshot) ||
        snapshot.lastIncludedIndex != transfer.lastIncludedIndex ||
        snapshot.lastIncludedTerm != transfer.lastIncludedTerm) {
        incomingSnapshotTransfers.erase(message.from);
        acknowledge(false, false);
        return;
    }

    if (!node.installSnapshot(snapshot)) {
        incomingSnapshotTransfers.erase(message.from);
        acknowledge(false, false);

        std::cerr << "[Node " << nodeId
                  << "] Snapshot installation failed."
                  << std::endl;
        return;
    }

    transfer.installed = true;

    std::cout << "[Node " << nodeId
              << "] CHUNKED SNAPSHOT INSTALLED. Leader: "
              << message.from
              << ", Snapshot index: " << transfer.lastIncludedIndex
              << ", Chunks: " << transfer.totalChunks
              << std::endl;

    acknowledge(true, true);
}
void RaftServer::sendSnapshotChunk(int peerId) {

    if (node.getState() != NodeState::LEADER ||
        !isKnownPeer(peerId)) {
        return;
    }

    auto transferIt = outgoingSnapshotTransfers.find(peerId);

    if (transferIt == outgoingSnapshotTransfers.end()) {
        return;
    }

    OutgoingSnapshotTransfer& transfer = transferIt->second;

    if (transfer.nextChunkIndex >= transfer.totalChunks) {
        return;
    }

    const std::size_t offset =
        static_cast<std::size_t>(transfer.nextChunkIndex) *
        SNAPSHOT_CHUNK_SIZE;

    if (offset >= transfer.payload.size()) {
        return;
    }

    const std::size_t chunkSize = std::min(
        SNAPSHOT_CHUNK_SIZE,
        transfer.payload.size() - offset
    );

    InstallSnapshotChunkMessage message{};

    message.from = nodeId;
    message.to = peerId;
    message.term = node.getCurrentTerm();
    message.transferId = transfer.transferId;
    message.lastIncludedIndex = transfer.lastIncludedIndex;
    message.lastIncludedTerm = transfer.lastIncludedTerm;
    message.chunkIndex = transfer.nextChunkIndex;
    message.totalChunks = transfer.totalChunks;
    message.totalSize = transfer.payload.size();
    message.checksum = transfer.checksum;

    message.payload.assign(
        transfer.payload.begin() + offset,
        transfer.payload.begin() + offset + chunkSize
    );

    std::vector<char> data =
        MessageSerializer::serialize(message);

    if (!data.empty()) {
        sendMessage(peerId, data);
    }

    // Retry this same chunk if its acknowledgement does not arrive.
    transfer.deadline =
        Clock::now() +
        std::chrono::milliseconds(SNAPSHOT_CHUNK_RETRY_MS);
}

// Start a chunked snapshot transfer to a follower.
void RaftServer::sendInstallSnapshot(int peerId) {

    if (node.getState() != NodeState::LEADER ||
        !isKnownPeer(peerId) ||
        pendingRequestId.find(peerId) != pendingRequestId.end() ||
        outgoingSnapshotTransfers.find(peerId) !=
            outgoingSnapshotTransfers.end()) {
        return;
    }

    auto retry = retryDeadline.find(peerId);

    if (retry != retryDeadline.end() &&
        Clock::now() < retry->second) {
        return;
    }

    const RaftSnapshot& snapshot = node.getSnapshot();

    if (snapshot.lastIncludedIndex == 0 ||
        snapshot.lastIncludedTerm == 0) {
        return;
    }

    std::vector<char> payload =
        MessageSerializer::serializeSnapshotPayload(snapshot);

    if (payload.empty() ||
        payload.size() > MAX_SNAPSHOT_PAYLOAD) {
        std::cerr
            << "[Node " << nodeId
            << "] Snapshot serialization failed or exceeded transfer limit."
            << std::endl;
        return;
    }

    const std::size_t chunkCount =
        (payload.size() + SNAPSHOT_CHUNK_SIZE - 1) /
        SNAPSHOT_CHUNK_SIZE;

    if (chunkCount == 0 || chunkCount > 512) {
        return;
    }

    if (nextSnapshotTransferId == 0) {
        nextSnapshotTransferId = 1;
    }

    OutgoingSnapshotTransfer transfer{};

    transfer.transferId = nextSnapshotTransferId++;
    transfer.lastIncludedIndex = snapshot.lastIncludedIndex;
    transfer.lastIncludedTerm = snapshot.lastIncludedTerm;
    transfer.checksum = calculateSnapshotChecksum(payload);
    transfer.totalChunks = static_cast<std::uint32_t>(chunkCount);
    transfer.nextChunkIndex = 0;
    transfer.payload = std::move(payload);
    transfer.deadline = Clock::now();

    outgoingSnapshotTransfers[peerId] = std::move(transfer);

    retryDeadline.erase(peerId);

    sendSnapshotChunk(peerId);
}
// Process an acknowledgement for a snapshot chunk.
void RaftServer::handleInstallSnapshotChunkResponse(
    const InstallSnapshotChunkResponseMessage& message
) {

    if (message.to != nodeId ||
        !isKnownPeer(message.from)) {
        return;
    }

    if (message.term > node.getCurrentTerm()) {
        try {
            node.becomeFollower(message.term);
        }
        catch (const std::exception&) {
            return;
        }

        leaderId = -1;

        failPendingClientWrites(
            ClientStatus::NOT_LEADER,
            "Leadership changed before the request was committed."
        );

        resetReplicationState();
        votesReceived.clear();
        resetElectionDeadline();
        return;
    }

    if (node.getState() != NodeState::LEADER ||
        message.term != node.getCurrentTerm()) {
        return;
    }

    auto transferIt =
        outgoingSnapshotTransfers.find(message.from);

    if (transferIt == outgoingSnapshotTransfers.end()) {
        return;
    }

    OutgoingSnapshotTransfer& transfer = transferIt->second;

    if (message.transferId != transfer.transferId ||
        message.chunkIndex != transfer.nextChunkIndex) {
        return;
    }

    // Restart rejected transfers with a fresh ID so the receiver
    // discards any stale partial data from the previous attempt.
    if (!message.success) {
        if (nextSnapshotTransferId == 0) {
            nextSnapshotTransferId = 1;
        }

        transfer.transferId = nextSnapshotTransferId++;
        transfer.nextChunkIndex = 0;
        transfer.deadline =
            Clock::now() +
            std::chrono::milliseconds(SNAPSHOT_CHUNK_RETRY_MS);
        return;
    }

    const bool isFinalChunk =
        transfer.nextChunkIndex + 1 == transfer.totalChunks;

    // The follower must acknowledge installation of the complete
    // snapshot before normal log replication resumes.
    if (isFinalChunk) {

        if (!message.complete ||
            message.lastIncludedIndex !=
                transfer.lastIncludedIndex) {
            transfer.deadline =
                Clock::now() +
                std::chrono::milliseconds(SNAPSHOT_CHUNK_RETRY_MS);
            return;
        }

        const std::uint64_t installedIndex =
            transfer.lastIncludedIndex;

        outgoingSnapshotTransfers.erase(transferIt);

        matchIndex[message.from] =
            std::max(matchIndex[message.from], installedIndex);

        if (installedIndex ==
            std::numeric_limits<std::uint64_t>::max()) {
            nextIndex[message.from] = installedIndex;
        }
        else {
            nextIndex[message.from] = installedIndex + 1;
        }

        retryDeadline.erase(message.from);

        updateLeaderCommitIndex();
        sendAppendEntries(message.from);
        return;
    }

    // Intermediate chunks must not claim that installation is complete.
    if (message.complete) {
        return;
    }

    transfer.nextChunkIndex++;
    sendSnapshotChunk(message.from);
}
// Process an InstallSnapshot acknowledgement.
void RaftServer::handleInstallSnapshotResponse(
    const InstallSnapshotResponseMessage& message
) {

    if (message.to != nodeId ||
        !isKnownPeer(message.from)) {
        return;
    }

    if (message.term > node.getCurrentTerm()) {
        try {
            node.becomeFollower(message.term);
        }
        catch (const std::exception&) {
            return;
        }

        leaderId = -1;

        failPendingClientWrites(
            ClientStatus::NOT_LEADER,
            "Leadership changed before the request was committed."
        );

        resetReplicationState();
        votesReceived.clear();
        resetElectionDeadline();
        return;
    }

    if (node.getState() != NodeState::LEADER ||
        message.term != node.getCurrentTerm()) {
        return;
    }

    auto pendingRequest = pendingRequestId.find(message.from);
    auto pendingIndex = pendingSentIndex.find(message.from);
    auto deadline = replicationDeadline.find(message.from);

    if (pendingRequest == pendingRequestId.end() ||
        pendingIndex == pendingSentIndex.end() ||
        deadline == replicationDeadline.end() ||
        message.requestId != pendingRequest->second) {
        return;
    }

    const std::uint64_t sentIndex = pendingIndex->second;

    if (message.success &&
        message.lastIncludedIndex != sentIndex) {
        return;
    }

    pendingRequestId.erase(message.from);
    pendingSentIndex.erase(message.from);
    replicationDeadline.erase(message.from);

    if (!message.success) {
        retryDeadline[message.from] =
            Clock::now() +
            std::chrono::milliseconds(REPLICATION_RETRY_MS);
        return;
    }

    matchIndex[message.from] =
        std::max(matchIndex[message.from], sentIndex);

    if (sentIndex == std::numeric_limits<std::uint64_t>::max()) {
        nextIndex[message.from] = sentIndex;
        return;
    }

    nextIndex[message.from] = sentIndex + 1;
    retryDeadline.erase(message.from);

    updateLeaderCommitIndex();
    sendAppendEntries(message.from);
}
// Send AppendEntries to a follower.
void RaftServer::sendAppendEntries(int peerId) {

    if (node.getState() != NodeState::LEADER ||
        !isKnownPeer(peerId)) {
        return;
    }

    // Snapshot transfer must finish before ordinary log replication resumes.
    if (outgoingSnapshotTransfers.find(peerId) !=
        outgoingSnapshotTransfers.end()) {
        return;
    }

    if (pendingRequestId.find(peerId) != pendingRequestId.end()) {
        return;
    }

    auto retry = retryDeadline.find(peerId);

    if (retry != retryDeadline.end() &&
        Clock::now() < retry->second) {
        return;
    }

    auto next = nextIndex.find(peerId);

    if (next == nextIndex.end()) {
        return;
    }

    std::uint64_t& followerNextIndex = next->second;

    const RaftSnapshot& snapshot = node.getSnapshot();
    const std::vector<LogEntry>& entries = node.getLogEntries();

    const std::uint64_t snapshotIndex =
        snapshot.lastIncludedIndex;

    const std::uint64_t lastLogIndex =
        node.getLastLogIndex();

    // A follower behind our snapshot boundary needs InstallSnapshot.
    // Do not send AppendEntries with an unavailable previous entry.
    if (followerNextIndex <= snapshotIndex) {
        sendInstallSnapshot(peerId);
        return;
    }

    if (lastLogIndex == std::numeric_limits<std::uint64_t>::max()) {
        return;
    }

    const std::uint64_t maximumNextIndex = lastLogIndex + 1;

    if (followerNextIndex > maximumNextIndex) {
        followerNextIndex = maximumNextIndex;
    }

    const std::uint64_t previousIndex =
        followerNextIndex - 1;

    std::uint64_t previousTerm = 0;

    if (previousIndex == snapshotIndex) {

        previousTerm = snapshot.lastIncludedTerm;

    } else if (previousIndex > snapshotIndex) {

        const std::uint64_t offset =
            previousIndex - snapshotIndex - 1;

        if (offset >= entries.size() ||
            entries[static_cast<std::size_t>(offset)].index != previousIndex) {
            return;
        }

        previousTerm =
            entries[static_cast<std::size_t>(offset)].term;
    }

    AppendEntriesMessage message{};

    message.from = nodeId;
    message.to = peerId;
    message.term = node.getCurrentTerm();
    message.prevLogIndex = previousIndex;
    message.prevLogTerm = previousTerm;
    message.leaderCommit = node.getCommitIndex();

    if (nextRequestId == 0) {
        nextRequestId = 1;
    }

    message.requestId = nextRequestId++;

    // Translate absolute Raft indexes into suffix-vector offsets.
    for (std::uint64_t index = followerNextIndex;
         index <= lastLogIndex;
         ++index) {

        const std::uint64_t offset =
            index - snapshotIndex - 1;

        if (offset >= entries.size() ||
            entries[static_cast<std::size_t>(offset)].index != index) {
            return;
        }

        message.entries.push_back(
            entries[static_cast<std::size_t>(offset)]
        );
    }

    const std::uint64_t sentIndex =
        message.entries.empty()
            ? previousIndex
            : message.entries.back().index;

    std::vector<char> data =
        MessageSerializer::serialize(message);

    if (data.empty() || !sendMessage(peerId, data)) {

        retryDeadline[peerId] =
            Clock::now() +
            std::chrono::milliseconds(REPLICATION_RETRY_MS);

        return;
    }

    pendingRequestId[peerId] = message.requestId;
    pendingSentIndex[peerId] = sentIndex;

    replicationDeadline[peerId] =
        Clock::now() +
        std::chrono::milliseconds(REPLICATION_RETRY_MS);

    retryDeadline.erase(peerId);

    if (readRoundActive &&
        readRoundTerm == node.getCurrentTerm() &&
        readRoundAcknowledgements.find(peerId) ==
            readRoundAcknowledgements.end()) {

        pendingReadRequestIds[peerId] =
            message.requestId;
    }
}
// Send heartbeats to every peer.
void RaftServer::sendHeartbeats() {

    if (node.getState() != NodeState::LEADER) {
        return;
    }

    for (const RaftPeer& peer : peers) {
        sendAppendEntries(peer.nodeId);
    }

    heartbeatDeadline =
        Clock::now() +
        std::chrono::milliseconds(HEARTBEAT_INTERVAL_MS);
}

// Update the leader's commit index.
void RaftServer::updateLeaderCommitIndex() {

    if (node.getState() != NodeState::LEADER) {
        return;
    }

    const std::uint64_t lastLogIndex =
        node.getLastLogIndex();

    const std::uint64_t snapshotIndex =
        node.getSnapshot().lastIncludedIndex;

    const std::vector<LogEntry>& entries =
        node.getLogEntries();

    const std::size_t totalNodes =
        peers.size() + 1;

    const std::size_t majority =
        totalNodes / 2 + 1;

    // Only entries after the snapshot boundary remain in the log.
    for (std::uint64_t index = lastLogIndex;
         index > node.getCommitIndex() &&
         index > snapshotIndex;
         --index) {

        const std::uint64_t offset =
            index - snapshotIndex - 1;

        if (offset >= entries.size() ||
            entries[static_cast<std::size_t>(offset)].index != index) {
            continue;
        }

        // Raft directly commits entries from the current term
        // only after replication on a majority.
        if (entries[static_cast<std::size_t>(offset)].term !=
            node.getCurrentTerm()) {
            continue;
        }

        std::size_t replicatedCount = 1;

        for (const RaftPeer& peer : peers) {

            auto replicated = matchIndex.find(peer.nodeId);

            if (replicated != matchIndex.end() &&
                replicated->second >= index) {
                replicatedCount++;
            }
        }

        if (replicatedCount >= majority) {

            node.advanceCommitIndex(index);

            if (node.getCommitIndex() == index) {

                auto pending = pendingClientWrites.begin();

                while (pending != pendingClientWrites.end()) {

                    if (pending->first > node.getCommitIndex()) {
                        ++pending;
                        continue;
                    }

                    for (const auto& waiter : pending->second.waiters) {

                        ClientResponse response;

                        response.requestId = waiter.requestId;
                        response.status = ClientStatus::SUCCESS;
                        response.leaderId = nodeId;
                        response.message =
                            "Write committed by a Raft majority.";

                        sendClientResponse(
                            waiter.clientSocket,
                            response
                        );
                    }

                    pending = pendingClientWrites.erase(pending);
                }

                sendHeartbeats();

                maybeCreateSnapshot();
            }

            return;
        }
    }
}
// Create a snapshot when the remaining committed log becomes large.
void RaftServer::maybeCreateSnapshot() {

    if (node.getState() != NodeState::LEADER) {
        return;
    }

    const std::uint64_t snapshotIndex =
        node.getSnapshot().lastIncludedIndex;

    const std::uint64_t appliedIndex =
        node.getLastApplied();

    const std::vector<LogEntry>& entries =
        node.getLogEntries();

    if (entries.size() < SNAPSHOT_LOG_THRESHOLD ||
        appliedIndex <= snapshotIndex) {
        return;
    }

    if (!node.createSnapshot(appliedIndex)) {
        std::cerr
            << "[Node " << nodeId
            << "] WARNING: Automatic snapshot creation failed at index "
            << appliedIndex << std::endl;
        return;
    }

    std::cout
        << "[Node " << nodeId
        << "] Created snapshot through index "
        << appliedIndex
        << ". Remaining log entries: "
        << node.getLogEntries().size()
        << std::endl;
}
// Process election and replication timers.
void RaftServer::processTimers() {

    Clock::time_point now = Clock::now();

    if (node.getState() == NodeState::LEADER) {

        // Expire requests that did not receive a response.
        for (const RaftPeer& peer : peers) {

            auto deadline =
                replicationDeadline.find(peer.nodeId);

            if (deadline != replicationDeadline.end() &&
                now >= deadline->second) {

                pendingRequestId.erase(peer.nodeId);
                pendingSentIndex.erase(peer.nodeId);
                replicationDeadline.erase(peer.nodeId);
                pendingReadRequestIds.erase(peer.nodeId);

                // The next heartbeat will retry this request.
                retryDeadline.erase(peer.nodeId);
            }
        }

        // Retry timed-out snapshot chunks independently of AppendEntries.
        for (const RaftPeer& peer : peers) {
            auto transfer =
                outgoingSnapshotTransfers.find(peer.nodeId);

            if (transfer != outgoingSnapshotTransfers.end() &&
                now >= transfer->second.deadline) {
                sendSnapshotChunk(peer.nodeId);
            }
        }

        // Retry requests whose delay has expired.
        for (const RaftPeer& peer : peers) {

            auto retry =
                retryDeadline.find(peer.nodeId);

            if (retry != retryDeadline.end() &&
                now >= retry->second) {

                sendAppendEntries(peer.nodeId);
            }
        }

        // Retry or complete pending linearizable reads.

        processReadRound();


        if (now >= heartbeatDeadline) {
            sendHeartbeats();
        }

        return;
    }

    if (now >= electionDeadline) {
        startElection();
    }
}

// Run the Raft server loop.
void RaftServer::run() {

    auto nextStatusPrint =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(3);

    while (running) {

        processIncomingMessages();

        processClientRequests();

        processTimers();

        auto now = std::chrono::steady_clock::now();

        if (now >= nextStatusPrint) {

            const char* role = "UNKNOWN";

            switch (node.getState()) {
                case NodeState::FOLLOWER:
                    role = "FOLLOWER";
                    break;

                case NodeState::CANDIDATE:
                    role = "CANDIDATE";
                    break;

                case NodeState::LEADER:
                    role = "LEADER";
                    break;
            }

            std::cout
                << "[Node " << nodeId
                << "] STATUS: " << role
                << " | Term: " << node.getCurrentTerm()
                << std::endl;

            nextStatusPrint =
                now + std::chrono::seconds(3);
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(10)
        );
    }

    // Notify clients whose writes were not committed before shutdown.
    failPendingClientWrites(
        ClientStatus::TIMEOUT,
        "Raft server stopped before the request was committed."
    );
}

// Return the node ID.
int RaftServer::getNodeId() const {
    return nodeId;
}

// Return the current Raft state.
NodeState RaftServer::getState() const {
    return node.getState();
}

// Return the current Raft term.
std::uint64_t RaftServer::getCurrentTerm() const {
    return node.getCurrentTerm();
}
