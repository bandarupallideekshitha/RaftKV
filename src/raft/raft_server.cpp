

#include "raft/raft_server.h"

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

    running = true;

    resetElectionDeadline();

    heartbeatDeadline =
        Clock::now() +
        std::chrono::milliseconds(HEARTBEAT_INTERVAL_MS);

    try {
        receiverThread =
            std::thread(&RaftServer::receiveMessages, this);
    }
    catch (...) {
        running = false;
        network.stop();
        throw;
    }

    return true;
}

// Request the main Raft processing loop to exit.
void RaftServer::requestStop() {
    running = false;
}

// Stop the TCP server safely.
void RaftServer::stop() {

    requestStop();

    if (receiverThread.joinable()) {
        receiverThread.join();
    }

    network.stop();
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
            continue;
        }

        {
            std::lock_guard<std::mutex> lock(messageMutex);

            incomingMessages.push(std::move(incoming));
        }
    }
}

// Process messages on the main thread.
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
    catch (const std::exception&) {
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

        sendHeartbeats();
    }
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

        resetReplicationState();
        leaderId = -1;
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

        resetReplicationState();

        votesReceived.clear();

        leaderId = -1;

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

    sendHeartbeats();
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

        resetReplicationState();

        leaderId = -1;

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

        updateLeaderCommitIndex();
    }
    else {

        // The follower rejected this log position.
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

// Send AppendEntries to a follower.
void RaftServer::sendAppendEntries(int peerId) {

    if (node.getState() != NodeState::LEADER ||
        !isKnownPeer(peerId)) {

        return;
    }

    // Only one request may be outstanding per follower.
    if (pendingRequestId.find(peerId) !=
        pendingRequestId.end()) {

        return;
    }

    // Respect the retry delay after a failure.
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

    if (followerNextIndex == 0) {
        followerNextIndex = 1;
    }

    const std::vector<LogEntry>& entries =
        node.getLogEntries();

    if (followerNextIndex > entries.size() + 1) {
        followerNextIndex = entries.size() + 1;
    }

    const std::uint64_t previousIndex =
        followerNextIndex - 1;

    std::uint64_t previousTerm = 0;

    if (previousIndex > 0) {

        if (previousIndex > entries.size()) {
            return;
        }

        previousTerm =
            entries[previousIndex - 1].term;
    }

    AppendEntriesMessage message{};

    message.from = nodeId;
    message.to = peerId;
    message.term = node.getCurrentTerm();

    message.prevLogIndex = previousIndex;
    message.prevLogTerm = previousTerm;

    message.leaderCommit = node.getCommitIndex();

    // Generate a nonzero request ID.
    if (nextRequestId == 0) {
        nextRequestId = 1;
    }

    message.requestId = nextRequestId++;

    // Include entries starting at nextIndex.
    for (
        std::uint64_t index = followerNextIndex;
        index <= entries.size();
        index++
    ) {

        message.entries.push_back(
            entries[index - 1]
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

    // Record the request only after the TCP send succeeds.
    pendingRequestId[peerId] = message.requestId;
    pendingSentIndex[peerId] = sentIndex;

    replicationDeadline[peerId] =
        Clock::now() +
        std::chrono::milliseconds(REPLICATION_RETRY_MS);

    retryDeadline.erase(peerId);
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

    const std::size_t totalNodes =
        peers.size() + 1;

    const std::size_t majority =
        totalNodes / 2 + 1;

    // Check the newest entries first.
    for (
        std::uint64_t index = lastLogIndex;
        index > node.getCommitIndex();
        index--
    ) {

        const std::vector<LogEntry>& entries =
            node.getLogEntries();

        if (index == 0 || index > entries.size()) {
            continue;
        }

        // Raft only directly commits entries from
        // the current term using majority replication.
        if (entries[index - 1].term !=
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

            // Verify that persistence succeeded.
            if (node.getCommitIndex() == index) {

                // Inform followers of the new commit index.
                sendHeartbeats();
            }

            return;
        }
    }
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

                // The next heartbeat will retry this request.
                retryDeadline.erase(peer.nodeId);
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
