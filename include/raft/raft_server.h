
#ifndef RAFT_SERVER_H
#define RAFT_SERVER_H

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <queue>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <variant>
#include <vector>

#include "client/client_message.h"
#include "client/client_network.h"
#include "network/tcp_network.h"
#include "raft/raft_node.h"

// Represents another Raft node in the cluster.
struct RaftPeer {
    int nodeId;
    std::string host;
    int port;
};

// Holds any supported incoming Raft message.
using IncomingRaftMessage = std::variant<
    RequestVoteMessage,
    RequestVoteResponseMessage,
    AppendEntriesMessage,
    AppendEntriesResponseMessage,
    InstallSnapshotMessage,
    InstallSnapshotResponseMessage,
    InstallSnapshotChunkMessage,
    InstallSnapshotChunkResponseMessage>;

struct IncomingSnapshotTransfer {
    std::uint64_t transferId = 0;
    std::uint64_t lastIncludedIndex = 0;
    std::uint64_t lastIncludedTerm = 0;
    std::uint64_t totalSize = 0;
    std::uint64_t checksum = 0;
    std::uint32_t totalChunks = 0;
    std::vector<std::vector<char>> chunks;
    std::vector<bool> received;
    std::uint32_t receivedCount = 0;
    std::uint64_t receivedBytes = 0;
    bool installed = false;
};

struct OutgoingSnapshotTransfer {
    std::uint64_t transferId = 0;
    std::uint64_t lastIncludedIndex = 0;
    std::uint64_t lastIncludedTerm = 0;
    std::uint64_t checksum = 0;
    std::uint32_t totalChunks = 0;
    std::uint32_t nextChunkIndex = 0;
    std::vector<char> payload;
    std::chrono::steady_clock::time_point deadline;
};

// Holds a received client request and its open TCP connection.
struct IncomingClientRequest {
    ClientRequest request;
    SOCKET clientSocket = INVALID_SOCKET;
};

// Holds a client waiting for its Raft write to be committed.
struct PendingClientWriteWaiter {
    SOCKET clientSocket = INVALID_SOCKET;
    std::uint64_t requestId = 0;
};

// Multiple client connections may wait for the same Raft log entry.
struct PendingClientWrite {
    std::vector<PendingClientWriteWaiter> waiters;
};

// Holds a client waiting for a quorum-confirmed read.
struct PendingClientRead {
    SOCKET clientSocket = INVALID_SOCKET;
    std::uint64_t requestId = 0;
    std::string key;
};

// Runs one independent Raft node using real TCP communication.
class RaftServer {
private:

    int nodeId;

    // This node's Raft state and persistent storage.
    RaftNode node;

    // TCP communication.
    TcpNetwork network;

    // Separate TCP listener for application clients.
    ClientNetwork clientNetwork;

    // Other nodes in the cluster.
    std::vector<RaftPeer> peers;

    // Incoming messages waiting to be processed.
    std::queue<IncomingRaftMessage> incomingMessages;

    // Protects the incoming message queue.
    std::mutex messageMutex;

    // Background thread for receiving TCP messages.
    std::thread receiverThread;

    // Background thread for receiving client requests.
    std::thread clientReceiverThread;

    // Incoming client requests waiting for processing.
    std::queue<IncomingClientRequest> incomingClientRequests;

    // Protects the incoming client request queue.
    std::mutex clientMessageMutex;

    // Controls whether the server is running.
    std::atomic<bool> running;

    // Tracks votes received during an election.
    std::set<int> votesReceived;

    // Tracks the next log index to send to each follower.
    std::map<int, std::uint64_t> nextIndex;

    // Tracks the highest log index replicated on each follower.
    std::map<int, std::uint64_t> matchIndex;

    // Tracks the request currently awaiting a response.
    std::map<int, std::uint64_t> pendingRequestId;

    // Tracks the highest index sent in each pending request.
    std::map<int, std::uint64_t> pendingSentIndex;

    // Identifies each new AppendEntries request.
    std::uint64_t nextRequestId;

    // Identifies each chunked snapshot transfer.
    std::uint64_t nextSnapshotTransferId = 1;

    // Identifies the current known leader.
    int leaderId;

    // Election timeout and heartbeat timing.
    using Clock = std::chrono::steady_clock;

    Clock::time_point electionDeadline;
    Clock::time_point heartbeatDeadline;

    // Tracks the timeout for each pending replication request.
    std::map<int, Clock::time_point> replicationDeadline;

    // Tracks when a failed replication attempt may be retried.
    std::map<int, Clock::time_point> retryDeadline;

    // Snapshot transfers currently being sent to followers.
    std::map<int, OutgoingSnapshotTransfer> outgoingSnapshotTransfers;

    // Snapshot transfers currently being assembled from leaders.
    std::map<int, IncomingSnapshotTransfer> incomingSnapshotTransfers;

    // Client connections waiting for their log entries to commit.
    std::map<std::uint64_t, PendingClientWrite> pendingClientWrites;

    // Clients waiting for a fresh quorum confirmation before a GET.
    std::vector<PendingClientRead> pendingClientReads;

    // State of the currently active read-confirmation round.
    bool readRoundActive = false;
    std::uint64_t readRoundTerm = 0;
    std::uint64_t readRoundCommitIndex = 0;
    Clock::time_point readRoundDeadline;

    // Fresh acknowledgements received during the active read round.
    std::set<int> readRoundAcknowledgements;

    // Exact AppendEntries request IDs associated with read confirmation.
    std::map<int, std::uint64_t> pendingReadRequestIds;
    // Randomized election timeout generator.
    std::mt19937 randomEngine;

    void receiveMessages();

    void receiveClientRequests();

    void processClientRequests();

    void processIncomingMessages();

    void startElection();

    bool hasMajority() const;

    void resetElectionDeadline();

    void processTimers();

    bool sendMessage(
        int destinationNodeId,
        const std::vector<char>& message
    );

    bool isKnownPeer(int peerId) const;

    void resetReplicationState();
    bool appendLeaderNoOp();

    void handleRequestVote(
        const RequestVoteMessage& message
    );

    void handleRequestVoteResponse(
        const RequestVoteResponseMessage& message
    );

    void handleAppendEntries(
        const AppendEntriesMessage& message
    );

    void handleAppendEntriesResponse(
        const AppendEntriesResponseMessage& message
    );
    void handleInstallSnapshot(
        const InstallSnapshotMessage& message
    );

    void handleInstallSnapshotResponse(
        const InstallSnapshotResponseMessage& message
    );

    void handleInstallSnapshotChunk(
        const InstallSnapshotChunkMessage& message
    );

    void handleInstallSnapshotChunkResponse(
        const InstallSnapshotChunkResponseMessage& message
    );

    void sendSnapshotChunk(int peerId);

    void sendVoteRequests();

    void sendInstallSnapshot(int peerId);

    void sendAppendEntries(int peerId);

    void sendHeartbeats();

    void updateLeaderCommitIndex();
    void maybeCreateSnapshot();

    void sendClientResponse(
        SOCKET clientSocket,
        const ClientResponse& response
    );

    void failPendingClientWrites(
        ClientStatus status,
        const std::string& message
    );

    void startOrJoinReadRound(const IncomingClientRequest& incoming);

    void processReadRound();

    void completePendingClientReads();

    void failPendingClientReads(
        ClientStatus status,
        const std::string& message
    );
public:

    RaftServer(
        int id,
        int port,
        const std::string& persistenceFile
    );

    ~RaftServer();

    // Prevent copying a server.
    RaftServer(const RaftServer&) = delete;
    RaftServer& operator=(const RaftServer&) = delete;

    // Adds another node to the cluster configuration.
    void addPeer(
        int peerId,
        const std::string& host,
        int port
    );

    // Starts the TCP server and receiver thread.
    bool start();

    // Requests the main processing loop to exit.
    void requestStop();

    // Stops the TCP server and joins its receiver thread.
    void stop();

    // Runs the main Raft processing loop.
    void run();

    // Returns this node's ID.
    int getNodeId() const;

    // Returns the current Raft state.
    NodeState getState() const;

    // Returns the current Raft term.
    std::uint64_t getCurrentTerm() const;
};

#endif
