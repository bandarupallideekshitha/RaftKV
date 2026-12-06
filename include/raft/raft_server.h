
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
    AppendEntriesResponseMessage
>;

// Runs one independent Raft node using real TCP communication.
class RaftServer {
private:

    // This server's node ID.
    int nodeId;

    // This node's Raft state and persistent storage.
    RaftNode node;

    // TCP communication.
    TcpNetwork network;

    // Other nodes in the cluster.
    std::vector<RaftPeer> peers;

    // Incoming messages waiting to be processed.
    std::queue<IncomingRaftMessage> incomingMessages;

    // Protects the incoming message queue.
    std::mutex messageMutex;

    // Background thread for receiving TCP messages.
    std::thread receiverThread;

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

    // Randomized election timeout generator.
    std::mt19937 randomEngine;

    // Receives TCP messages in the background.
    void receiveMessages();

    // Processes incoming messages on the main thread.
    void processIncomingMessages();

    // Starts a new leader election.
    void startElection();

    // Checks whether the election has received enough votes.
    bool hasMajority() const;

    // Resets the randomized election timeout.
    void resetElectionDeadline();

    // Handles election and heartbeat deadlines.
    void processTimers();

    // Sends messages to another node.
    bool sendMessage(
        int destinationNodeId,
        const std::vector<char>& message
    );

    // Checks whether a node ID belongs to a configured peer.
    bool isKnownPeer(int peerId) const;

    // Clears replication tracking when leadership changes.
    void resetReplicationState();

    // Processes an incoming RequestVote message.
    void handleRequestVote(
        const RequestVoteMessage& message
    );

    // Processes an incoming vote response.
    void handleRequestVoteResponse(
        const RequestVoteResponseMessage& message
    );

    // Processes incoming AppendEntries.
    void handleAppendEntries(
        const AppendEntriesMessage& message
    );

    // Processes an AppendEntries response.
    void handleAppendEntriesResponse(
        const AppendEntriesResponseMessage& message
    );

    // Sends vote requests to all peers.
    void sendVoteRequests();

    // Sends heartbeats and log entries to followers.
    void sendAppendEntries(int peerId);

    // Sends heartbeats to all peers.
    void sendHeartbeats();

    // Updates the leader's commit index using replication results.
    void updateLeaderCommitIndex();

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

    // Stops the server and joins its receiver thread.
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
