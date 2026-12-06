

#ifndef RAFT_MESSAGE_H
#define RAFT_MESSAGE_H

#include <cstdint>
#include <vector>

#include "raft/log_entry.h"

// Message sent by a candidate requesting a vote.
struct RequestVoteMessage {
    int from;
    int to;

    std::uint64_t term;

    std::uint64_t lastLogIndex;
    std::uint64_t lastLogTerm;
};

// Response sent by a node after checking a vote request.
struct RequestVoteResponseMessage {
    int from;
    int to;

    std::uint64_t term;

    bool voteGranted;
};

// Message sent by a leader to its followers.
// An empty entries vector represents a heartbeat.
struct AppendEntriesMessage {
    int from;
    int to;

    std::uint64_t term;

    std::uint64_t prevLogIndex;
    std::uint64_t prevLogTerm;

    // Actual log entries sent by the leader.
    std::vector<LogEntry> entries;

    // Leader's commit index.
    std::uint64_t leaderCommit;

    // Identifies this particular replication request.
    std::uint64_t requestId = 0;
};

// Response sent by a follower after processing AppendEntries.
struct AppendEntriesResponseMessage {
    int from;
    int to;

    std::uint64_t term;

    bool success;

    // Identifies the request being acknowledged.
    std::uint64_t requestId = 0;

    // Highest log index confirmed by this response.
    std::uint64_t matchIndex = 0;
};

#endif
