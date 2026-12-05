
#ifndef RAFT_MESSAGE_H
#define RAFT_MESSAGE_H

#include <cstdint>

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

#endif
