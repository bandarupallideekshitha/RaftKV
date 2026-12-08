
#ifndef MESSAGE_SERIALIZER_H
#define MESSAGE_SERIALIZER_H

#include <string>
#include <vector>

#include "network/raft_message.h"

// Converts Raft messages into bytes and back.
class MessageSerializer {
public:
    // RequestVote
    static std::vector<char> serialize(
        const RequestVoteMessage& message
    );

    static bool deserialize(
        const std::vector<char>& data,
        RequestVoteMessage& message
    );

    // RequestVote response
    static std::vector<char> serialize(
        const RequestVoteResponseMessage& message
    );

    static bool deserialize(
        const std::vector<char>& data,
        RequestVoteResponseMessage& message
    );

    // AppendEntries
    static std::vector<char> serialize(
        const AppendEntriesMessage& message
    );

    static bool deserialize(
        const std::vector<char>& data,
        AppendEntriesMessage& message
    );

    // AppendEntries response
    static std::vector<char> serialize(
        const AppendEntriesResponseMessage& message
    );

    static bool deserialize(
        const std::vector<char>& data,
        AppendEntriesResponseMessage& message
    );
    // InstallSnapshot
    static std::vector<char> serialize(
        const InstallSnapshotMessage& message
    );

    static bool deserialize(
        const std::vector<char>& data,
        InstallSnapshotMessage& message
    );

    // InstallSnapshot response
    static std::vector<char> serialize(
        const InstallSnapshotResponseMessage& message
    );

    static bool deserialize(
        const std::vector<char>& data,
        InstallSnapshotResponseMessage& message
    );

    // Snapshot payload encoding, without an outer network message header.
    static std::vector<char> serializeSnapshotPayload(
        const RaftSnapshot& snapshot
    );

    static bool deserializeSnapshotPayload(
        const std::vector<char>& data,
        RaftSnapshot& snapshot
    );

    // Chunked snapshot transfer messages.
    static std::vector<char> serialize(
        const InstallSnapshotChunkMessage& message
    );

    static bool deserialize(
        const std::vector<char>& data,
        InstallSnapshotChunkMessage& message
    );

    static std::vector<char> serialize(
        const InstallSnapshotChunkResponseMessage& message
    );

    static bool deserialize(
        const std::vector<char>& data,
        InstallSnapshotChunkResponseMessage& message
    );
};

#endif