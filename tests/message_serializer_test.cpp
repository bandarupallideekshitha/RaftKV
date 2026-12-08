

#include "network/message_serializer.h"

#include <iostream>
#include <vector>

int passed = 0;
int failed = 0;

void check(const std::string& description, bool condition) {
    if (condition) {
        std::cout << "[PASS] " << description << '\n';
        passed++;
    } else {
        std::cout << "[FAIL] " << description << '\n';
        failed++;
    }
}

int main() {
    std::cout << "===== Message Serializer Tests =====\n\n";

    // Test 1: RequestVote
    RequestVoteMessage vote{
        1, 2, 5, 10, 4
    };

    auto voteData = MessageSerializer::serialize(vote);
    RequestVoteMessage restoredVote{};

    check(
        "RequestVote serialization and deserialization",
        !voteData.empty() &&
        MessageSerializer::deserialize(voteData, restoredVote) &&
        restoredVote.from == vote.from &&
        restoredVote.to == vote.to &&
        restoredVote.term == vote.term &&
        restoredVote.lastLogIndex == vote.lastLogIndex &&
        restoredVote.lastLogTerm == vote.lastLogTerm
    );

    // Test 2: RequestVoteResponse
    RequestVoteResponseMessage voteResponse{
        2, 1, 5, true
    };

    auto voteResponseData =
        MessageSerializer::serialize(voteResponse);

    RequestVoteResponseMessage restoredVoteResponse{};

    check(
        "RequestVoteResponse serialization and deserialization",
        !voteResponseData.empty() &&
        MessageSerializer::deserialize(
            voteResponseData,
            restoredVoteResponse
        ) &&
        restoredVoteResponse.from == voteResponse.from &&
        restoredVoteResponse.to == voteResponse.to &&
        restoredVoteResponse.term == voteResponse.term &&
        restoredVoteResponse.voteGranted ==
            voteResponse.voteGranted
    );

    // Test 3: AppendEntries with log entries and request ID
    AppendEntriesMessage append;

    append.from = 1;
    append.to = 2;
    append.term = 6;
    append.prevLogIndex = 2;
    append.prevLogTerm = 5;
    append.leaderCommit = 2;
    append.requestId = 12345;

    append.entries.push_back({
        3, 6, LogOperation::PUT, "name", "Alice"
    });

    append.entries.push_back({
        4, 6, LogOperation::DELETE, "age", ""
    });

    append.entries[0].clientId = "client-test";
    append.entries[0].requestId = 42;

    auto appendData = MessageSerializer::serialize(append);
    AppendEntriesMessage restoredAppend;

    check(
        "AppendEntries serialization and deserialization",
        !appendData.empty() &&
        MessageSerializer::deserialize(
            appendData,
            restoredAppend
        ) &&
        restoredAppend.from == append.from &&
        restoredAppend.to == append.to &&
        restoredAppend.term == append.term &&
        restoredAppend.prevLogIndex == append.prevLogIndex &&
        restoredAppend.prevLogTerm == append.prevLogTerm &&
        restoredAppend.leaderCommit == append.leaderCommit &&
        restoredAppend.requestId == append.requestId &&
        restoredAppend.entries.size() == 2 &&
        restoredAppend.entries[0].key == "name" &&
        restoredAppend.entries[0].value == "Alice" &&
        restoredAppend.entries[0].clientId == "client-test" &&
        restoredAppend.entries[0].requestId == 42 &&
        restoredAppend.entries[1].operation == LogOperation::DELETE &&
        restoredAppend.entries[1].clientId.empty() &&
        restoredAppend.entries[1].requestId == 0
    );

    // Test 4: Empty AppendEntries heartbeat
    AppendEntriesMessage heartbeat;

    heartbeat.from = 1;
    heartbeat.to = 3;
    heartbeat.term = 7;
    heartbeat.requestId = 9876;

    auto heartbeatData =
        MessageSerializer::serialize(heartbeat);

    AppendEntriesMessage restoredHeartbeat;

    check(
        "Empty AppendEntries heartbeat serialization",
        !heartbeatData.empty() &&
        MessageSerializer::deserialize(
            heartbeatData,
            restoredHeartbeat
        ) &&
        restoredHeartbeat.entries.empty() &&
        restoredHeartbeat.requestId == heartbeat.requestId
    );

    // Test 5: AppendEntriesResponse with request ID and match index
    AppendEntriesResponseMessage appendResponse{
        2, 1, 6, true, 12345, 4
    };

    auto responseData =
        MessageSerializer::serialize(appendResponse);

    AppendEntriesResponseMessage restoredResponse{};

    check(
        "AppendEntriesResponse serialization and deserialization",
        !responseData.empty() &&
        MessageSerializer::deserialize(
            responseData,
            restoredResponse
        ) &&
        restoredResponse.from == appendResponse.from &&
        restoredResponse.to == appendResponse.to &&
        restoredResponse.term == appendResponse.term &&
        restoredResponse.success == appendResponse.success &&
        restoredResponse.requestId == appendResponse.requestId &&
        restoredResponse.matchIndex == appendResponse.matchIndex
    );

    // Test 6: Reject empty input.
    std::vector<char> emptyData;

    check(
        "Reject empty serialized data",
        !MessageSerializer::deserialize(
            emptyData,
            restoredVote
        )
    );

    // Test 7: Reject truncated message.
    auto truncatedData = voteData;
    truncatedData.pop_back();

    check(
        "Reject truncated RequestVote message",
        !MessageSerializer::deserialize(
            truncatedData,
            restoredVote
        )
    );

    // Test 8: Reject the wrong message type.
    check(
        "Reject incorrect message type",
        !MessageSerializer::deserialize(
            voteResponseData,
            restoredVote
        )
    );

    // Test 9: Reject extra trailing bytes.
    auto extraData = voteData;
    extraData.push_back('X');

    check(
        "Reject unexpected trailing bytes",
        !MessageSerializer::deserialize(
            extraData,
            restoredVote
        )
    );

    // Test 10: Reject invalid node IDs during serialization.
    RequestVoteMessage invalidVote{
        0, 2, 5, 10, 4
    };

    check(
        "Reject invalid node ID",
        MessageSerializer::serialize(invalidVote).empty()
    );

    // Test 11: Reject invalid boolean values.
    auto invalidBoolean = voteResponseData;
    invalidBoolean.back() = 2;

    check(
        "Reject invalid boolean value",
        !MessageSerializer::deserialize(
            invalidBoolean,
            restoredVoteResponse
        )
    );

    // Test 12: NOOP log entry serialization and deserialization.
    AppendEntriesMessage noopMessage;

    noopMessage.from = 1;
    noopMessage.to = 2;
    noopMessage.term = 7;
    noopMessage.prevLogIndex = 0;
    noopMessage.prevLogTerm = 0;
    noopMessage.entries.push_back({
        1, 7, LogOperation::NOOP, "", ""
    });
    noopMessage.requestId = 9876;

    auto noopData = MessageSerializer::serialize(noopMessage);
    AppendEntriesMessage restoredNoop{};

    check(
        "NOOP log entry serialization and deserialization",
        !noopData.empty() &&
        MessageSerializer::deserialize(noopData, restoredNoop) &&
        restoredNoop.entries.size() == 1 &&
        restoredNoop.entries[0].operation == LogOperation::NOOP &&
        restoredNoop.entries[0].key.empty() &&
        restoredNoop.entries[0].value.empty() &&
        restoredNoop.requestId == noopMessage.requestId
    );

    // Test 13: Reject incomplete client request metadata.
    AppendEntriesMessage invalidMetadata = append;
    invalidMetadata.entries[0].requestId = 0;
    invalidMetadata.entries[0].clientId = "client-test";

    check(
        "Reject incomplete client request metadata",
        MessageSerializer::serialize(invalidMetadata).empty()
    );


    // Test 14: InstallSnapshot serialization and deserialization.
    InstallSnapshotMessage snapshotMessage;

    snapshotMessage.from = 1;
    snapshotMessage.to = 2;
    snapshotMessage.term = 8;
    snapshotMessage.requestId = 4567;

    snapshotMessage.snapshot.lastIncludedIndex = 3;
    snapshotMessage.snapshot.lastIncludedTerm = 2;

    snapshotMessage.snapshot.keyValues.emplace(
        "name", "Alice"
    );

    snapshotMessage.snapshot.keyValues.emplace(
        "city", "Hyderabad"
    );

    LogEntry snapshotEntry1{
        1, 2, LogOperation::PUT, "name", "Alice"
    };
    snapshotEntry1.clientId = "snapshot-client";
    snapshotEntry1.requestId = 101;

    LogEntry snapshotEntry2{
        2, 2, LogOperation::PUT, "city", "Hyderabad"
    };
    snapshotEntry2.clientId = "snapshot-client";
    snapshotEntry2.requestId = 102;

    snapshotMessage.snapshot.deduplicationEntries.push_back(
        snapshotEntry1
    );

    snapshotMessage.snapshot.deduplicationEntries.push_back(
        snapshotEntry2
    );

    auto snapshotData =
        MessageSerializer::serialize(snapshotMessage);

    InstallSnapshotMessage restoredSnapshot{};

    check(
        "InstallSnapshot snapshot round-trip",
        !snapshotData.empty() &&
        MessageSerializer::deserialize(
            snapshotData,
            restoredSnapshot
        ) &&
        restoredSnapshot.from == snapshotMessage.from &&
        restoredSnapshot.to == snapshotMessage.to &&
        restoredSnapshot.term == snapshotMessage.term &&
        restoredSnapshot.requestId == snapshotMessage.requestId &&
        restoredSnapshot.snapshot.lastIncludedIndex == 3 &&
        restoredSnapshot.snapshot.lastIncludedTerm == 2 &&
        restoredSnapshot.snapshot.keyValues.size() == 2 &&
        restoredSnapshot.snapshot.keyValues.at("name") == "Alice" &&
        restoredSnapshot.snapshot.keyValues.at("city") == "Hyderabad" &&
        restoredSnapshot.snapshot.deduplicationEntries.size() == 2 &&
        restoredSnapshot.snapshot.deduplicationEntries[0].clientId ==
            "snapshot-client" &&
        restoredSnapshot.snapshot.deduplicationEntries[0].requestId ==
            101 &&
        restoredSnapshot.snapshot.deduplicationEntries[1].requestId ==
            102
    );

    // Test 15: InstallSnapshotResponse serialization and deserialization.
    InstallSnapshotResponseMessage snapshotResponse{
        2, 1, 8, true, 4567, 3
    };

    auto snapshotResponseData =
        MessageSerializer::serialize(snapshotResponse);

    InstallSnapshotResponseMessage restoredSnapshotResponse{};

    check(
        "InstallSnapshotResponse serialization and deserialization",
        !snapshotResponseData.empty() &&
        MessageSerializer::deserialize(
            snapshotResponseData,
            restoredSnapshotResponse
        ) &&
        restoredSnapshotResponse.from == snapshotResponse.from &&
        restoredSnapshotResponse.to == snapshotResponse.to &&
        restoredSnapshotResponse.term == snapshotResponse.term &&
        restoredSnapshotResponse.success ==
            snapshotResponse.success &&
        restoredSnapshotResponse.requestId ==
            snapshotResponse.requestId &&
        restoredSnapshotResponse.lastIncludedIndex ==
            snapshotResponse.lastIncludedIndex
    );

    // Test 16: Reject a snapshot with an invalid boundary.
    InstallSnapshotMessage invalidSnapshot = snapshotMessage;
    invalidSnapshot.snapshot.lastIncludedIndex = 0;

    check(
        "Reject snapshot with zero last included index",
        MessageSerializer::serialize(invalidSnapshot).empty()
    );

    // Test 17: Reject duplicate client request identities.
    InstallSnapshotMessage duplicateSnapshot = snapshotMessage;

    LogEntry duplicateEntry{
        3, 2, LogOperation::PUT, "department", "AI&DS"
    };

    duplicateEntry.clientId = "snapshot-client";
    duplicateEntry.requestId = 101;

    duplicateSnapshot.snapshot.deduplicationEntries.push_back(
        duplicateEntry
    );

    check(
        "Reject duplicate snapshot deduplication identity",
        MessageSerializer::serialize(duplicateSnapshot).empty()
    );

    // Test 18: Reject a snapshot exceeding the 10 MB message limit.
    InstallSnapshotMessage oversizedSnapshot = snapshotMessage;
    oversizedSnapshot.snapshot.keyValues.clear();

    const std::string largeValue(1024 * 1024, 'x');

    for (int i = 0; i < 11; i++) {
        oversizedSnapshot.snapshot.keyValues.emplace(
            "large-key-" + std::to_string(i),
            largeValue
        );
    }

    check(
        "Reject snapshot exceeding the 10 MB message limit",
        MessageSerializer::serialize(oversizedSnapshot).empty()
    );

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << '\n';
    std::cout << "Failed: " << failed << '\n';

    return failed == 0 ? 0 : 1;
}
