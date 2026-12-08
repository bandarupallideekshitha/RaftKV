
#include <iostream>
#include <string>
#include <cstdio>
#include <fstream>

#include "storage/raft_storage.h"

int main() {

    int passed = 0;
    int failed = 0;

    auto check = [&](const std::string& testName, bool condition) {

        if (condition) {
            std::cout << "[PASS] " << testName << "\n";
            passed++;
        } else {
            std::cout << "[FAIL] " << testName << "\n";
            failed++;
        }
    };

    std::cout << "===== Raft Storage Tests =====\n\n";

    const std::string filename = "raft_storage_test.db";

    std::remove(filename.c_str());
    std::remove((filename + ".tmp").c_str());

    RaftStorage storage(filename);

    // Test 1: Save an empty Raft state.
    PersistentRaftState emptyState;

    check(
        "Save empty Raft state",
        storage.save(emptyState)
    );

    // Test 2: Load the empty Raft state.
    PersistentRaftState loadedState;

    check(
        "Load empty Raft state",
        storage.load(loadedState)
    );

    check(
        "Verify empty state metadata",
        loadedState.currentTerm == 0 &&
        loadedState.votedFor == -1 &&
        loadedState.logEntries.empty()
    );

    // Test 3: Save a state containing log entries.
    PersistentRaftState originalState;

    originalState.currentTerm = 3;
    originalState.votedFor = 2;

    originalState.logEntries.push_back({
        1, 1, LogOperation::PUT, "name", "Alice", "client-test", 42
    });

    originalState.logEntries.push_back({
        2, 2, LogOperation::PUT, "college name", "BVRIT Narsapur"
    });

    originalState.logEntries.push_back({
        3, 3, LogOperation::DELETE, "old key", ""
    });

    originalState.logEntries.push_back({
        4, 3, LogOperation::NOOP, "", ""
    });

    check(
        "Save Raft state with multiple log entries",
        storage.save(originalState)
    );

    // Test 4: Load the saved state.
    PersistentRaftState recoveredState;

    check(
        "Load saved Raft state",
        storage.load(recoveredState)
    );

    // Test 5: Verify metadata.
    check(
        "Recover current term",
        recoveredState.currentTerm == 3
    );

    check(
        "Recover votedFor",
        recoveredState.votedFor == 2
    );

    // Test 6: Verify log entries.
    check(
        "Recover all four log entries",
        recoveredState.logEntries.size() == 4
    );

    check(
        "Recover first log entry",
        recoveredState.logEntries.size() >= 1 &&
        recoveredState.logEntries[0].key == "name" &&
        recoveredState.logEntries[0].value == "Alice" &&
        recoveredState.logEntries[0].clientId == "client-test" &&
        recoveredState.logEntries[0].requestId == 42
    );

    check(
        "Recover spaces in key and value",
        recoveredState.logEntries.size() >= 2 &&
        recoveredState.logEntries[1].key == "college name" &&
        recoveredState.logEntries[1].value == "BVRIT Narsapur"
    );

    check(
        "Recover DELETE operation",
        recoveredState.logEntries.size() >= 3 &&
        recoveredState.logEntries[2].operation == LogOperation::DELETE
    );

    check(
        "Recover NOOP operation",
        recoveredState.logEntries.size() >= 4 &&
        recoveredState.logEntries[3].operation == LogOperation::NOOP &&
        recoveredState.logEntries[3].key.empty() &&
        recoveredState.logEntries[3].value.empty()
    );

    // Test 7: Reject an invalid state.
    PersistentRaftState invalidState;

    invalidState.currentTerm = 2;

    invalidState.logEntries.push_back({
        1, 3, LogOperation::PUT, "key", "value"
    });

    check(
        "Reject log entry with term greater than current term",
        !storage.save(invalidState)
    );

    // Test 8: Reject an empty key.
    PersistentRaftState emptyKeyState;

    emptyKeyState.currentTerm = 1;

    emptyKeyState.logEntries.push_back({
        1, 1, LogOperation::PUT, "", "value"
    });

    check(
        "Reject log entry with empty key",
        !storage.save(emptyKeyState)
    );

    // Test 9: Load legacy version 1 storage.
    const std::string version1File = "raft_storage_v1_test.db";

    {
        std::ofstream legacy(version1File);
        legacy << "RAFTKV_STATE 1\n";
        legacy << "3 2 1\n";
        legacy << "1 1 PUT \"legacy-key\" \"legacy-value\"\n";
    }

    PersistentRaftState version1State;

    check(
        "Load legacy version 1 storage",
        RaftStorage(version1File).load(version1State)
    );

    check(
        "Recover version 1 entry without client metadata",
        version1State.commitIndex == 0 &&
        version1State.logEntries.size() == 1 &&
        version1State.logEntries[0].clientId.empty() &&
        version1State.logEntries[0].requestId == 0
    );

    // Test 10: Load legacy version 2 storage.
    const std::string version2File = "raft_storage_v2_test.db";

    {
        std::ofstream legacy(version2File);
        legacy << "RAFTKV_STATE 2\n";
        legacy << "3 2 1 1\n";
        legacy << "1 1 PUT \"legacy-key\" \"legacy-value\"\n";
    }

    PersistentRaftState version2State;

    check(
        "Load legacy version 2 storage",
        RaftStorage(version2File).load(version2State)
    );

    check(
        "Recover version 2 commit index and legacy metadata",
        version2State.commitIndex == 1 &&
        version2State.logEntries.size() == 1 &&
        version2State.logEntries[0].clientId.empty() &&
        version2State.logEntries[0].requestId == 0
    );
    // Test 9: Failed load must preserve existing state.
    PersistentRaftState preservedState;

    preservedState.currentTerm = 99;
    preservedState.votedFor = 7;

    check(
        "Reject loading a missing file",
        !RaftStorage("missing_raft_state.db").load(preservedState)
    );

    check(
        "Preserve state after failed load",
        preservedState.currentTerm == 99 &&
        preservedState.votedFor == 7
    );

    // Test 11: Save and recover a version 4 snapshot.
    const std::string snapshotFile = "raft_storage_snapshot_test.db";

    PersistentRaftState snapshotState;

    snapshotState.currentTerm = 3;
    snapshotState.votedFor = 2;
    snapshotState.commitIndex = 3;

    snapshotState.snapshot.lastIncludedIndex = 2;
    snapshotState.snapshot.lastIncludedTerm = 2;

    snapshotState.snapshot.keyValues["name"] = "Alice";
    snapshotState.snapshot.keyValues["college"] = "BVRIT Narsapur";

    snapshotState.snapshot.deduplicationEntries.push_back({
        1, 1, LogOperation::PUT,
        "name", "Alice", "client-test", 42
    });

    snapshotState.logEntries.push_back({
        3, 3, LogOperation::PUT,
        "department", "AI&DS", "client-test", 43
    });

    RaftStorage snapshotStorage(snapshotFile);

    check(
        "Save version 4 snapshot with remaining log",
        snapshotStorage.save(snapshotState)
    );

    PersistentRaftState recoveredSnapshot;

    check(
        "Load version 4 snapshot",
        snapshotStorage.load(recoveredSnapshot)
    );

    check(
        "Recover snapshot boundary",
        recoveredSnapshot.snapshot.lastIncludedIndex == 2 &&
        recoveredSnapshot.snapshot.lastIncludedTerm == 2
    );

    check(
        "Recover snapshot key-value data",
        recoveredSnapshot.snapshot.keyValues.size() == 2 &&
        recoveredSnapshot.snapshot.keyValues.at("name") == "Alice" &&
        recoveredSnapshot.snapshot.keyValues.at("college") == "BVRIT Narsapur"
    );

    check(
        "Recover compacted client deduplication record",
        recoveredSnapshot.snapshot.deduplicationEntries.size() == 1 &&
        recoveredSnapshot.snapshot.deduplicationEntries[0].clientId == "client-test" &&
        recoveredSnapshot.snapshot.deduplicationEntries[0].requestId == 42
    );

    check(
        "Recover remaining log using absolute index",
        recoveredSnapshot.logEntries.size() == 1 &&
        recoveredSnapshot.logEntries[0].index == 3 &&
        recoveredSnapshot.logEntries[0].key == "department"
    );

    check(
        "Recover snapshot commit index",
        recoveredSnapshot.commitIndex == 3
    );

    // Test 12: Reject a commit index below the snapshot boundary.
    PersistentRaftState invalidSnapshotState = snapshotState;
    invalidSnapshotState.commitIndex = 1;

    check(
        "Reject commit index below snapshot boundary",
        !snapshotStorage.save(invalidSnapshotState)
    );

    std::remove(snapshotFile.c_str());
    std::remove((snapshotFile + ".tmp").c_str());
    // Clean up test files.
    std::remove(filename.c_str());
    std::remove((filename + ".tmp").c_str());
    std::remove("raft_storage_v1_test.db");
    std::remove("raft_storage_v2_test.db");

    std::cout << "\n===== Test Summary =====\n";
    std::cout << "Passed: " << passed << "\n";
    std::cout << "Failed: " << failed << "\n";

    return failed == 0 ? 0 : 1;
}
