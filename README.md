# RaftKV

**A Distributed Key-Value Store Built with C++ and the Raft Consensus Algorithm**

RaftKV is a distributed key-value storage system developed in C++17. It uses the Raft consensus algorithm to coordinate multiple server nodes, replicate data, elect leaders, and maintain consistent state across a cluster.

The project explores core distributed-systems concepts through a working implementation with TCP communication, persistent storage, client operations, and automated tests.

## Features

- **Raft Leader Election:** Elects a leader among participating nodes.
- **Log Replication:** Replicates client write operations across the cluster.
- **Majority-Based Commit:** Commits replicated writes after receiving confirmation from a majority.
- **Fault Tolerance:** Supports continued operation when a minority of nodes become unavailable.
- **Network Partition Simulation:** Tests minority isolation, majority leadership, write commitment, and recovery after network reconnection.
- **Persistent Storage:** Stores Raft state and log information on disk.
- **Raft Snapshotting:** Creates snapshots of committed state-machine data to reduce retained log size.
- **Log Compaction:** Removes compacted log prefixes while preserving the snapshot boundary and remaining log suffix.
- **Snapshot Recovery:** Transfers snapshots to lagging followers over TCP and resumes log replication after installation.
- **Backward-Compatible Persistence:** Supports recovery from older storage formats alongside the current snapshot-aware format.
- **TCP Communication:** Connects independent server processes using TCP sockets.
- **Client Interface:** Supports PUT, GET, and DELETE operations.
- **Leader Redirection:** Redirects clients to the current leader when necessary.
- **Client Retry Handling:** Uses bounded network retries while preserving request identity across retries within a client execution.
- **Request Deduplication:** Prevents repeated client requests from creating duplicate committed operations.
- **Automated Testing:** Includes unit, networking, persistence, and cluster recovery tests.

## Architecture

RaftKV uses a three-node Raft cluster. Each node runs independently and contains its own consensus state, client listener, peer communication layer, state machine, and persistent storage.

### System Architecture

```mermaid
flowchart TB
    C["RaftKV CLI Client"]

    subgraph N1["Raft Node 1"]
        CN1["ClientNetwork"]
        RS1["RaftServer"]
        RN1["RaftNode"]
        TN1["TcpNetwork"]
        KV1[("KeyValueStore")]
        ST1[("RaftStorage")]
        CN1 --> RS1
        RS1 --> RN1
        RS1 <--> TN1
        RN1 --> KV1
        RN1 <--> ST1
    end

    subgraph N2["Raft Node 2"]
        CN2["ClientNetwork"]
        RS2["RaftServer"]
        RN2["RaftNode"]
        TN2["TcpNetwork"]
        KV2[("KeyValueStore")]
        ST2[("RaftStorage")]
        CN2 --> RS2
        RS2 --> RN2
        RS2 <--> TN2
        RN2 --> KV2
        RN2 <--> ST2
    end

    subgraph N3["Raft Node 3"]
        CN3["ClientNetwork"]
        RS3["RaftServer"]
        RN3["RaftNode"]
        TN3["TcpNetwork"]
        KV3[("KeyValueStore")]
        ST3[("RaftStorage")]
        CN3 --> RS3
        RS3 --> RN3
        RS3 <--> TN3
        RN3 --> KV3
        RN3 <--> ST3
    end

    C -->|"Client TCP request"| CN1
    C -.->|"Can connect to another node"| CN2
    C -.-> CN3

    TN1 <-->|"Raft messages"| TN2
    TN2 <-->|"Raft messages"| TN3
    TN1 <-->|"Raft messages"| TN3
```

### Main Components

| Component | Responsibility |
|---|---|
| RaftNode | Maintains Raft consensus state |
| RaftServer | Runs an independent Raft server |
| TcpNetwork | Handles TCP communication |
| MessageSerializer | Serializes and deserializes Raft messages |
| RaftStorage | Persists Raft state and log entries |
| KeyValueStore | Stores key-value data |
| ClientNetwork | Handles client TCP connections |
| ClientSerializer | Serializes client requests and responses |

## Technology Stack

- **Language:** C++17
- **Build System:** CMake
- **Compiler:** GCC (MinGW-w64)
- **Networking:** TCP sockets using Winsock
- **Testing:** Custom C++ test executables and CTest
- **Development Environment:** Visual Studio Code

## Project Structure

```text
RaftKV/
|-- include/
|   |-- client/
|   |-- network/
|   |-- raft/
|   `-- storage/
|-- src/
|   |-- client/
|   |-- core/
|   |-- network/
|   |-- raft/
|   `-- storage/
|-- tests/
|-- benchmarks/
|-- docs/
|-- CMakeLists.txt
`-- README.md
```

## Build Instructions

### Prerequisites

- Windows
- C++17-compatible compiler
- CMake 3.16 or later
- MSYS2 MinGW-w64 UCRT64 toolchain

### 1. Clone the repository

```bash
git clone https://github.com/bandarupallideekshitha/RaftKV.git
cd RaftKV
```


### 2. Configure the project

```powershell
$env:Path = "C:\msys64\ucrt64\bin;" + $env:Path

cmake -S . -B build -G "MinGW Makefiles"
```

### 3. Build

```powershell
cmake --build build -j4
```

## Running a Three-Node Cluster

Open three separate PowerShell terminals in the project directory.

**Terminal 1 - Node 1**

```powershell
.\build\raft_server.exe 1
```

**Terminal 2 - Node 2**

```powershell
.\build\raft_server.exe 2
```

**Terminal 3 - Node 3**

```powershell
.\build\raft_server.exe 3
```

Each node runs as an independent server process and communicates with the other nodes over TCP.

The cluster uses ports 5001, 5002, and 5003 for Raft communication, and ports 6001, 6002, and 6003 for client communication.

## Client Operations

Run client commands from another PowerShell terminal.

### PUT - Store a value

```powershell
.\build\raftkv_client.exe 1 PUT username developer
```

### GET - Retrieve a value

```powershell
.\build\raftkv_client.exe 2 GET username
```

### DELETE - Remove a value

```powershell
.\build\raftkv_client.exe 3 DELETE username
```

The client communicates with the selected node and can redirect requests to the current leader when necessary.

## Automated Testing

RaftKV includes 22 registered automated test suites covering:

- Key-value storage
- Raft node behavior
- Raft cluster behavior
- Simulated networking
- Persistent storage
- Node persistence
- Cluster recovery
- Full cluster recovery
- TCP networking
- Message serialization
- TCP message handling
- Client serialization
- Client networking
- Committed client request deduplication over real TCP
- Pending client request deduplication during quorum loss and restoration
- Network partition and recovery
- Randomized network partition and recovery
- Randomized node crash and recovery


### Network Partition and Recovery Test

The partition test uses the in-memory `SimulatedNetwork` through `RaftCluster`; it does not simulate a real TCP network partition.

It verifies that:
- An isolated minority node cannot commit a new write.
- The connected majority can elect a leader and commit a write.
- After network links are restored, the isolated node catches up.
- The reconnected node reaches the leader's log index and commit index.
- The majority-committed value is available, while the minority-only uncommitted value is not applied.

Run all registered tests:

```powershell
ctest --test-dir build --output-on-failure
```

### Latest Verified Test Results

| Metric | Result |
|---|---:|
| Registered test suites | 22 |
| Passed | 22 |
| Failed | 0 |
| Total time | 75.85 seconds |
| Build | Successful |

These results reflect the latest verified development run and should be updated after future changes.

## Distributed Systems Concepts Demonstrated

- Leader election
- Term management
- Voting and quorum
- Heartbeats
- Log replication
- Commit index management
- Persistent Raft state
- TCP-based inter-node communication
- Failure detection and recovery

## Future Improvements

- Improved observability and metrics
- More extensive fault-injection testing
- Client request retry and timeout improvements
- Deployment and containerization support

## Real-Cluster Validation

The three-node RaftKV cluster was tested using real TCP communication between independently running server processes.

### Verified Scenarios

| Scenario | Observed Result |
|---|---|
| Three-node leader election | Node 1 elected leader at term 1484 |
| Client PUT, GET and DELETE | Successful |
| Stop original leader Node 1 | Node 2 elected replacement leader at term 1486 |
| PUT through Node 3 after failover | Successfully committed by a Raft majority |
| GET through Node 3 | Returned `leader_changed` |
| Restart Node 1 | Rejoined as follower at term 1486 |
| GET through restarted Node 1 | Successfully returned `leader_changed` |

### Failover and Recovery Evidence

The live three-process demonstration verified:

- Original leader: Node 1
- Replacement leader: Node 2
- Client request sent through Node 3 after failover
- Key: `failover_test`
- Value: `leader_changed`
- The write was committed by a Raft majority.
- A quorum-confirmed read returned the correct value through Node 3.
- After Node 1 restarted, it rejoined as a follower and returned the same value through a quorum-confirmed read.
### Randomized Partition and Recovery Testing

- 30 deterministic randomized scenarios using seed 20261207
- 359 checks passed; 0 failed
- Tested majority availability during simulated network partitions
- Verified leader replacement when the existing leader becomes isolated
- Verified that minority-only writes are not committed or applied
- Verified log convergence and commit-index consistency after reconnection
- Verified that reconnected nodes apply recovered committed values

These tests use the in-memory simulated network, not real TCP network partitions.

### Randomized Node Crash and Recovery Testing

- 30 deterministic randomized scenarios using seed 20261207
- 273 checks passed; 0 failed
- Verified that the remaining majority can continue committing writes during a node crash
- Verified replacement leader election when the crashed node was the leader
- Verified persistent state recovery after restarting a node
- Verified recovery of committed writes made while the node was offline
- Verified post-restart replication and catch-up
- Verified log convergence and commit-index consistency across all three nodes

These tests use the in-memory `RaftCluster` and `SimulatedNetwork` crash/restart mechanisms. They do not simulate terminating and restarting actual operating-system server processes.

### Actual Windows Process Crash and Restart Testing

- Started three independent Windows server processes using `CreateProcessW`
- Forcefully terminated the elected leader using `TerminateProcess`
- Verified that the surviving majority elected a replacement leader
- Verified that the cluster committed another write while the original leader was offline
- Restarted the crashed process using its original persistent state file
- Verified that the restarted node could read committed data
- Verified that all three nodes recovered both committed client requests exactly once
- Verified matching persisted state: term 2, commit index 4, and 4 log entries on each node
- Registered as an automated CTest integration test

This test exercises actual operating-system process termination and restart on Windows, rather than an in-memory simulated crash.
## Snapshotting and Log Compaction

RaftKV implements snapshotting and log compaction to prevent the Raft log from growing indefinitely.

### Snapshot Creation

- Automatically checks for snapshot creation when the remaining log reaches 100 entries.
- Creates snapshots through the latest committed and applied log index.
- Stores state-machine key-value data and the snapshot boundary index and term.
- Preserves client request deduplication history after compaction.
- Retains log entries after the snapshot boundary for continued replication.

### Persistent Snapshot Storage

- Uses persistent storage format version 4 for snapshot-aware state.
- Stores snapshot metadata, key-value data, deduplication records, and remaining log entries.
- Maintains backward-compatible loading of storage formats versions 1, 2, and 3.
- Uses temporary-file replacement when saving persistent state.

### Snapshot Installation and Replication

- Adds InstallSnapshot request and response messages to the Raft communication protocol.
- Transfers snapshots to followers whose next required log index is behind the leader's compacted log boundary.
- Validates incoming snapshot metadata and deduplication records.
- Preserves a follower's existing log suffix when its boundary entry matches the incoming snapshot.
- Discards an incompatible suffix when the snapshot boundary conflicts with the follower's log.
- Resumes normal AppendEntries replication after successful snapshot installation.

### Chunked Snapshot Transfer

- Splits serialized snapshots into chunks of up to 1 MiB.
- Supports complete snapshots up to 512 MiB, across at most 512 chunks.
- Uses a 64-bit FNV-1a checksum to validate the reassembled snapshot.
- Uses chunk acknowledgements and retry handling to support interrupted transfers.
- Installs and persists the complete snapshot before acknowledging successful completion.
- Resumes normal log replication after the follower confirms installation.

The 10 MiB TCP frame limit remains unchanged; chunking allows larger snapshots to be transferred as multiple individual messages.

### Snapshot Testing

- Tests snapshot persistence and recovery.
- Tests snapshot creation, log compaction, and preservation of remaining entries.
- Tests snapshot installation, suffix preservation, and conflicting-log replacement.
- Tests snapshot message serialization and TCP message exchange.
- Tests real TCP chunked snapshot transfer to a lagging follower during network partition recovery.
- Verifies a snapshot larger than 1 MiB is transferred in multiple chunks (3 chunks in the integration test).
- Verifies recovered key-value data and client deduplication history after installation.
- Full automated test suite: 22/22 tests passed in the latest verified run.
## Project Status

RaftKV is an actively developed educational distributed-systems project. Its goal is to explore the engineering challenges involved in building a reliable distributed key-value database.

## Author

**Deekshitha Bandarupalli**

C++ | Data Structures and Algorithms | Distributed Systems
