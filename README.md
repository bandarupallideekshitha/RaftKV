# RaftKV

**A Distributed Key-Value Store Built with C++ and the Raft Consensus Algorithm**

RaftKV is a distributed key-value storage system developed in C++17. It uses the Raft consensus algorithm to coordinate multiple server nodes, replicate data, elect leaders, and maintain consistent state across a cluster.

The project explores core distributed-systems concepts through a working implementation with TCP communication, persistent storage, client operations, and automated tests.

## Features

- **Raft Leader Election:** Elects a leader among participating nodes.
- **Log Replication:** Replicates client write operations across the cluster.
- **Majority-Based Commit:** Commits replicated writes after receiving confirmation from a majority.
- **Fault Tolerance:** Supports continued operation when a minority of nodes become unavailable.
- **Persistent Storage:** Stores Raft state and log information on disk.
- **TCP Communication:** Connects independent server processes using TCP sockets.
- **Client Interface:** Supports PUT, GET, and DELETE operations.
- **Leader Redirection:** Redirects clients to the current leader when necessary.
- **Automated Testing:** Includes unit, networking, persistence, and cluster recovery tests.

## Architecture

RaftKV follows a leader-based distributed architecture.

```text
                 RaftKV Client
                       |
                 Client Request
                       |
              +------------------+
              |   Raft Leader    |
              |     Node 1       |
              +------------------+
                 /           \
                /             \
       TCP Replication     TCP Replication
              /                 \
   +----------------+   +----------------+
   |  Follower      |   |  Follower      |
   |  Node 2        |   |  Node 3        |
   +----------------+   +----------------+
          |                     |
     Persistent             Persistent
      Storage                Storage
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
├── include/
│   ├── client/
│   ├── network/
│   ├── raft/
│   └── storage/
├── src/
│   ├── client/
│   ├── core/
│   ├── network/
│   ├── raft/
│   └── storage/
├── tests/
├── benchmarks/
├── docs/
├── CMakeLists.txt
└── README.md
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

Replace the placeholder with your actual GitHub repository URL.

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

**Terminal 1 — Node 1**

```powershell
.\build\raft_server.exe 1
```

**Terminal 2 — Node 2**

```powershell
.\build\raft_server.exe 2
```

**Terminal 3 — Node 3**

```powershell
.\build\raft_server.exe 3
```

Each node runs as an independent server process and communicates with the other nodes over TCP.

The cluster uses ports 5001, 5002, and 5003 for Raft communication, and ports 6001, 6002, and 6003 for client communication.

## Client Operations

Run client commands from another PowerShell terminal.

### PUT — Store a value

```powershell
.\build\raftkv_client.exe 1 PUT username developer
```

### GET — Retrieve a value

```powershell
.\build\raftkv_client.exe 2 GET username
```

### DELETE — Remove a value

```powershell
.\build\raftkv_client.exe 3 DELETE username
```

The client communicates with the selected node and can redirect requests to the current leader when necessary.

## Automated Testing

RaftKV includes 13 registered automated test suites covering:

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

Run all registered tests:

```powershell
ctest --test-dir build --output-on-failure
```

### Latest Verified Test Results

| Metric | Result |
|---|---:|
| Registered test suites | 13 |
| Passed | 13 |
| Failed | 0 |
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

- Snapshotting and log compaction
- Performance benchmarking under different workloads
- Improved observability and metrics
- More extensive fault-injection testing
- Client request retry and timeout improvements
- Deployment and containerization support

## Project Status

RaftKV is an actively developed educational distributed-systems project. Its goal is to explore the engineering challenges involved in building a reliable distributed key-value database.

## Author

**Deekshitha Bandarupalli**

C++ | Data Structures and Algorithms | Distributed Systems


