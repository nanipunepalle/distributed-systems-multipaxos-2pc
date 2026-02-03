# Distributed Systems: Multi-Paxos + Two-Phase Commit

A distributed banking system implementing Multi-Paxos consensus and Two-Phase Commit (2PC) protocol for coordinating cross-shard transactions. This project demonstrates how to build a fault-tolerant, sharded distributed database with strong consistency guarantees.

## Features

- **Multi-Paxos Consensus**: Provides distributed consensus within each shard for fault-tolerant replication
- **Two-Phase Commit (2PC)**: Coordinates atomic transactions across multiple shards
- **Sharded Architecture**: Horizontal scaling through data partitioning across multiple clusters
- **Dynamic Resharding**: Supports live data migration using hypergraph partitioning
- **gRPC Communication**: High-performance remote procedure calls for inter-node communication
- **Persistent Storage**: Uses BoltDB for durable state persistence
- **Banking Application**: Demonstrates the system with balance queries and fund transfers

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                     Client                              │
└──────────────────────┬──────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────┐
│             Shard 1 (Paxos Cluster)                     │
│  ┌─────────┐    ┌─────────┐    ┌─────────┐             │
│  │ Node 1  │◄──►│ Node 2  │◄──►│ Node 3  │             │
│  │(Leader) │    │(Follower)│   │(Follower)│             │
│  └─────────┘    └─────────┘    └─────────┘             │
└─────────────────────────────────────────────────────────┘
                       │
                       ▼ (2PC Coordinator)
┌─────────────────────────────────────────────────────────┐
│             Shard 2 (Paxos Cluster)                     │
│  ┌─────────┐    ┌─────────┐    ┌─────────┐             │
│  │ Node 4  │◄──►│ Node 5  │◄──►│ Node 6  │             │
│  └─────────┘    └─────────┘    └─────────┘             │
└─────────────────────────────────────────────────────────┘
```

## Prerequisites

- **Go 1.25.1+** 
- **Protocol Buffers** compiler (`protoc`)
- **make**

## Installation

1. Clone the repository:
```bash
git clone https://github.com/nanipunepalle/distributed-systems-multipaxos-2pc.git
cd distributed-systems-multipaxos-2pc
```

2. Install dependencies:
```bash
go mod download
```

3. Build the project:
```bash
make build
```

## Quick Start

### 1. Generate Configuration Files

Generate configuration for a 3-cluster × 3-node topology (9 nodes total):

```bash
make genconfig
```

Or customize the topology:

```bash
make genconfig CLUSTERS=5 NODES=3 ACCOUNTS=15000 PORT=6000
```

### 2. Start the Cluster

Start all nodes:

```bash
make run
```

For dynamic topology based on generated configs:

```bash
make run-dynamic CLUSTERS=3 NODES=3
```

### 3. Stop the Cluster

```bash
make stop
```

## Components

### Command-Line Tools

- **node**: The main server process that runs Paxos replicas and handles transactions
- **client**: Interactive CLI for balance queries and transfers
- **runner**: Test runner for executing transaction workloads
- **benchmark**: Performance testing tool with various workload patterns
- **genconfig**: Configuration file generator for cluster topology
- **inspect**: Debug tool to inspect node state and logs
- **reshard**: Tool to perform live data migration across shards

### Core Packages

- **paxos**: Multi-Paxos implementation with leader election, log replication, and state machine
- **twopc**: Two-Phase Commit coordinator and participant implementation
- **shard**: Sharding logic and bank service implementation
- **reshard**: Hypergraph partitioning algorithms for optimal data placement

## Usage

### Running the Client

```bash
./bin/client
```

Example commands:
```
balance alice
transfer alice bob 100
```

### Running Benchmarks

**Default benchmark**:
```bash
make bench
```

**Read-heavy workload** (80% reads):
```bash
make bench-read-heavy
```

**Write-heavy workload** (80% writes):
```bash
make bench-write-heavy
```

**Cross-shard transactions only**:
```bash
make bench-cross-shard
```

**Intra-shard transactions only**:
```bash
make bench-intra-shard
```

**Skewed access pattern** (90% requests to 10% of accounts):
```bash
make bench-skewed
```

### Custom Benchmark Parameters

```bash
./bin/benchmark \
  -config=configs/client.json \
  -accounts=9000 \
  -read-pct=50 \
  -cross-pct=30 \
  -skew=0.8 \
  -duration=60s
```

Parameters:
- `read-pct`: Percentage of read operations (0-100)
- `cross-pct`: Percentage of cross-shard transactions (0-100)
- `skew`: Access pattern skew factor (0=uniform, 0.9=highly skewed)
- `duration`: Benchmark duration

## API

The system exposes three gRPC services:

### 1. Bank Service
```protobuf
service BankService {
  rpc Balance(BalanceReq) returns (BalanceResp);
  rpc Transfer(TransferReq) returns (TransferResp);
}
```

### 2. Paxos Service
```protobuf
service PaxosService {
  rpc Prepare(PrepareReq) returns (PrepareResp);
  rpc Accept(AcceptReq) returns (AcceptResp);
  rpc Commit(CommitReq) returns (Empty);
}
```

### 3. TwoPC Service
```protobuf
service TwoPCService {
  rpc Prepare(TxPrepareReq) returns (TxPrepareResp);
  rpc Commit(TxCommitReq) returns (Empty);
  rpc Abort(TxAbortReq) returns (Empty);
}
```

## Project Structure

```
.
├── api/                    # Protocol buffer definitions and generated code
│   ├── client.proto        # Client API definitions
│   ├── paxos.proto         # Paxos protocol messages
│   └── twopc.proto         # Two-Phase Commit messages
├── cmd/                    # Command-line applications
│   ├── benchmark/          # Benchmark tool
│   ├── client/             # Client CLI
│   ├── genconfig/          # Config generator
│   ├── inspect/            # Inspection tool
│   ├── node/               # Server node
│   ├── reshard/            # Resharding tool
│   └── runner/             # Test runner
├── pkg/                    # Core libraries
│   ├── paxos/              # Multi-Paxos implementation
│   ├── reshard/            # Resharding algorithms
│   ├── shard/              # Sharding logic
│   └── twopc/              # Two-Phase Commit implementation
├── configs/                # Generated configuration files
├── logs/                   # Node logs
├── data/                   # Persistent storage
└── dataset.csv             # Initial account data
```

## Configuration

Each node requires a configuration file specifying:

- Node ID and address
- Paxos cluster membership
- Shard assignment
- Peer addresses for 2PC coordination

Example configuration is generated by `genconfig` tool.

## Development

### Regenerate Protocol Buffers

```bash
make proto
```

### Clean Build Artifacts

```bash
make clean
```

## Performance Characteristics

- **Intra-shard transactions**: ~1-2ms latency (single Paxos round)
- **Cross-shard transactions**: ~3-5ms latency (2PC + Paxos)
- **Throughput**: Scales linearly with number of shards for non-conflicting transactions
- **Fault tolerance**: Tolerates f failures in a 2f+1 replica cluster

## Limitations

- **Blocking 2PC**: Coordinator failure can block transactions (can be mitigated with timeouts)
- **No Byzantine fault tolerance**: Assumes non-malicious failures
- **Static sharding**: Resharding requires downtime (unless using the live migration tool)

## Contributing

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## License

This project is for educational purposes as part of distributed systems coursework.

## Acknowledgments

- Based on the original Paxos paper by Leslie Lamport
- Two-Phase Commit protocol from Jim Gray's transaction processing work
- Inspired by systems like Google Spanner and Amazon DynamoDB
