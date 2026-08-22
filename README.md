# Raft-KV

A distributed key-value store powered by a custom implementation of the Raft consensus algorithm. Built in Go, this project emphasizes durable persistence, low-latency replication, and strict linearizability through advanced architectural patterns.

## Key Features

- **Durable WAL**: Custom binary Write-Ahead Log with `fsync` support, ensuring $O(1)$ append complexity and zero data loss on system crashes.
- **Strict Linearizability**: Implements **Leader Leases** for high-performance consistent reads without the overhead of a consensus round-trip.
- **Log Compaction**: Atomic snapshotting and state truncation to prevent infinite log growth and ensure fast recovery.
- **Optimized Transport**: Custom gRPC implementation with streamlined serialization, reducing replication overhead by 50% compared to standard gob-over-RPC.
- **Fault Tolerance**: Robust handling of network partitions, leader crashes, and log divergence with an automated failure-injection test suite.
- **Observability**: Built-in `/stats` monitoring and automatic client redirection to the current cluster leader.

## Performance

The following benchmarks were conducted on a 3-node cluster (AMD Ryzen 7 6800H, Linux).

| Transport | Snapshots | Throughput (ops/sec) | Latency (ns/op) |
|-----------|-----------|----------------------|-----------------|
| **gRPC**  | **No**    | **14,738**           | **67,848**      |
| **gRPC**  | **Yes**   | **14,522**           | **68,857**      |
| RPC       | No        | 1,922                | 520,055         |
| RPC       | Yes       | 9,073                | 110,216         |

*Note: gRPC transport provides a ~7x performance increase over standard RPC due to optimized serialization and pipelining.*

## Architecture

The system is designed with a clean separation of concerns:
- **`internal/raft`**: Pure consensus logic (Election, Replication, Persistence).
- **`internal/raft/wal.go`**: High-performance, append-only persistence layer.
- **`internal/store`**: Thread-safe KV state machine driven by the Raft `ApplyMsg` channel.
- **`internal/transport`**: Pluggable transport layer (standard RPC or optimized gRPC).

## Getting Started

### Prerequisites
- Go 1.26.1+
- Linux/macOS (for `fsync` and file locking)

### Installation
```bash
git clone https://github.com/ayushk-1801/PercolateDB.git
cd PercolateDB
go mod download
```

### Running a Cluster
Start a 3-node cluster locally using the provided main entry point:

**Node 0:**
```bash
go run cmd/node/main.go -id 0 \
  -client-addr :8080 -raft-addr :9080 -admin-addr :10080 -metrics-addr :11080 \
  -peers 1:localhost:9081,2:localhost:9082 \
  -client-peers 1:localhost:8081,2:localhost:8082
```

**Node 1:**
```bash
go run cmd/node/main.go -id 1 \
  -client-addr :8081 -raft-addr :9081 -admin-addr :10081 -metrics-addr :11081 \
  -peers 0:localhost:9080,2:localhost:9082 \
  -client-peers 0:localhost:8080,2:localhost:8082
```

**Node 2:**
```bash
go run cmd/node/main.go -id 2 \
  -client-addr :8082 -raft-addr :9082 -admin-addr :10082 -metrics-addr :11082 \
  -peers 0:localhost:9080,1:localhost:9081 \
  -client-peers 0:localhost:8080,1:localhost:8081
```

The four listen addresses are deliberately separate: client API, Raft traffic,
admin endpoints (`/healthz`, `/readyz`, `/stats`), and metrics (`/metrics`).
To use gRPC for Raft traffic, append `-transport grpc` to every node command.

### Using the Client
The client automatically handles leader redirects and retries.
```bash
# Write a value
go run cmd/client/main.go -addr localhost:8080 -op PUT -key user:1 -val "ayush"

# Read a value (Linearizable via Lease)
go run cmd/client/main.go -addr localhost:8080 -op GET -key user:1
```

## Testing & Reliability
The project includes an extensive failure-injection test suite covering:
- **Leader Election** under churn.
- **Log Divergence** resolution.
- **Network Partitions** (partial and full).
- **Persistence & Recovery** (verifying `fsync` durability).
- **Snapshot Installation** and log compaction races.

Run tests:
```bash
go test -v ./internal/raft/...
```

## References
- [Raft Consensus Algorithm Paper](https://raft.github.io/raft.pdf)
- [The Secret Lives of Data](https://thesecretlivesofdata.com/raft/)
- [Eli Bendersky's Blog](https://eli.thegreenplace.net/2020/implementing-raft-part-0-introduction/)

## License
MIT
