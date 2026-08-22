# M0: making the Raft KV baseline trustworthy

## Why this milestone existed

The starting project could elect a leader and replicate a `map[string]string`,
but that is not yet a dependable database foundation. The important gap was
not feature count. It was whether the system behaved predictably when it met
the ordinary failures of a distributed database: retries, partial writes,
snapshots, process stops, and a leader change.

M0 deliberately keeps the product a **single Raft-group raw KV store**. It
makes that smaller scope reliable before adding transactions, range sharding,
or a storage engine.

## Result at a glance

```
client request
  |
  | (client_id, sequence, typed command bytes)
  v
Raft log ---- durable WAL ---- follower replication
  |                                  |
  +---- committed entry -------------+
                 |
                 v
          KV state machine
          |              |
          |              +-- durable session/result table
          |                  (included in snapshots)
          v
      immutable snapshot copy
                 |
                 v
      compacted log + follower catch-up
```

The completed release gate proves this flow with a three-node in-memory
cluster: it kills the original leader, elects another leader, retries an
already acknowledged write, compacts through snapshots, restarts the old node
from its persisted state, and waits for it to catch up.

## Changes by concern

### 1. Reproducible protocol generation

The Raft RPC protobuf output is generated from `raft.proto` with pinned tools.
The build checks that regeneration produces no diff, so generated Go files
cannot silently drift away from the source schema.

Lesson: generated code is a build artifact, not a hand-edited source file.
Hand-editing a protobuf raw descriptor can compile while failing later during
reflection or serialization. The durable fix is a repeatable generator and a
CI freshness check.

### 2. Snapshot correctness and latency

The first snapshot path held a store lock while work could re-enter the same
store, which risked recursive locking and a deadlocked apply loop at the
snapshot threshold. The corrected flow is:

1. hold the store read lock only long enough to copy the KV and dedup maps;
2. release the lock;
3. encode the immutable copy and give it to Raft for persistence.

Snapshot triggering is configurable by applied-entry count, encoded command
bytes, or elapsed time. The latter two matter in practice because a fixed
entry count says little about write size or the recovery point objective.

The state-machine snapshot contains both the KV data and the client-session
deduplication state. Restoring an old map-only snapshot is retained as a
compatibility path, while new snapshots carry an explicit version.

### 3. At-most-once writes across retries and restarts

Every mutating request carries:

```
format version | command type | client id | sequence | typed payload bytes
```

The state machine remembers the last sequence and stable result for each
accepted client. A retry with the same or an older sequence returns the stored
result instead of executing the mutation again. Crucially, the session table
is part of the snapshot, so compaction cannot erase that proof of execution.

There is intentionally no LRU-style eviction of accepted sessions. An LRU map
would appear bounded but could forget a client before its retry arrives; the
retry would then execute a second time. M0 instead caps the number of accepted
sessions (`DefaultMaxClientSessions`, currently 100,000) and returns
`CLIENT_SESSION_LIMIT` for a new client once full. Existing clients can keep
advancing their sequences. This is a safety-first capacity policy, not the
final session-lifecycle design.

Future work can safely reclaim sessions only after an explicit, replicated
client acknowledgement/expiration protocol has made later retries invalid.

### 4. Durable-log failure classification

WAL records now carry a magic value, length, and CRC32 checksum, with a
maximum record size. Recovery distinguishes two cases:

| Failure | Recovery action |
| --- | --- |
| Partial final record after a crash | Truncate only that tail, sync, and continue |
| Bad checksum, invalid size, or corruption before the tail | Fail recovery; do not guess |

The distinction is central to database safety. A torn final append is an
expected crash artifact; corruption in an older record means the system no
longer knows which history is authoritative.

### 5. Linearizable reads without a timing lease

The previous read check depended on a lease-like notion of recent follower
acknowledgements. That is vulnerable to an unspecified clock and pause model.
The M0 read barrier instead confirms the current leader with a fresh quorum of
AppendEntries-style probes and also requires an entry from the leader's
current term to have committed.

The current-term rule matters after an election: an old committed entry alone
does not prove that the newly elected leader has established authority for its
term. On becoming leader, the implementation appends an internal no-op entry;
after it commits, reads can use the quorum barrier and wait until the state
machine has applied the returned index.

This is a practical quorum ReadIndex baseline. It does not claim a fully
optimized production ReadIndex protocol or clock-based lease reads; those
belong to later hardening after their assumptions are specified and tested.

### 6. Error boundaries and process behavior

An invalid externally supplied snapshot can now return an ordinary Go error
to its caller. If invalid bytes arrive from the replicated apply stream,
continuing is unsafe: different replicas could apply different state. The KV
store records one fatal state-machine error, wakes waiters, publishes it on a
fatal-error channel, and stops its apply loop. The node runtime receives that
signal, shuts down listeners and Raft, and returns the cause at the process
boundary.

This replaces an uncontrolled goroutine panic with an observable, testable
failure path. The design principle is:

```
bad request / recoverable decode  -> return structured error
bad durable replicated history    -> fail closed and surface fatal cause
```

### 7. Service and build ergonomics

The node now keeps client, Raft, admin, and metrics endpoints on distinct,
validated addresses. Bind and serve failures are reported, and signal-driven
shutdown drains public services before stopping Raft.

The verification command covers generated protobuf freshness, normal tests,
race tests, `go vet`, linting, and Go vulnerability scanning. The Go toolchain
and dependencies were upgraded to a supported patched baseline when the
scanner identified vulnerabilities in the older dependency set.

## The recovery test, step by step

`internal/integration/raw_kv_test.go` is intentionally an end-to-end raw-KV
test rather than a unit test for a single method:

1. start three replicas with independent persistent in-memory storage;
2. wait for a leader and commit a write for `(client=7, sequence=1)`;
3. isolate and kill that leader;
4. wait for a new leader, then retry the same client sequence with a different
   value; assert that the original value remains;
5. apply enough additional writes to trigger compaction;
6. restart the killed node against its old storage and reconnect it;
7. assert that the restarted follower receives the compacted state.

This catches a class of bugs that isolated unit tests miss: persistence and
recovery ordering, snapshot installation, duplicate command delivery, and
leader-change behavior all interact here.

## Bottlenecks and deliberately deferred work

M0 removes correctness blockers; it does not make the system feature-complete
or high-throughput.

- The database remains one Raft group and one in-memory KV map. There is no
  Pebble/RocksDB-style engine, MVCC, transactions, range routing, or split.
- Deduplication is bounded by admission rather than a replicated client
  acknowledgement lifecycle. It prioritizes correctness when the table is
  full, at the cost of rejecting new clients.
- Snapshot serialization still uses Go `gob` for store state. It is acceptable
  for this constrained baseline, but a production on-disk format needs an
  explicit compatibility contract, checksums, and migrations.
- The read barrier makes synchronous quorum RPCs, so read latency includes a
  majority round trip. Later work may batch read-index probes or add leases
  only with a documented clock/pause model.
- The smoke test uses persistent test memory rather than real OS process
  launch and crash injection. M1 should add deterministic fault simulation
  and then real-process compatibility fixtures.

## Interview prompts and concise answers

**Why persist deduplication in the snapshot?**

Log compaction removes old commands. If dedup state lived only in memory or
the removed log, a client retry after restore would look new and re-execute a
write that had already been acknowledged.

**Why not evict the oldest client sessions?**

Age in a local map does not prove the client will never retry. Safety requires
an acknowledged session-close/expiry protocol or refusing a new session. M0
chooses the latter.

**Why is a checksum mismatch not automatically truncated?**

Truncating an old damaged record invents a new history. Only an incomplete
final record has an unambiguous crash-recovery interpretation.

**Why does a new leader need a committed current-term entry before serving a
linearizable read?**

It demonstrates the new leader has established majority authority in its own
term, instead of relying solely on a possibly old committed prefix.

**Why fail the whole node for an invalid replicated command?**

Applying divergent interpretations is worse than temporary unavailability.
Failing closed preserves evidence and lets an operator repair or replace the
replica without serving potentially inconsistent data.

## How to verify this milestone

Run from the repository root:

```sh
make verify
go test -race ./internal/integration -run TestRawKVSurvivesLeaderKillFollowerRestartAndSnapshotCatchup -count=1
```

At the close of M0, both commands pass. The roadmap's next unchecked scope is
M1: reusable multi-instance Raft hardening, deterministic fault simulation,
membership, backpressure, and observability.
