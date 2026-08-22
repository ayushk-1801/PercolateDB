# PercolateDB Production Roadmap

> From the current single-group Raft KV store to a production-candidate,
> sharded, transactional Percolator database.

## 1. Purpose and target

This document converts the design notes in `PercolateDB.md` into an execution
plan with dependencies, concrete repository changes, correctness gates, and a
definition of done.

The v1 target is a **single-region distributed KV database** with:

- snapshot-isolated, multi-key transactions using the Percolator protocol;
- ordered key ranges, each replicated by an independent 3- or 5-member Raft
  group;
- an HA timestamp oracle (TSO) and a replicated placement/metadata service;
- online range movement and node replacement without data loss;
- durable MVCC storage, bounded memory/disk use, backup and restore;
- authenticated TLS APIs, rolling upgrades, metrics, tracing, and runbooks;
- evidence from deterministic, race, fuzz, crash, partition, and history-based
  correctness tests.

“Production-candidate” means the system can be operated safely for a defined
workload and failure model. It does not mean feature parity with TiKV.

### v1 non-goals

- SQL parsing/planning and secondary indexes
- strict serializability (classic Percolator provides snapshot isolation)
- multi-region consensus or follower/stale reads
- async commit, parallel commit, and pessimistic transactions
- arbitrary Raft replica-count changes before safe joint consensus exists
- unlimited transaction size or duration

These exclusions keep the first release auditable. In particular, document
snapshot isolation's write-skew behavior rather than implying serializability.

## 2. Honest baseline (2026-08-22)

The repository is a useful Raft foundation, but it is not yet a transactional
or sharded database.

| Area | Current state | Production gap |
|---|---|---|
| Consensus | Custom Raft with elections, replication, WAL, snapshots, `InstallSnapshot`, and a lease-style `ReadBarrier` | Static membership, one group per process, no group ID on transport, limited adversarial testing, and lease assumptions are not formalized |
| State machine | `map[string]string` protected by an RW mutex | No MVCC, on-disk engine, atomic batches, deduplication, or transaction records |
| Persistence | Length-prefixed gob WAL plus versioned snapshot/WAL manifest | No checksums, corruption policy, format compatibility contract, checkpoint API, encryption, or restore tooling |
| API | Basic HTTP GET/PUT/DELETE with leader redirects | No versioned public API, request IDs, transaction API, deadlines policy, auth, TLS, admission control, or stable error model |
| Topology | One node hosts one Raft group | No ranges, routing, placement, replica lifecycle, split, or rebalance |
| Transactions | Not implemented | TSO, MVCC schema, 2PC, lock resolution, rollback protection, GC, and client recovery are all required |
| Operations | `/stats` endpoint and benchmark code | No metrics standard, tracing, health/readiness, graceful shutdown, backups, upgrade process, packaging, or runbooks |
| Verification | Raft unit/recovery tests; focused store apply/snapshot/restore/concurrency tests | No multi-node integration, model-based transaction, Jepsen-style, fuzz, or longevity suite |

Baseline commands run while preparing this plan, before implementation began:

```text
go test -race ./internal/raft/... ./internal/store/...
# Raft passes under -race; store reports "[no test files]".

go test ./...
# Fails: internal/bench panics during generated protobuf descriptor init.
```

Current M0 verification status is tracked below; do not infer completion of the
full milestone from these baseline results.

### Immediate code risks found during inspection

1. [x] `internal/store/kv.go` took `kv.mu` for writing in `readApplyCh`, then
   calls `Snapshot`, which tries to take the same RW mutex for reading. At the
   snapshot interval this can deadlock because Go locks are not reentrant.
   Fixed by serializing under the existing lock and invoking the snapshotter
   only after unlock; covered by the 100-command regression test.
2. [x] The generated `internal/raftpb/raft.pb.go` descriptor caused the
   benchmark package to panic. It is now regenerated from `raft.proto`, with
   pinned generator versions and a non-mutating stale-output check.
3. [x] Client, admin, metrics, and Raft RPC traffic now bind distinct required
   addresses. Listener failures are returned to the process, and SIGINT/SIGTERM
   performs bounded HTTP/gRPC shutdown before Raft stops.
4. [ ] `interface{}` commands and gob registration are fragile as command types
   expand. The on-disk and wire formats have no explicit version contract.
5. [ ] A fixed 150 ms acknowledgement window is used as a read lease without a
   documented clock-drift, pause, election-timeout, or current-term safety
   argument. Prefer a quorum ReadIndex path as the correctness baseline.
6. [ ] Snapshot creation is tied to every 100th applied command rather than
   size, age, disk pressure, or an asynchronous checkpoint policy.
7. [ ] Process lifecycle and transport ownership are incomplete: no graceful
   shutdown, connection cleanup, readiness transitions, or surfaced startup
   errors.

## 3. Correctness contract

Write these invariants into package documentation and tests before building
features around them.

### Raft and range invariants

- A successful mutation has been durably replicated to a quorum and applied
  to the range state machine.
- A `(client_id, sequence)` mutation is applied at most once; its cached result
  is part of snapshots and recovery.
- Linearizable reads use quorum confirmation/ReadIndex and wait until the
  returned index is applied. A lease may only be an optimization with a proven
  fallback.
- Every request carries a range ID and descriptor epoch. A replica rejects a
  stale epoch instead of serving a range it no longer owns.
- At any committed metadata epoch, one authoritative replica set owns a range.
  Movement cannot create a writable overlap or an ownership gap.
- A replica is never promoted into a voting configuration until it has caught
  up. Membership changes use joint consensus or an equivalently proven safe
  procedure.

### Transaction invariants

- Timestamps are globally monotonic and never reused after restart or leader
  change; `commit_ts > start_ts`.
- For a key, `Write(commit_ts)` points to immutable `Data(start_ts)` or records
  a delete/rollback.
- Prewrite checks for a conflicting committed write and an incompatible lock,
  then writes data and lock atomically within one range command.
- The primary key's transaction status is the source of truth for resolving
  abandoned locks.
- After the primary commits, the transaction is logically committed even if
  secondary commits are retried asynchronously.
- Repeated prewrite, commit, rollback, and lock-resolution requests are
  idempotent.
- A read at timestamp `T` returns the newest committed version with
  `commit_ts <= T`, or resolves/returns a conflicting lock according to the
  protocol. It never exposes uncommitted data.
- GC never deletes a version, rollback marker, or transaction status still
  visible to an active transaction, backup, or change consumer.

### Operational invariants

- Disk-full, corrupt-data, clock-regression, and incompatible-version states
  fail closed and are visible to operators; the process must not silently
  continue with ambiguous state.
- A node may become ready only after local recovery and metadata/range
  reconciliation complete.
- Restore is accepted as a feature only after a clean-cluster restore drill and
  correctness verification.

## 4. Target architecture

```text
Application
    |
    v
Transaction-aware client
    |-- metadata cache + epoch-aware retries
    |-- transaction coordinator (primary selection and 2PC)
    |
    +--> Metadata/Placement Raft group
    +--> Timestamp Oracle Raft group
    |
    +--> Node A: Range 10 replica | Range 14 replica | ...
    +--> Node B: Range 10 replica | Range 21 replica | ...
    +--> Node C: Range 10 replica | Range 14 replica | ...
              each range replica = Raft group + MVCC state machine
```

Use ordered byte ranges, not hash buckets. Ordered ranges make scans, splits,
locality, and deterministic routing possible. Start with fixed range boundaries
and fixed replica sets, then add movement and splitting.

### MVCC key layout

Use a transactional embedded engine such as Pebble behind an interface. Keep
Raft independent of the engine. A concrete encoding should be specified before
implementation:

```text
data  / <escaped-user-key> / <start_ts-desc>  -> value
write / <escaped-user-key> / <commit_ts-desc> -> {start_ts, kind}
lock  / <escaped-user-key>                   -> {primary, start_ts, ttl, kind}
```

Descending timestamp encoding allows a prefix seek to find the newest eligible
version. Encode fields with a stable, versioned binary codec and test bytewise
ordering. Use one atomic engine batch for each applied Raft command.

Recommended v1 repository boundaries:

```text
api/raft/v1/          Internal multi-Raft RPC schema
api/percolate/v1/     Versioned public/admin RPC schema
cmd/percolated/       Node process
cmd/percolatectl/     Health, range, backup, and debug CLI
internal/codec/       Versioned keys, values, and command envelopes
internal/storage/     Engine, batches, checkpoints, corruption handling
internal/raft/        Consensus algorithm; no application commands
internal/multiraft/   Group registry, scheduling, and group-aware transport
internal/range/       Descriptor, replica lifecycle, split/move state machine
internal/meta/        Placement metadata and configuration epochs
internal/mvcc/        MVCC reads, writes, iterators, and GC primitives
internal/tso/         Timestamp allocation and high-watermark persistence
internal/txn/         Prewrite, commit, rollback, status, lock resolution
internal/server/      Public/internal/admin services and admission control
internal/client/      Routing cache, retries, and transaction coordinator
internal/observability/
tests/integration/    Real-process cluster tests
tests/simulation/     Deterministic fault/model tests
tests/compat/         On-disk and rolling-version fixtures
```

This is a target structure, not a requirement to reorganize everything in one
change. Move code only when its owning milestone begins.

## 5. Milestone plan

Each milestone ends with a release gate. Do not begin work that depends on a
gate until it is green in CI.

### M0 — Freeze the current baseline and make it trustworthy

**Goal:** turn the current Raft KV into a reliable development platform.

Deliverables:

- [x] Fix protobuf generation from `raft.proto`; add pinned generation tooling
  and a CI check that regenerated files produce no diff.
- [x] Fix the store snapshot lock recursion and add focused store tests for
  apply, snapshot, restore, concurrent reads, and the exact 100-command
  regression.
- [x] Separate client, admin, Raft RPC, and metrics listen addresses. Check
  every bind/serve error and implement signal-driven graceful shutdown.
- [x] Add request envelopes containing `format_version`, `command_type`,
  `client_id`, `sequence`, and typed payload bytes. Remove application-level
  `interface{}`/gob dependence from the durable command path.
- [x] Persist deduplication results in the state-machine snapshot. Bound the
  durable client-session table with admission control rather than unsafe
  eviction, so an accepted request cannot be re-executed after a retry.
- [x] Add checksums and maximum record sizes to WAL records. Distinguish a safely
  truncatable torn tail from corruption in the middle of a log.
- [x] Make snapshot thresholds configurable by bytes and elapsed time. Create
  snapshots from an immutable copy/checkpoint without holding the apply lock
  during I/O.
- [x] Replace the lease-only `ReadBarrier` baseline with quorum ReadIndex
  behavior, including a committed-current-term requirement. Keep leases
  disabled until their timing model is specified and tested.
- [x] Pin a supported Go version; add `go test`, `go test -race`, `go vet`,
  lint, protobuf generation, and vulnerability scanning to CI.
- [x] Add structured errors rather than panics for recoverable decode/storage
  failures, plus explicit fatal corruption errors at the process boundary.

Gate:

- [x] `go test ./...`
- [x] `go test -race ./...`
- [x] `go vet ./...`
- [x] A 3-node raw-KV smoke test survives leader kill, follower restart,
  snapshot catch-up, and duplicate client retries with no lost or duplicated
  acknowledged write.

M0 is complete. The next implementation work begins with the M1 reusable-Raft
hardening scope below.

### M1 — Harden the reusable Raft subsystem

**Goal:** make Raft safe to instantiate many times and safe to operate.

Deliverables:

- Introduce `NodeID`, `GroupID`, and strongly typed log index/term identifiers.
- Pass a `Config` into Raft instead of embedding timing constants. Validate
  heartbeat/election/lease relationships at startup.
- Put `group_id` and protocol version on every internal RPC. Namespace storage
  as `<data-dir>/groups/<group-id>/...`; never derive production paths from the
  current working directory.
- Add pre-vote and check-quorum behavior to reduce disruptive elections.
- Define snapshot install flow control, checksum validation, cancellation,
  temporary-file cleanup, and atomic activation for large snapshots.
- Add membership entries to the replicated log. Implement and test learner
  catch-up plus joint-consensus add/remove before using dynamic placement.
- Add bounded queues/backpressure for proposals and apply delivery; return
  overload errors rather than growing memory indefinitely.
- Expose per-group term, role, leader, commit/applied/persisted index, proposal
  latency, replication lag, snapshot, election, and quorum-health metrics.
- Add deterministic Raft simulation for message drop, duplication, reordering,
  partitions, pauses, restarts, and disk errors. Add WAL/codec fuzzers.

Gate:

- Safety assertions hold across long seeded simulations and every seed is
  reproducible.
- Nodes recover from every injected crash point around WAL append, fsync,
  manifest replacement, and snapshot activation.
- A learner can be added, caught up, promoted, and an old voter removed without
  losing committed data under concurrent writes.

### M2 — Build the durable MVCC range state machine

**Goal:** replace the in-memory map with durable, independently testable MVCC.

Deliverables:

- Add an engine abstraction with snapshots, iterators, atomic batches,
  checkpoints, ingestion, sync writes, and disk-usage reporting. Implement it
  first with Pebble; keep the interface narrow enough to test in memory.
- Specify and test mem-comparable user-key escaping and descending timestamp
  encoding, including empty keys, binary keys, maximum lengths, and prefix
  boundaries.
- Implement the Data/Write/Lock records with explicit schema versions and
  unknown-version rejection.
- Implement `Get(key, read_ts)`, version iteration, raw migration helpers, and
  atomic applied-index persistence in the same engine batch as state changes.
- Make replay idempotent: after restart, never apply an index already recorded
  by the state machine.
- Replace gob map snapshots with engine checkpoints plus a manifest containing
  range ID, descriptor epoch, applied index/term, codec version, and checksums.
- Add configurable value, key, batch, and range-size limits before accepting
  writes.
- Add storage metrics for live bytes, obsolete versions, compaction debt,
  stalls, cache, and checkpoint duration.

Gate:

- Model-based tests compare MVCC operations with a simple reference model.
- Restart at every apply/checkpoint boundary produces the same state and
  applied index.
- Snapshot transfer of a database larger than memory succeeds with bounded
  memory, then serves correct timestamped reads.

### M3 — Multi-Raft, routing, and static sharding

**Goal:** host many independent range replicas in one process and route keys
correctly before attempting live movement.

Deliverables:

- Build a multi-Raft registry that creates, starts, stops, and looks up replicas
  by group ID while sharing network connections, worker pools, and metrics.
- Define a range descriptor: `{range_id, start_key, end_key, epoch,
  replicas, leader_hint}`. Use half-open intervals `[start_key, end_key)`.
- Build a replicated metadata group storing descriptors, node liveness, and
  placement intents. Bootstrap it from an explicit cluster manifest.
- Add a range-aware client/router with descriptor caching, leader hints,
  deadline propagation, bounded exponential backoff, and retry budgets.
- Return typed `NotLeader`, `StaleEpoch`, `RangeNotFound`, `Locked`, `Conflict`,
  `Overloaded`, and `Unavailable` errors with enough metadata to retry safely.
- Start with statically configured ranges and replica sets. Support point reads,
  writes, and bounded scans without transactions crossing ranges yet.
- Batch heartbeats and Raft messages per destination to avoid one connection or
  timer per group becoming the scaling ceiling.

Gate:

- One process hosts at least tens of groups without goroutine/connection growth
  proportional to every peer pair.
- A stale client cannot write to the previous owner after an epoch change.
- Cross-range scan tests have no gaps or duplicates across exact boundaries.
- Throughput scales out across independent ranges in a multi-node benchmark.

### M4 — Online replica movement, range split, and repair

**Goal:** make sharding operable rather than static.

Implement movement as a durable state machine, not an RPC script:

1. Record a placement intent in metadata.
2. Add the destination as a learner.
3. Send a checkpoint and stream the remaining Raft log.
4. Verify catch-up and promote through joint consensus.
5. Transfer leadership if required.
6. Remove the old replica through joint consensus.
7. Mark the intent complete and garbage-collect retired local data later.

Deliverables:

- Idempotent, restart-safe intent records for add/remove/move/split operations.
- Replica states such as `initializing`, `learner`, `serving`, `draining`, and
  `tombstoned`; only `serving` replicas accept client traffic.
- Manual split at a chosen key, then size/QPS-driven split suggestions. Freeze
  descriptor changes during the split's critical section and publish both
  child descriptors atomically in metadata.
- A placement scheduler that respects replication factor, failure-domain
  labels, disk capacity, and per-node movement limits.
- Orphan/tombstone reconciliation after process crashes and metadata changes.
- Operator commands to list ranges, explain placement, move replicas, transfer
  leaders, split ranges, and pause scheduling.

Gate:

- Continuous writes and reads remain correct through node drain, replica move,
  split, destination crash, source crash, and controller restart at every
  transition.
- No range is under-replicated or multiply writable beyond explicitly bounded
  transitional states, all of which emit alerts.

### M5 — Highly available timestamp oracle

**Goal:** issue globally ordered timestamps that remain safe across failures.

Deliverables:

- Run TSO state in its own small Raft group; do not rely on a single process or
  wall-clock reads alone.
- Persist a timestamp high-watermark ahead of allocation, then serve a reserved
  interval from memory. On failover, begin strictly above the durable bound.
- Encode physical/logical components only if useful for operations; correctness
  depends on monotonic allocation, not synchronized client clocks.
- Provide batched allocation (`GetTimestamp(count)`) to amortize consensus and
  return the first timestamp plus count.
- Detect wall-clock regression, large forward jumps, exhausted logical space,
  and high-watermark persistence failures. Fail closed with alerts.
- Expose allocation latency, batch size, physical drift, leader changes, and
  remaining reserved interval.

Gate:

- Across concurrent clients, leader changes, restarts, partitions, and clock
  jumps, issued timestamps are unique and globally increasing.
- The TSO meets a written throughput budget at p99 without allocating one Raft
  entry per transaction.

### M6 — Percolator transactions

**Goal:** deliver correct snapshot-isolated transactions across ranges.

Build in independently testable vertical slices.

#### M6.1 — Single-range protocol

- Public transaction API: `Begin`, `Get`, `BatchGet`, buffered `Put/Delete`,
  `Commit`, and `Rollback`.
- Choose a deterministic primary mutation and preserve it across retries.
- Prewrite checks: conflicting write with `commit_ts >= start_ts`, incompatible
  lock, duplicate/rolled-back transaction, and size/TTL limits.
- Commit replaces a matching lock with a Write record; rollback removes data
  and records a rollback marker preventing a late prewrite from resurrecting
  the transaction.
- Apply all mutations for one range in one Raft command and one engine batch.

#### M6.2 — Cross-range 2PC

- Group mutations by current range descriptor and prewrite groups in parallel
  with bounded concurrency.
- Prewrite the primary's group first or ensure the selected protocol preserves
  a discoverable primary before secondaries can block readers.
- Obtain `commit_ts` after successful prewrites, commit the primary durably,
  then commit secondaries. It is safe to return success after primary commit
  only when lock resolution is complete and tested.
- On routing epoch errors, re-resolve ranges and retry idempotently without
  changing transaction identity or primary.
- Persist/queue secondary completion so a client crash after primary commit
  does not leave locks indefinitely.

#### M6.3 — Recovery and lock resolution

- Implement `CheckTxnStatus(primary, start_ts, caller_ts)`, `ResolveLock`,
  `BatchResolveLock`, and heartbeat/TTL extension for supported transaction
  sizes.
- A reader encountering a lock checks primary status: roll back an expired
  uncommitted primary, roll forward secondaries of a committed primary, or
  return a retryable locked response for a live transaction.
- Use bounded resolver work, single-flight duplicate resolution, backoff, and
  metrics to prevent a failed transaction from creating a retry storm.
- Define maximum mutations, bytes, ranges, and duration per transaction.

Gate:

- Model-based histories satisfy snapshot isolation, read-your-writes, atomic
  visibility, and idempotence.
- Crash the coordinator before/after every prewrite and commit step; eventually
  all locks resolve to the primary's outcome.
- Split and move ranges during transactions; retries neither partially commit
  an aborted transaction nor lose a committed one.
- Explicit tests demonstrate allowed snapshot-isolation write skew so the
  documented contract and implementation agree.

### M7 — Transaction liveness and MVCC garbage collection

**Goal:** ensure abandoned locks and old versions cannot grow forever.

Deliverables:

- Track a cluster GC safe point below the minimum protected timestamp. Protected
  timestamps include active supported transactions, backups, and any future
  change stream.
- Heartbeat long-running transactions only up to the documented maximum
  lifetime. Expired transactions must be resolvable through primary status.
- Implement per-range incremental GC through replicated commands or a proven
  deterministic rule. Preserve the newest version below the safe point when
  required to serve later snapshots.
- Retain rollback/status records long enough to prevent late messages from
  resurrecting aborted transactions.
- Add orphan-lock scanning, resolved-timestamp reporting, rate limits, pause
  controls, progress metrics, and dry-run inspection.
- Coordinate engine compaction with logical MVCC GC; compaction alone must not
  decide transaction visibility.

Gate:

- A sustained update workload reaches bounded steady-state disk usage.
- Transactions older than the safe point are rejected predictably; protected
  transactions and backups remain readable throughout GC.
- GC interruption/restart is idempotent and does not change visible histories.

### M8 — Production API, security, and resource governance

**Goal:** expose a supportable service rather than a demo endpoint.

Deliverables:

- Versioned protobuf/gRPC public, internal, and admin APIs; optionally retain an
  HTTP gateway. Never expose Go structs or storage encodings as the API.
- TLS for clients and mandatory mTLS for node-to-node/admin traffic, certificate
  rotation, authentication, coarse RBAC, and audited administrative actions.
- Enforce deadlines, maximum message sizes, transaction limits, per-tenant or
  per-client quotas, admission queues, and cancellation through every layer.
- Bound caches, goroutines, in-flight proposals, snapshot transfers,
  compactions, background resolutions, and retry concurrency.
- Define stable error codes and retry semantics. Retry only idempotent requests;
  include request/transaction IDs in logs and traces.
- Add health endpoints: liveness means the process is alive; readiness means it
  can safely serve its assigned ranges; quorum/range health is separate.
- Encrypt secrets and document filesystem permissions. Decide whether v1
  requires data-at-rest encryption; state the residual risk if deferred.

Gate:

- Load shedding keeps latency and memory bounded under overload.
- Invalid certificates, expired credentials, oversized requests, retry storms,
  and slow clients cannot bypass limits or destabilize consensus.
- API compatibility tests cover one supported older client version.

### M9 — Observability, backup/restore, upgrades, and packaging

**Goal:** make the cluster diagnosable, recoverable, and deployable.

Deliverables:

- Prometheus metrics, structured logs, and OpenTelemetry traces with bounded
  cardinality. Dashboards cover availability, p50/p95/p99 latency, errors,
  TSO, transaction conflicts/locks, range health, Raft, disk, and background
  work.
- Alerts with operator actions: quorum loss, unavailable range, under-
  replication, clock regression, disk pressure, compaction stalls, stuck locks,
  snapshot failure, and backup failure.
- Cluster-consistent backup: acquire a backup timestamp, protect it from GC,
  checkpoint/upload ranges with checksums and a signed manifest, then release
  protection only after completion/expiry.
- Restore into a new cluster identity, rebuild metadata safely, validate every
  checksum, and offer point-in-time semantics only if the retained data truly
  supports it.
- Version node binaries, RPC capabilities, commands, manifests, and MVCC
  records. Specify the supported rolling-upgrade window and downgrade boundary.
- Test mixed-version clusters. Gate new commands/features until all required
  replicas advertise support.
- Reproducible container image, non-root runtime, explicit data volumes,
  resource requests/limits, example systemd/Kubernetes deployment, and
  configuration reference.
- Runbooks for bootstrap, expansion, drain, replacement, quorum loss, disk
  corruption, hot range, stuck lock, backup, restore, certificate rotation,
  upgrade, and rollback.

Gate:

- A fresh operator can deploy from documented artifacts, diagnose injected
  failures from dashboards/runbooks, perform a rolling upgrade, and restore a
  verified backup to a clean cluster.
- Restore point and restore time objectives are measured and documented, not
  assumed.

### M10 — Correctness campaign and release qualification

**Goal:** produce evidence strong enough to call the result a production
candidate.

Testing layers:

1. **Unit/property:** codecs, MVCC ordering, conflict rules, idempotence, range
   boundaries, safe point, and TSO allocation.
2. **Deterministic simulation:** virtual time plus scheduled network, disk, and
   process faults; persist failing seeds.
3. **Real-process integration:** TLS-enabled clusters on loopback/containers
   with kill/restart, partitions, delay, packet loss, disk-full, and clock
   faults.
4. **History checking:** linearizability for raw operations and a checker/model
   for snapshot isolation and transaction atomicity.
5. **Fuzzing:** public/internal decoders, WAL tail recovery, manifests, MVCC
   keys, snapshot metadata, and retry state machines.
6. **Longevity:** multi-day mixed workload with split/move/backup/GC/upgrade and
   continuous invariant monitoring.
7. **Performance:** report environment and distributions, not only averages.

Required benchmark matrix:

- read/write and value-size mixes, with p50/p95/p99/p99.9 latency;
- throughput versus nodes, ranges, and replicas;
- single-range versus cross-range transactions;
- contention/abort/lock-resolution behavior versus concurrency;
- leader failover, node restart, snapshot catch-up, range move, and split pause;
- TSO batch throughput and latency;
- GC, compaction, backup, and restore impact on foreground traffic;
- CPU, memory, network, disk bytes, write amplification, and disk growth.

Release gate:

- No known violation of the correctness contract.
- All CI, race, fuzz-duration, deterministic simulation, integration, history,
  restore, mixed-version, and longevity gates pass from a tagged commit.
- SLOs and supported limits are published with the hardware/workload on which
  they were demonstrated.
- There is an owner/action for every page-worthy alert and a documented path to
  recover or fail safely.

## 6. Dependency order and parallel work

```text
M0 baseline
  -> M1 reusable Raft
      -> M2 MVCC state machine
          -> M3 static multi-Raft sharding
              -> M4 movement/splits
              -> M5 TSO
                  -> M6 Percolator 2PC
                      -> M7 GC/liveness
                          -> M8 API/security/governance
                          -> M9 operations/recovery/upgrades
                              -> M10 release qualification
```

Some work should begin earlier and continue throughout:

- The simulation harness starts in M1 and gains each new subsystem's model.
- Metrics, structured errors, and configuration begin in M0/M1 rather than
  being bolted on at M9.
- Security design and API versioning are decided before public transaction APIs
  stabilize in M6.
- Backup requirements shape checkpoints and GC in M2/M7 even though the full
  operator workflow lands in M9.

Do not debug sharding, MVCC, and 2PC simultaneously. The gate sequence exists
to keep failures attributable.

## 7. Suggested pull-request sequence

Keep changes small enough to review against one invariant:

1. Reproducible protobuf generation and green all-package tests.
2. Snapshot deadlock regression and asynchronous snapshot boundary.
3. Graceful process/server lifecycle and separate listen addresses.
4. Typed/versioned command envelope plus backward fixture tests.
5. Client deduplication persisted in snapshots.
6. WAL checksums, limits, torn-tail handling, and fuzz tests.
7. Quorum ReadIndex baseline and read correctness tests.
8. Group IDs, config object, and group-scoped storage.
9. Deterministic Raft transport/time harness.
10. Learner and joint-consensus membership changes.
11. Storage engine interface and Pebble implementation.
12. MVCC codec plus model tests.
13. MVCC range state machine and engine checkpoints.
14. Multi-Raft registry and group-aware transport.
15. Static metadata descriptors and routed client.
16. Replica movement state machine, then range split.
17. HA batched TSO.
18. Single-range Percolator prewrite/commit/rollback.
19. Cross-range coordinator and durable secondary completion.
20. Transaction status and lock resolver.
21. Protected timestamps and MVCC GC.
22. Production API, admission controls, TLS, and identity.
23. Backup/restore, mixed-version upgrades, packaging, and runbooks.
24. Release qualification report with correctness and performance evidence.

Every PR that changes durable or wire data must include:

- a format version and compatibility statement;
- golden encode/decode fixtures;
- old-version read or explicit migration behavior;
- corruption and unknown-version tests;
- rollback implications.

## 8. Risk register

| Risk | Consequence | Mitigation / proof required |
|---|---|---|
| Custom Raft edge-case bug | Lost or divergent committed data | Deterministic simulation, membership proof/tests, crash-point testing, history checking, independent design review |
| Unsafe leader lease | Stale reads after pause/partition/clock anomaly | ReadIndex baseline; enable lease only with timing model, check-quorum, metrics, and adversarial tests |
| Ambiguous 2PC recovery | Permanent locks or partial visibility | Primary-as-truth status API, rollback records, idempotent resolver, coordinator crash matrix |
| Unsafe range movement | Lost or double-owned range | Durable intents, learners, joint consensus, epochs, tombstones, transition invariants |
| GC races active readers | Missing historical values | Protected timestamps, conservative safe point, model tests, backup integration |
| Format evolution | Nodes cannot restart or roll forward | Version all records/RPCs, golden fixtures, mixed-version CI, documented migration window |
| Unbounded background work | Memory/latency collapse during failure | Admission control and explicit limits for queues, resolvers, snapshots, compactions, and retries |
| TSO regression | Snapshot and conflict ordering violation | Persisted future high-watermark, fail-closed clock handling, uniqueness tests across failover |
| Embedded-engine misuse | Acknowledged data loss or stalls | Sync-write contract, checkpoint validation, engine metrics, fault tests, pinned supported engine version |
| Scope expansion | Unfinished core correctness | Enforce v1 non-goals and milestone gates; optimize only after M10 baseline evidence |

## 9. Production definition of done

PercolateDB v1 may be called production-candidate only when all statements are
true:

- The transaction isolation and failure model are precise, tested, and visible
  to users.
- Any acknowledged transaction remains committed after the allowed quorum of
  failures and eventual recovery of durable replicas.
- Node loss, leader loss, replica movement, range split, coordinator crash,
  stale routing, duplicate RPCs, and snapshot installation have checked
  histories.
- Disk usage, memory, concurrency, transaction duration/size, queues, and retry
  work are bounded by documented configuration.
- The cluster has no single process dependency for metadata or timestamps.
- Backup restore, rolling upgrade, node drain/replacement, and certificate
  rotation have been executed from the published runbooks.
- Operators can distinguish process health, quorum health, range availability,
  and transaction degradation using stable metrics and alerts.
- The repository builds reproducibly from a clean checkout and all release
  gates run automatically.
- Published benchmark results include tail latency, resource cost, test setup,
  durability settings, and known bottlenecks.
- Known limitations—especially snapshot-isolation write skew and single-region
  scope—are explicit in the README and API documentation.

## 10. Work to defer until after v1

Only consider these after the baseline protocol passes M10:

- one-phase commit for eligible single-range transactions;
- parallel commit or async commit;
- pessimistic locking and deadlock detection;
- follower reads with resolved timestamps;
- change data capture;
- hot-range auto-splitting and load-aware leader balancing;
- serializable isolation/serializable snapshot isolation;
- cross-region placement and disaster-recovery replication;
- SQL layer and secondary indexes.

Measure each optimization against the M10 baseline and preserve a feature flag
that allows falling back to the proven path.
