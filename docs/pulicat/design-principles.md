# Design Principles: A Delos-style Virtual-Consensus Log

> This combines four sources, summarized in my own words:
> - **Delos**: *Virtual Consensus in Delos* (OSDI '20) and *Log-structured Protocols in Delos* (SOSP '21). Details are in [`delos-virtual-consensus.md`](delos-virtual-consensus.md).
> - **Polar Signals**: [DST in Rust: A Theater of State Machines](https://www.polarsignals.com/blog/posts/2025/07/08/dst-rust) (2025). Details are in [`dst-rust-polarsignals.md`](dst-rust-polarsignals.md).
> - **sled**: [github.com/spacejam/sled](https://github.com/spacejam/sled) and the [simulation guide](https://sled.rs/simulation.html).
> - **S2**: [Deterministic simulation testing for async Rust](https://s2.dev/blog/dst) (2025).
>
> Status: **draft**. Section 9 lists the decisions still open.

---

## 1. Goals and non-goals

**Goals**
- One logical, totally ordered, durable log (the **VirtualLog**) that state machines replicate from.
- The ability to replace the consensus or storage implementation underneath (the **loglet**) with zero downtime.
- Correctness that is shown by deterministic simulation, not hoped for.
- Durability backed by object storage as a first-class option.
- **The smallest possible amount of code.** Every line has to justify itself. Prefer one simple mechanism over several clever ones, and depend on proven crates rather than writing our own.
- **Correctness enforced by the type system.** Code is 100% typed, with no stringly-typed state and no `unwrap` on protocol paths. Wherever possible, invalid states can't be represented and invalid transitions don't compile.

**Non-goals (for now)**
- Byzantine fault tolerance.
- Transactions across multiple logs.
- A general-purpose embedded KV engine. We use a proven one rather than writing our own (see P8).

---

## 2. Core principles

### Architecture (Delos)

**P1. The shared log is the only boundary.** The database and state machines see only `append`, `checkTail`, `readNext` and `prefixTrim`. Nothing above the log knows which consensus protocol is in use.

**P2. Separate ordering from reconfiguration.**
- Loglets provide safe, ordered, durable appends and a **fault-tolerant `seal` and `checkTail`**. Nothing more.
- The VirtualLog handles liveness by sealing the current loglet and extending to a new one.
- Loglets never run leader election.

**P3. Consensus happens only in the MetaStore.**
- The chain (log ranges mapped to loglet configurations) lives in a versioned register with conditional writes.
- It is touched only during reconfiguration, so it stays off the hot path and can be simple.

**P4. The reconfiguration protocol is fixed:** seal, then `checkTail` to get `T`, then a conditional write of `chain v+1` with the new loglet starting at `T`. Clients refresh the chain whenever they see `Sealed` or a stale version.

**P5. Start simple, then migrate live.** The first loglet should be the easiest one to get right. Faster loglets come later through `reconfigExtend`. The migration path is itself a feature that gets tested.

**P6. The state machine above the log is a stack of engines** (from the SOSP '21 paper). Batching, sessions, leases, snapshots and similar features are separate layers with propose/apply hooks. Applying an entry is deterministic and has no side effects.

### Storage (sled, S2)

**P7. Log storage is append-only segments, not a clever tree.**
- Sealed loglets are immutable.
- Segment files plus a sparse index are enough.
- Trimming is aligned to segments, so it means deleting files, with no compaction.
- sled's ongoing rewrite shows the cost of scattering page fragments across a log: too much disk space used and too much write amplification.

**P8. Use a proven local store** for replica state: RocksDB, SQLite, or similar. sled describes itself as beta and has a format migration coming before 1.0.

**P9. Acknowledge only after durability.**
- A loglet acknowledges an append only after the data is fsynced to a majority, or is durable in object storage.
- Batching (group commit) is allowed. Acknowledging before the flush is not.
- A periodic flush like sled's 500 ms default would break P2's safety.

**P10. A loglet backed by object storage is a first-class option.**
- S2 shows that durability with no local disk and sub-50 ms p99 is achievable using an S3 Express quorum.
- Conditional writes or fencing tokens can implement `seal`.

### Testability (Polar Signals, sled, S2)

**P11. Core protocol logic is a set of synchronous state machines.**
- Every protocol component implements only `receive(msg, now) -> Vec<(Msg, Dest)>` and `tick(now) -> Vec<(Msg, Dest)>`. There is no `async`, and no direct use of clocks, randomness, or IO.
- IO dependencies (disk, object store, MetaStore) are themselves state machines that are reached by messages.

**P12. One component, the bus or driver, owns the four DST ingredients:**
- scheduling
- time
- randomness, from one seeded RNG
- fault injection, implemented **once** at the bus: fail, drop, delay, reorder, or duplicate

**P13. Async glue is tested by simulating the whole binary.**
- Every decision, including client-side retries, resolving unknown outcomes, deduplication and refreshing the chain, lives in the sync state machines. The async layer only adapts (decode, feed, encode).
- That thin layer is later covered by **plain turmoil**: a simulated network, crashes and partitions on a single-threaded Tokio runtime with a paused clock.
- Dependencies' wall-clock time and randomness are *not* controlled. This is acceptable as long as it never changes behavior (see D14).
- This covers the logic that Polar Signals says leaks into production drivers.

**P14. Determinism is checked in CI, not assumed.** A meta-test runs the same seed twice and diffs the TRACE logs byte for byte. Any difference fails the build.

### Minimal and type-driven

**P16. Make illegal states unrepresentable.**
- Newtypes for every identifier and position: `LogPos`, `LogletId`, `ChainVersion`, `NodeId`, `Epoch`. No bare `u64` crosses an API.
- Lifecycle states are encoded in types. For example, `Loglet<Open>` versus `Loglet<Sealed>`: only `Open` has `append`, and `seal(self) -> (Loglet<Sealed>, LogPos)` consumes the open handle.
- Every error is an exhaustive `enum` that callers must `match`. `Sealed` is a variant, not a string.

**P17. Let the compiler enforce DST discipline.**
- Core crates are `#![forbid(unsafe_code)]` and `#![no_std]`-style, or at least have no dependency on `tokio`, `std::time` or `rand`.
- Time and randomness come in only as parameters (`now: Instant` newtype, `&mut impl Rng`), so the compiler rejects hidden sources.
- Clippy `disallowed_methods`/`disallowed_types` ban `Instant::now`, `SystemTime::now`, `HashMap::new`, `thread::spawn` and `unwrap` in core crates.

**P18. LOC budget.** The number of lines in each crate is tracked in CI. A new abstraction must remove more lines than it adds, or carry an invariant the compiler then checks.

**P15. If you can't state the invariant, don't build the feature** (from the sled guide). Every component ships with its invariants (see §5) and a checker in the simulation.

---

## 3. Reference architecture (initial sketch)

```
             ┌──────────────────────────────────────────────┐
  Clients ──►│ Replica                                      │
             │  API personality (KV / ZK-like / ...)        │
             │  Engine stack: Batching → Session → Lease …  │
             │  Local store (RocksDB) + apply loop          │
             │  VirtualLog client (cached chain)            │
             └───────────────┬──────────────────────────────┘
                             │ append / checkTail / readNext / trim
             ┌───────────────▼──────────────────────────────┐
             │ VirtualLog: routes by position to loglets    │
             │ reconfigExtend / Truncate / Modify           │
             └──────┬─────────────────────────┬─────────────┘
                    │                         │ chain CAS (rare)
   ┌────────────────▼─────────────┐   ┌───────▼───────────┐
   │ Loglets (chain)              │   │ MetaStore         │
   │  [0,T1)  ObjectStoreLoglet   │   │ versioned register│
   │  [T1,T2) NativeLoglet        │   │ + conditional put │
   │  [T2,∞)  NativeLoglet (tail) │   └───────────────────┘
   │   = Sequencer + N LogServers │
   └──────────────────────────────┘
```

---

## 4. Component contracts (summary)

| Component | Must guarantee | May fail at |
|---|---|---|
| Loglet `append` | Durable and totally ordered once acknowledged | Availability, for example when the sequencer is dead |
| Loglet `seal` / `checkTail` | Succeed with only a quorum alive. The tail returned after seal is final | Only when a quorum is lost |
| Sequencer | Unique, gap-free positions within its loglet | Anything: no failover, because recovery is a reconfiguration |
| LogServer | Stores entries durably and rejects writes after seal | Crashes. Loses only unsynced data, which was never acknowledged |
| MetaStore | Linearizable conditional writes on the chain version | Availability blocks reconfiguration only, not appends to a healthy tail |
| VirtualLog client | Never sends an append to a non-tail loglet once it has seen a newer chain | Stale cache, which is fixed by refreshing |
| Apply loop | Deterministic, with no side effects, and idempotent on replay | — |

---

## 5. Invariants (checked in simulation)

### Log safety
- **I1 Durability:** every acknowledged append is readable at its position forever, until it is trimmed.
- **I2 Agreement:** every reader sees the same entry at any given position.
- **I3 No gaps:** positions below the committed tail are all filled, or explicitly trimmed.
- **I4 Monotonic tail:** the `checkTail` results a client observes never decrease.
- **I5 Seal finality:** after `seal` returns tail `T`, nothing is ever committed at a position ≥ `T` in that loglet.
- **I6 Single writer tail:** at most one loglet in the latest chain accepts appends.

### Chain and MetaStore
- **I7 Version monotonicity:** chain versions strictly increase. No two different chains share the same version.
- **I8 Contiguity:** each new loglet starts exactly at the sealed tail of the previous one. There are no overlaps and no holes.
- **I9 Sealed-before-extend:** a chain `v+1` that adds loglet `L'` is written only after the previous tail loglet `L` is sealed.

### Replicas and state machines
- **I10 Replica convergence:** two replicas that have applied up to the same position have identical state (compared by hash).
- **I11 Linearizable reads:** a read that follows `sync()` reflects every write acknowledged before the `sync()` started.
- **I12 Exactly-once apply:** replaying the log, or recovering from a snapshot plus the log suffix, gives the same state as a full replay.

### Liveness (checked over bounded runs once faults stop)
- **L1:** if a quorum is up and the MetaStore is available, appends eventually succeed, even with a dead sequencer, because of reconfiguration.
- **L2:** a stalled reconfiguration (a crash in the middle of seal or extend) is completed or retried by another actor.

---

## 6. Initial test plan

### Layer 1: State-machine DST (core protocol)
- **Harness:** a custom single-threaded bus with a priority queue keyed on delivery time, one seeded RNG, and the seed printed at startup.
- **Components under test:** Sequencer, LogServer, the NativeLoglet seal and checkTail logic, the MetaStore emulator, the VirtualLog client, and the reconfiguration driver.
- **Faults the bus injects:**
  - drop, delay, reorder, or duplicate a message
  - return an error from an IO message, before or after it takes effect
  - crash and restart a node, losing unsynced state
  - partition the network
  - skew the clock and jump time forward
- **Workloads:**
  - concurrent appenders
  - readers tailing the log
  - forced reconfigurations at random points
  - sequencer kills
  - seals racing with appends
  - two reconfigurations racing each other
  - trimming during reads
- **Checking:** invariants I1–I9 after every delivered event. A history checker runs at the end of each run (consistency for a linearizable log).
- **Shrinking:** on a failure, remove client operations and faults until the smallest failing set remains (as in the sled guide).

### Layer 2: Whole-binary simulation (async glue)
- **Harness:** plain turmoil, with `DST_SEED` read from the environment. It drives turmoil's RNG and Tokio's `rng_seed` (`--cfg tokio_unstable`), or `select!` uses `biased;`. Set a realistic epoch.
- **Fakes:** an in-memory object store and an in-memory MetaStore, each running as a host on the simulated network.
- **Tests:**
  - client retries with the same `txn_id` through a different replica (at-most-once)
  - clients refreshing the chain on `Sealed`
  - durability after a crash, from the client's point of view
  - replicas converging (I10–I12)
- **Hygiene checks:**
  - no `parking_lot` in Tokio's feature set
  - seeded hashers, or `BTreeMap` wherever order matters
  - no `std::time` outside the driver
  - no `thread::spawn` in core crates

### Layer 3: Determinism meta-test
- Run N seeds twice each and diff **our structured event log** byte for byte. CI fails on any difference.
- In Layer 1 this is exact. In Layer 2 it ignores wire bytes, such as hyper's `Date` header.

### Layer 4: CasStore conformance suite (P2, later)
- One set of test functions, generic over `S: CasStore`. They run against the in-memory fake on every PR, and against MinIO or LocalStack S3, DynamoDB Local and a Postgres container in CI.
- **What it checks:**
  - `put_if_absent` races
  - `put_if_version` conflicts
  - the ordering and consistency of `list_from` immediately after writes
  - behavior on the largest allowed item or object
  - error mapping into our exhaustive error enum
- This is what makes DST results apply to the real backends.

### Cadence
- **Every PR:** a fixed set of seeds plus about 100 random seeds per layer.
- **Nightly:** thousands of seeds, with failing seeds saved as regression cases.
- **Bug ledger:** a running document of bugs found, each with its seed and the invariant it broke.

### Milestone order
1. Bus, RNG, and the invariant-checker skeleton, together with the in-memory MetaStore.
2. Loglet v0, the simplest one to get right, plus the VirtualLog. Seal and extend get tested before any optimization.
3. Replica apply loop plus a KV personality, checked against I10–I12.
4. NativeLoglet (sequencer and LogServers), then a **live migration test** from v0 to Native.
5. Whole-binary turmoil layer and the determinism meta-test in CI.
6. Object-store loglet and tiering of sealed loglets.
7. (P2) A `CasStore` conformance suite run against real backends.

---

## 7. Determinism hazards checklist

- [ ] `HashMap`/`HashSet` iteration that affects behavior
- [ ] Branch randomness in `tokio::select!` (seed the runtime RNG, or use `biased;`)
- [ ] `Instant::now()` or `SystemTime::now()` outside the driver
- [ ] `getrandom`, `rand::thread_rng` or `fastrand` used in dependencies
- [ ] Tokio's `parking_lot` feature enabled (the `full` feature turns it on)
- [ ] Threads spawned by dependencies, or real network or file IO
- [ ] UUID generation (mock it, or derive it from the seeded RNG)
- [ ] Float or locale formatting that differs across platforms, in logs used by the meta-test

---

## 8. Known trade-offs

- **State-machine discipline adds mental overhead.** Logic tends to leak into drivers (the Polar Signals lesson). Mitigation: keep drivers thin and cover them with Layer 2.
- **Building loglets without failover moves the complexity into reconfiguration.** Reconfiguration has to be fast and heavily tested.
- **Object-storage durability adds latency and cost per request.** It needs batching, and possibly a native loglet in front of it as the hot tail.

---

## 9. Open design questions (to grill)

These are worked through in the design review that follows. Answers will be recorded here.

### Decided

**D1. Shape: a library plus a thin server.**
- The core is a Rust library containing the VirtualLog, the loglets and the state machines.
- A small binary hosts it and exposes a **transactional key-value API over gRPC**.
- The server is just a driver, with no logic of its own.

**D2. Loglet backends: object storage, DynamoDB and PostgreSQL.**
- All three are managed or external durable stores. We don't build our own disk quorum at first.
- Implication: all three support conditional writes:
  - S3 `If-None-Match`
  - DynamoDB `attribute_not_exists`
  - a Postgres primary-key or unique constraint
- So all three can sit behind **one generic loglet over a small conditional-write trait**, with one thin adapter per backend. This keeps the line count low and puts the protocol logic in a single place that DST can test.

**D3. One generic CasLoglet.** It speaks the store request/response messages and never calls a `CasStore` directly; a driver or world runs those calls. (Originally sketched as `CasLoglet<S: CasStore>`.)
- `CasStore` has three methods: `put_if_absent`, `get` and `list_from`.
- The S3, DynamoDB and Postgres adapters do no protocol work of their own.
- `seal` and `checkTail` are written once.

**D4. No leader: any replica appends by racing a conditional write.**
- The protocol rules that follow from this (each must hold, or the log can get holes or break seal):
  - **W1:** a writer may try position `p+1` only after it has *read* position `p` and seen a data entry there. Seeing a `Seal` there means stop. This rules out holes.
  - **W2:** `seal` = write a `Seal` marker at the first empty position with `put_if_absent`. If that fails, read what is there and move forward. Once `Seal` is at `T`, rule W1 means nothing can ever be written at `T+1` or later.
  - **W3:** each replica batches its pending transactions into one entry per attempt. This cuts contention and requests.
  - **W4:** positions are encoded as fixed-width, zero-padded keys behind a `LogPos` newtype, so lexicographic order (S3 list) equals numeric order.
- An entry is either data or a seal, and the compiler forces every reader to handle both.

**D5. Serializable transactions, validated at apply time (OCC).**
- A transaction carries `{read_set: [(Key, Version)], write_set}`.
- Every replica checks it in log order, deterministically: if every read version is still current, it commits; otherwise it aborts.
- Commit or abort is a pure function of the log prefix, so every replica reaches the same answer with no locks and no coordination.

**D6. Scale: control-plane workloads.**
- Target: up to about 100–500 appends per second per log, with latency anywhere from milliseconds to around 100 ms.
- Leaderless conditional writes plus per-replica batching are enough at this scale.
- To scale further, shard into more logs.
- If one log ever needs more throughput, add a loglet with a sequencer via `reconfigExtend` instead of redesigning.

**D7. The MetaStore reuses `CasStore`, and its backend is configured separately from the loglet backend.**
- For example: S3 for the MetaStore and DynamoDB for the log.
- The trait gains `put_if_version(key, bytes, expected) -> Result<Version, Conflict>`, built on:
  - the S3 `If-Match` ETag
  - a DynamoDB condition on `version`
  - Postgres `UPDATE … WHERE version = $v`
- Each loglet's backend is recorded *in the chain* as an exhaustive enum, `LogletConfig::{S3 {..}, Dynamo {..}, Postgres {..}}`, so different sections of one log can live on different backends.
- Adding a new backend is a compile error until every `match` handles it.

**D8. Tailing: polling only.**
- Each replica polls `list_from(applied + 1)` with backoff, so there is one code path for every backend.
- Read freshness is limited by the poll interval. Linearizable reads must `sync()`, which means one `checkTail` per read.
- GET/LIST cost grows with replicas × poll rate, so the poll interval needs to be configurable.

**D9. Reconfiguration is manual and operator-triggered only.**
- There is no failure detector and no automatic policy, such as rolling to a new loglet by size or age.
- An admin RPC on any replica runs seal, then `checkTail`, then `put_if_version(chain)`.
- The RPC is idempotent, and racing admins are resolved by the chain version.
- General stance: **prefer manual operation to automation.** Anything automatic has to justify its code and its failure modes.

**D10. Replica state is an in-memory `BTreeMap<Key, (Version, Value)>`, with snapshots stored in plain S3.**
- Snapshots don't use `CasStore`. They are immutable objects keyed by `LogPos`, written and read with plain S3 PUT/GET.
- Restarting a replica means loading the latest snapshot and then replaying the log suffix.
- There is no RocksDB, and the state machine stays fully deterministic.

**D11. Transactions follow DynamoDB's model, with typed conditions.** This replaces the read-set form in D5; the idea of validating at apply time stays.
- A transaction is one log entry: `Txn { id: TxnId, ops: Vec<Op> }`.
- Each op is `Put(Key, Value)`, `Delete(Key)` or `Check(Key)`, together with `Option<Condition>`, where `Condition` is one of `Exists`, `NotExists` or `VersionEq(Version)`.
- At apply time, all conditions are evaluated against the state at that log position. If they all pass, every write is applied and each key's version increases. Otherwise nothing is applied, and the result is `Aborted { failed_op: usize, reason }`.
- There are no interactive transactions. Clients do read-modify-write using `VersionEq`.
- There is no expression language.

**D12. Read consistency is a typed choice on each request.**
- `enum ReadConsistency { Stale, Linearizable, AtLeast(LogPos) }`:
  - `Stale` reads local state.
  - `Linearizable` calls `sync()` (checkTail, then apply up to the tail) and then reads.
  - `AtLeast(pos)` waits until the replica has applied up to `pos`. Commit returns that `LogPos`, which gives read-your-writes.
- `TransactGet` reads several keys from one applied position.

**D13. Idempotency: a client-supplied `TxnId` plus a deduplication window.**
- The dedup table is part of the replicated state machine. It is bounded by a window of log positions, included in snapshots, and therefore deterministic.
- If a replica's append has an unknown outcome, the replica reads position `p` back and checks for its own `TxnId` there.

**D14. Simulation stack: our own bus now, plain turmoil later. No madsim and no mad-turmoil.**
- All protocol and client decision logic runs on the custom bus from day one.
- Plain turmoil is added at milestone 5 for crash and partition tests of the whole binary.
- The determinism meta-test compares our structured event log.

**D15. A shared `CasStore` conformance suite, at P2 priority (later).**
- It runs against the fake and all three real backends (§6, Layer 4).
- It is not on the initial critical path. Until it exists, the fake's semantics are taken from backend docs, and DST results carry that risk.

**D16. One log per `VirtualTable`** (id type `VirtualTableId`; written "virtual table" in the docs).
- Each virtual table has its own VirtualLog, chain (MetaStore record) and snapshots.
- A transaction is scoped to a single virtual table.
- Operators create virtual tables manually. Sharding is done by hand, and there is no routing or split/merge code.

**D17. No membership.**
- Replicas never talk to each other. They share only the backend configuration and poll it.
- Any replica can serve any client from behind a plain load balancer.
- Adding or removing a replica means starting or stopping a process.

**D18. Snapshots and trimming are manual admin RPCs.**
- `snapshot(table)`: a replica writes `state@pos` to S3.
- `trim(table, pos)`: allowed only when a snapshot at a position `≥ pos` exists. The type system enforces this: trim takes a `SnapshotRef` proving the snapshot exists, not a bare position.
- A new replica starts from the latest snapshot and then replays the log suffix.

**D19. Encoding: Rust domain types with serde and postcard for log entries and snapshots.**
- Each format sits inside a versioned enum envelope (`enum EntryV { V1(..) }`).
- Protobuf (prost) is used only at the gRPC edge. Conversion into domain types is `TryFrom`, so `Option`-heavy proto types never get past the edge.

**D20. Typed hard size limits, with no chunking.**
- Limits:
  - encoded log entry ≤ ~350 KB (fits DynamoDB's 400 KB item limit)
  - key ≤ 1 KiB
  - value ≤ 64 KiB
  - ≤ 100 ops per transaction
- They are enforced at the gRPC edge by bounded newtypes (`Key::try_from`, `Value::try_from`), so code inside the edge can't hold an oversized value.
- A replica's batch is split so that each entry fits the limit.

**D22. A key's version is the position of the transaction that last wrote it: `struct Version { pos: LogPos, idx: u16 }`.**
- Because of batching (D28), one log position can hold several transactions, so `idx` is the transaction's index within that entry.
- There is no per-key counter.
- Versions are unique across the whole virtual table and ordered by `(pos, idx)`.
- Clients compare versions only for equality (`VersionEq`).
- A commit returns `Committed { pos, idx }`. That is also the new version of every key the transaction wrote, and `pos` can be passed to `AtLeast(pos)` for read-your-writes.

**D23. No client SDK. v1 ships only a gRPC `.proto`.**
- All retry, unknown-outcome, chain-refresh and deduplication logic lives in the server's state machines.
- The client contract has two parts:
  - `txn_id` is a required 16-byte field.
  - On `UNAVAILABLE` or `DEADLINE_EXCEEDED`, the client may retry with the same `txn_id` through any replica, and the transaction is applied at most once.

**D24. Libraries: tokio + tonic/prost, plus one client library per backend.**
- **S3:** the `object_store` crate. `PutMode::Create` maps to `put_if_absent` and `PutMode::Update` to `put_if_version`. GCS and Azure come later almost for free.
- **DynamoDB:** `aws-sdk-dynamodb`.
- **Postgres:** `tokio-postgres`.

**D25. Four crates. Cargo enforces the direction of dependencies.**
- `core`: types, `CasLoglet`, VirtualLog, transaction apply and the replica state machine. It does not depend on tokio, `std::time` or rand, and it uses `#![forbid(unsafe_code)]`.
- `sim`: the bus, the in-memory `CasStore` fake and the invariant checkers. Dev-only.
- `adapters`: the `object_store`, DynamoDB and Postgres implementations of `CasStore`.
- `server`: the tonic driver and `main`.

**D26. Lines-of-code budget enforced in CI: `core` ≤ 3k, total ≤ 6k.**
- Counted on non-test code, excluding the `sim` crate and generated proto code.
- Going over requires an explicit budget increase in a PR.

**D27. DynamoDB loglet layout.**
- One DynamoDB table can hold every virtual table.
- Partition key: `vt#<VirtualTableId>#ll#<LogletId>`, unique for each loglet. Sort key: `LogPos`.
- `list_from` is a `Query` with `ConsistentRead` and `SK >= pos`.
- Different virtual tables, and different loglets within one chain, land in **different partitions**.
- **Constraint:** about 1,000 WCU/s per partition, at 1 WCU per KB written, caps the tail loglet of one virtual table at roughly **1 MB/s of entries** on DynamoDB. For example, 500 appends/s works only with entries of about 2 KB or less. Above that, use more virtual tables or a different backend for that table.

**D28. Batching is plain group commit, taken from mds without its writer-role machinery.**
- **Flush rule:**
  - Each replica keeps **one append in flight**, with no linger timer.
  - Transactions that arrive meanwhile queue up, and the next entry takes as many as fit.
  - Batches grow on their own as the backend slows down. This also matches W1, since we can't pipeline anyway.
- **Caps:**
  - at most 350 KiB and 256 transactions per entry
  - the first queued transaction always goes in
  - a transaction that can't fit in an entry on its own is refused at the gRPC edge with `TooLarge`
- **Backpressure:** the queue is bounded (default 4096). When it is full, the replica answers `UNAVAILABLE`, and clients back off and retry with the same `txn_id`.
- **Identity:**
  - Every entry carries `BatchId { replica: ReplicaId, seq: u64 }`.
  - `ReplicaId` is a random u128 picked at process start, so there is no config and no epochs.
  - A replica compares this id when it reads a slot back, after a lost race or an unknown outcome.
- **When a write doesn't succeed:**
  - Lost race (the slot holds someone else's `BatchId`): **resend the same entry** at the next slot, following W1.
  - Unknown outcome: read the same slot back. If it holds our `BatchId`, the write succeeded. If it's empty, retry the same slot. If another batch is there, it's a lost race.
- **Replies:** each caller gets its own `Committed { pos, idx }` or `Aborted { .. }`, and only after the entry is applied locally.
- **Retries while pending:** if a retry with the same `txn_id` arrives while the transaction is still queued or in flight, the reply is redirected to the new caller instead of queuing a duplicate. A transaction that already committed is answered from the dedup window (D13).
- **Not taken from mds:** epochs, writer roles, heartbeats, ranked takeover, re-batching on retry.
- Amended on 2026-12-26 by D92: an entry is resent only below its bound. When no slot below the bound is free, its transactions go back to the front of the queue, even when the queue is full, and into a new entry. This is the one case of re-batching.

**D29. Encoding: `serde` and `postcard` are the only dependencies allowed in `core`.**
- Both are pure and deterministic. The dependency check allows exactly these two and rejects runtimes, clocks and randomness anywhere in core's dependency tree.
- Deserialization always goes through the same validating constructors as normal construction, so bytes can never produce an invalid value.

**D30. A seal is local to its loglet and does not use a virtual-log position.**
- A sealed segment covers the data positions `start..end`.
- The Seal marker is stored at key `end` inside the old loglet only, and the next loglet starts at `end`.
- Readers of the virtual log never see a Seal entry.

**D31. Small type rules settled at the types review.**
- A transaction may not touch the same key twice, as in DynamoDB.
- `VirtualTableId` is 1–64 characters of `[a-z0-9-]`.
- Reads and writes have separate error types, and only writes can return `Indeterminate`.

**D32. E1 leftovers, settled.**
- `StoreError` is renamed to `WriteError`, to sit alongside `ReadError`.
- The 350 KiB entry cap is enforced by the batcher, using the encoded length.
- There are no checksums or magic bytes. We rely on backend integrity and the versioned envelope.
- `DecodeError::Invalid` carries no detail.

**D33. The simulator uses its own small PRNG**, xoshiro256** seeded through splitmix64, with no dependency. A given seed produces the same run forever, across upgrades.

**D34. How faults are injected in simulation.**
- **The bus injects network faults:** dropped, duplicated or extra-delayed messages, plus crash and restart of a node through a `World` hook. A crashed node loses its in-memory state.
- **The in-memory store fake injects storage faults:**
  - a write can fail before it is applied (`Unavailable` or `Throttled`)
  - a write can be applied with the reply `Indeterminate`
  - reads can fail with `Unavailable` or `Throttled`
- The fake draws these from its own RNG, derived from the run seed.
- This split keeps the bus independent of message types.

**D35. Planted bugs used to prove the harness must be rare.** Each fires in at most 5% of seeds, and must still be caught within 1,000 seeds and reproduce exactly.

**D36. Simulation runs come in two sizes.**
- `make check` runs at most 1,000 seeds per test, so it finishes in seconds.
- `make sim-pulicat-sm` runs 10,000 or more seeds in release mode. It is used nightly and before every checkpoint report.
- The seed count is set by an environment variable.

**D37. A write's outcome is never guessed.**
- **R1:** after any write outcome other than `Written` (`AlreadyExists`, `Indeterminate`, an error, or a lost reply), the writer reads the slot back and compares the `BatchId`.
  - The network can duplicate a request, so `AlreadyExists` may be the writer's own entry.
  - `AlreadyExists` is read back at once. After an error the read-back waits for the next tick, so a store that throttles or fails is not asked again at once.
- **R2:** an empty read-back never counts as a failure. The writer puts the same bytes to the same slot again.
  - That retry is idempotent, because a rewrite with the same `BatchId` is recognised as its own.
  - No timeout ever decides an outcome, because a write with an unknown outcome can land arbitrarily late.

**D38. Shape of the loglet, settled at the types review.**
- One `CasLoglet` state machine has three roles: writer, sealer and reader, each with at most one call in flight. They share one address and one request counter, and they crash together.
- The loglet exchanges `ToStore`/`FromStore` messages and addresses only two logical destinations, `Store` and `Caller`.
- Store replies are matched by `ReqId { replica, seq }`. Each incarnation gets a new `ReplicaId`, so replies to requests sent before a crash are ignored.
- The caller builds the `BatchId`, and the loglet re-puts the same bytes when it retries.
- `Tail` is `Open { next } | Sealed { end }`.
- The test machinery (ledger, store snapshot and invariant checks) lives in `sim`, not `core`.
- Amended on 2026-12-26 by D93: a call that is asked again keeps its `ReqId`.

**D39. The loglet's input is bounded by types.**
- `Append` takes an `EncodedEntry`, which the batcher builds with a size check: `EncodedEntry::new(entry) -> Result<_, TooLarge>`. An oversized entry can't reach the loglet.
- The loglet keeps no internal queues. It takes one call per role at a time and answers `Busy` to any extra call, so the batcher holds the only queue.
- Amended on 2026-12-26 by D92: the batcher also gives the entry its bound, `EncodedEntry::new(entry, before)`.

**D40. Liveness is proven with a quiet phase.**
- Faults run for the first ~70% of each simulated run, with safety checked after every event throughout.
- After that, faults stop.
- By the end of the run, every outstanding call must be answered and every requested seal completed, in 100% of seeds.
- Completion is never promised while faults are still active.
- `loglet.rs` is accepted at 545 lines, since the shared claim routine spells out each read-back case.

**D41. Sealing under constant load is accepted as is.**
- A sealer can lose the race for the next slot repeatedly while writers keep appending. Nothing in the protocol guarantees it wins against writers that never stop.
- Sealing is a rare, manual operator action, and the operator can retry. No fairness mechanism and no writer backoff are added.

**D42. VirtualLog shape, settled at the types review.**
- Each replica's `VirtualLog` contains one `CasLoglet` per segment.
- Callers never see reconfiguration:
  - `Append` can't fail. On `Sealed`, the VirtualLog waits for the new chain and retries on the new tail.
  - `ReadNext` returns `SegmentEnd { next }` at a segment boundary.
- The admin request is `Extend { after: LogletId, new: LogletConfig }`. Naming the loglet being extended makes a rerun after a crash idempotent.
  - The new loglet's id is the chain's maximum id plus 1, so racing admins build identical chains.
- The backend `StoreVersion` decides the chain compare-and-swap. The `ChainVersion` inside the record says which copy is newer.
- Sealed segments may be empty (`start..start`), so extending an empty tail still seals it rather than dropping it.
- There is no chain compaction.
- Internal state types are private.
- `core` must stay at or under 2,100 lines once E4 is complete.
- Amended on 2026-12-26 by D92: `Append` answers `PastBound` when every position below the entry's bound is taken, also after the entry has moved to the new tail.
- Amended on 2026-12-26 (issue #27): `CheckTail` answers `TailSealed` when the tail turns out to be sealed. It used to wait for the new chain, as `Append` does. That kept `ReadNext` from running, because the two share one role (see D44).

**D43. The replica (E5) has three checkpoints, and `core` stays at or under 2,900 lines after E5.**
- C5-0: types only.
- C5a: transaction apply, checked against a naive reference model.
- C5b: group commit, at-most-once retries through other replicas, and the read modes.

**D44. Replica shape, settled at the types review.**
- `KvState::apply_entry(pos, entry)` is a pure function that returns `Result<Vec<TxnOutcome>, NotNext>`. Applying at the wrong position is a typed error.
- The dedup window is 8,192 log positions and is part of the replicated state. Clients must retry within it.
- Reads wait at most 10 s, and at most 4,096 can be held. Past either bound they are refused with `Unavailable`.
- The admin `Extend` goes through the replica. A busy log answers `Unavailable`.
- `applied()` is the first unapplied position.
- A retry with the same `txn_id` while the transaction is pending moves the reply to the new caller. The earlier caller is not answered by this replica.
- The 2,900-line cap for `core` stays a target for E5. It is not enforced in CI.
- Amended on 2026-12-26 by D92: "within it" is about when an attempt reaches a replica. How long the replica then takes to store its entry does not matter.
- Amended on 2026-12-26 (issue #27): a waiting read never stops the replica from applying the log.
  - When an `Extend` stops between the seal and the chain write, nobody knows where the log ends until another `Extend` writes the chain. The replica goes on applying the entries below the seal, which are committed.
  - A linearizable read waits in that state. It is still answered only from a tail check that was sent after the read arrived, and a check that finds a seal answers no read. The replica checks the tail again after each page it applies, also after its first read of the next loglet. If that does not come within the 10 s, the read is refused.
  - Considered and rejected: answer the read at the seal position while the cached chain still ends with the sealed loglet. Another server may have written the next chain and committed an entry there, and the read would miss it. The answer would need a chain read that was sent after the read arrived.

**D45. Settled at the end of E5.**
- **Each call is answered once.** A duplicate that arrives while its call is still waiting is ignored and never answered. A copy that arrives after the answer counts as a new call, so the replica keeps no memory of answered call ids.
- **Long byte values in the trace.** Values over 32 bytes appear in the simulation trace as their length plus a 64-bit digest.
- **Sweep time.** The 10k-seed replica sweep runs in about 3 minutes.

**D46. How E6 runs against real backends.**
- DynamoDB Local runs as a Podman container (`amazon/dynamodb-local`).
- `make check` stays the fast loop: `core` and `sim` only, at most 20 s.
- A new `make check-all` also builds and tests `adapters` and `server`, including the tests against DynamoDB Local. It has no time limit.

**D47. E6 shape, settled at the C6-0 review.**
- **Proto pipeline:** `protox` (pure Rust), so no system `protoc` is needed.
- **Status codes:**
  - An aborted transaction is a normal result.
  - `Unavailable` maps to UNAVAILABLE.
  - `TooLarge` and invalid input map to INVALID_ARGUMENT.
- **DynamoDB writes:** anything that fails after a write may have been sent counts as `Indeterminate`, including timeouts, connection drops and 5xx. Misconfiguration counts as `Unavailable`, with a loud log. The SDK retries throttled requests only, in its standard mode with AWS's defaults for DynamoDB (4 attempts, backoff with full jitter from 1 s, a shared retry quota), all within the request timeout. A throttled request was not applied, so this cannot hide a write that landed; every other failure reaches the caller after one attempt.
- **Driver:**
  - One tokio task owns the replica.
  - Ticks every 50 ms, and an unanswered responder times out after 30 s.
  - The server writes the genesis chain at startup.
  - Admin is served on its own port.
- **Builds:** `make check-all` uses its own build directory, so `make check` stays fast.

**D48. `list_from` returns one page with an explicit `exhausted` flag.**
- Each store call makes exactly one backend request. For DynamoDB that is one `Query`, with `exhausted` true when no `LastEvaluatedKey` comes back.
- Core keeps paging only while `exhausted` is false. A short page never means the end of the log.
- The simulated store returns random short pages, so this path is tested in simulation.

**D49. Adapter details, settled at the C6a review.**
- `DynamoEndpoint` takes optional static credentials, for DynamoDB Local and tests. Otherwise it uses the standard AWS chain.
- A malformed stored item or key gives `Unavailable` plus a log line. Core gets no corruption error.
- Logs go to `eprintln!` for now. No logging crate yet.

**D50. Decisions taken at the E6 pause.**
- `make check` at about 31 s is accepted.
- The `core` budget becomes 3,300 lines once E8 starts.
- E8 shape: snapshot bytes are `Vec<u8>`, trim is its own trait (`TrimLog::trim(SnapshotRef)`), and `SnapshotRef` gets a checksum, only a placeholder for now.
- **Deferred work is tracked in code:**
  - Every item not built yet is an `unimplemented!("plain description")` placeholder at the place where it will live.
  - `make check` prints the list of these placeholders on every run, so the list can't go stale.

**D51. The store contract lives in its own crate.**
- `pulicat/contract` (`pulicat-contract`) holds `check_store_contract`, and depends on `pulicat-core` only.
- `pulicat-sim` and `pulicat-adapters` take it as a dev-dependency only, and `check-deps` allows exactly that edge. Sim and adapters still never see each other.
- It ships in no binary, so it stays out of the product LOC total and is shown on its own line, like sim.
- The sim `MemStore` runs the contract in `make check`. Real backends run it in `make check-all`.

**D52. A listing covers the group of its start key.**
- A key's group is its bytes up to and including the first `/`, or the whole key when it has none. So a group is one loglet's slot keys, or `chain` on its own.
- `list_from` returns only items of the start key's group: the first ones from `from` on, ascending, none skipped. It never returns an item of another group.
- `exhausted` means nothing more of that group remains. A page may say "not exhausted" and the next page be empty; DynamoDB does this when a page fills exactly to its limit.
- This matches DynamoDB, where one `Query` reads one partition, and one partition is one group.
- The sim `MemStore` also stops at the end of the group. S3 and Postgres must bound each listing to the group within its one request, with an S3 prefix or a Postgres upper key bound.

**D53. The largest stored value is 399 KiB.**
- `StoreValue` allows at most 408,576 bytes: 400 KiB less 1 KiB.
- DynamoDB counts keys and attribute names toward its 400 KB item limit. On DynamoDB Local a 409,520-byte value was stored and a 409,540-byte one rejected. The 1 KiB margin covers the keys, even with a 64-character virtual table name.
- Entries stay capped at 350 KiB, so only the chain could come near the limit.

**D54. Shape of the store contract.**
- `check_store_contract(&Stores<S>) -> Result<Observed, Vec<ContractViolation>>`.
- A backend supplies four stores:
  - `main`: over empty storage
  - `neighbour`: the same storage, another virtual table
  - `missing`: storage that does not exist
  - `impatient`: the same storage as `main`, but answers never arrive in time
- **14 checks:**
  - creates, replaces, and races of each
  - the smallest and largest values
  - the chain key
  - read-your-writes
  - listing order, bounds, paging and group scope
  - virtual-table isolation
  - `Unavailable` for missing storage, and `Indeterminate` for lost answers
- It returns every violation, not only the first. `Observed` counts short pages, and each backend's test asserts it saw some.
- It needs no async runtime. The race checks use a small join of futures inside the crate.
- The DynamoDB integration tests move into the contract run. Only the test of `execute` stays on its own, because it tests adapter code rather than a store.

**D55. One Postgres store over two tables: an append-only log table and a chain table.**
- `PostgresStore` implements the unchanged `CasStore` and picks the table by key. The split is internal to Postgres; DynamoDB keeps one table.
- **Log table** `(pk text COLLATE "C", sk text COLLATE "C", val bytea)`, primary key `(pk, sk)`, holding the same `pk`/`sk` strings as DynamoDB. It has no version column and is only ever written by `INSERT … ON CONFLICT DO NOTHING`, so it can be granted `SELECT, INSERT` only. A log row's version token is constant, because the row is never replaced.
- **Chain table** `(vt, val, ver bigint)`: one row per virtual table. It is created by `INSERT … ON CONFLICT DO NOTHING` and replaced by `UPDATE … SET ver = ver + 1 WHERE vt = $1 AND ver = $v`. The version token is `ver` as 8 big-endian bytes.
- `list_from` on slots is one statement, `pk = $1 AND sk >= $2 ORDER BY sk`. It never leaves the group, and it stops at about 1 MB of values (always at least one row), like DynamoDB.
- Each statement runs alone in autocommit at READ COMMITTED, against the primary.
- Errors are sorted by SQLSTATE:
  - Possibly applied: connection, shutdown and internal errors, I/O errors, and an elapsed per-call deadline.
  - Throttled: resource, serialization, deadlock, lock and statement-timeout errors.
  - Unavailable: everything else.

**D56. Postgres connections come from a `deadpool-postgres` pool over `tokio-postgres`.**
- One per-call deadline covers taking a connection and running the statement.

**D57. A Postgres store's configured name gives two tables, `<name>_log` and `<name>_meta`. A name over 58 bytes is refused when the store is built.**
- PostgreSQL silently cuts identifiers longer than 63 bytes, so two names could collide. 58 leaves room for the `_meta` suffix.
- A `.` is part of the name, not a schema separator.

**D58. TLS to Postgres is deferred.** E7b connects without TLS.

**D59. The store contract promises a version-checked replace only for the `chain` key.**
- Log slots are write-once: the core only creates them. A replace on a slot key is refused as `Unavailable` and changes nothing. Every store must do this, and the contract checks it (`slot_replace_refused`, its 16th check).
- `CasStore` keeps its signature, and there is still one `check_store_contract`. The doc of `put_if_version` states the rule.
- `Stores` hands out stores per virtual table, `{ open(vt), impatient(vt), missing }`, because each replace check needs its own `chain`. This replaces the fixed `main` and `neighbour` stores of D54.
- A new check pages through four largest-size entries, so a backend whose pages stop at about 1 MB shows a short page.

**D60. Pulicat lives in a monorepo, extractable and embedded behind gRPC.**
- This repo becomes the monorepo: `pulicat/{proto,core,sim,contract,adapters,server,cli}`, `kafka/...`, `bin/manifester`, `tests/e2e`, `tools`, `deploy`, `docs/{pulicat,kafka}`.
- Binaries are `manifester` (the shipped one, `serve --roles=controller,broker|controller|broker`) and `pulicat`. Kafka crates are named `mds-kafka-*`.
- Pulicat is embedded in each product for now. The Kafka controller runs it in-process and reaches it only through `pulicat-proto` over an in-process gRPC channel (`tokio::io::duplex`). The standalone `pulicat` binary keeps a shared service possible later; auth and quotas wait until then.
- `pulicat-server` is a library: `serve(Connections, Config)` on injected connections; `Config` is buildable from code, and `from_env` is one constructor. Injected stores stay with the whole-server simulation.
- Pulicat logs through `tracing`; only binaries install a subscriber, so a host captures pulicat's logs.
- `check-deps` keeps pulicat extractable: pulicat crates depend only on `pulicat/`; controller crates see only `pulicat-proto`; outside `pulicat/`, only `manifester` depends on `pulicat-server`. Line budgets are per system.
- New Kafka crates follow `docs/kafka/conventions.md`; existing pulicat code keeps its layout.

**D61. S3 is used as a write-ahead log: conditional PUT and GET of exact object keys, nothing else.**
- `put_if_absent` is a PUT with `If-None-Match: *`; `put_if_version` (the chain only) is a PUT with `If-Match` on the entity tag. The version token is the entity tag as the server returns it, quotes included.
- Entity tags are content hashes, so identical bytes repeat a version. That is safe because only the chain is ever replaced and its bytes carry a chain version that only increases.
- Object keys are `<prefix>/vt:<virtual table>/ll:<loglet>/<position>` and `<prefix>/vt:<virtual table>/chain`. Neither a `KeyPrefix` nor a `VirtualTableId` can contain `:`.
- The store never lists, deletes, copies, renames, writes in parts or overwrites without a precondition. `clippy.toml` forbids those `object_store` methods, and the S3 contract test routes every request through a guard that fails on anything but a GET of an object or a conditional PUT.

**D62. `list_from` reads the run: the items at consecutive positions starting exactly at `from`, ending at the first missing position.**
- This replaces "every item of the group from `from` on". The core's log is dense (slot `p` is written only after `p - 1` holds data, and nothing is deleted), and its walk already stopped at a gap, so the core did not change.
- The in-memory store, DynamoDB and Postgres cut each page at the first gap. The contract's 17th check, `listing_stops_at_a_gap`, pins it.
- The S3 store GETs up to 8 positions together and keeps the run up to the first miss. Because the written slots form a prefix that grows one slot at a time, that page is the store's state at one instant. Trim (E8) must never read below the trim point.

**D63. S3 failures are classified from the `object_store` error text and transport kind.**
- `object_store` 0.14.2 keeps the HTTP status and S3 error code private, so the store reads them from the error text (`<Code>…</Code>`, `status code: NNN`).
- `NoSuchBucket`, 403 and other 4xx are `Unavailable`; 409, 429 and `SlowDown` are `Throttled`; other 5xx and transport failures are `Indeterminate` for writes; a connect failure is `Unavailable`; a failure with no HTTP information is `Indeterminate`. `object_store`'s own retries are off.

**D64. Local S3 is SeaweedFS; MinIO is no longer used.**
- `podman run -d --rm --name pulicat-seaweedfs -p 8333:8333 docker.io/chrislusf/seaweedfs:4.56 mini -dir=/data -bucket=pulicat -master.telemetry=false`, with dummy keys. S3 tests run when `S3_ENDPOINT` is set (`http://localhost:8333`).
- A raw-HTTP probe showed SeaweedFS 4.56 enforces both conditions atomically: in 1,260 rounds of 16 concurrent writers on one key, every round had exactly one 200 and fifteen 412s.

**D65. The server serves S3 with `PULICAT_BACKEND=s3`.**
- `PULICAT_S3_BUCKET` is required and `PULICAT_S3_ENDPOINT` is optional. `PULICAT_META_TABLE` and `PULICAT_LOGLET_TABLE` are the key prefixes of the chain and the first loglet. The region, the static keys and the request timeout apply to S3 too.
- Operators create the bucket; the server never does.

**D66. `Extend` checks the new loglet before anything is written.**
- A loglet on a backend the process does not run, or with a table name or prefix it cannot use, answers `INVALID_ARGUMENT`.
- A loglet whose storage cannot be read answers `FAILED_PRECONDITION`. The check reads one slot no loglet uses (loglet 0, position 0); a read error does not tell a missing table or bucket from an outage, so one code covers both.
- Before this, either case sealed the tail and left an unreachable one, and no later `Extend` could seal it, so the log was stuck for good.
- Amended on 2026-12-26: `Extend` also checks that the next chain record fits in one stored value (D53). If it may not fit, the answer is `FAILED_PRECONDITION`, and the table can still be written. `Trim` frees the space.
  - Reason: the size was checked after the seal. The table then had a sealed tail and no new one, and no write completed until a `Trim` and another `Extend` (issue #37).
  - The end of the tail is not known before the seal. The record holds it twice, as the end of the sealed loglet and as the start of the new one. A position takes 1 to 10 bytes, so the check counts 10 bytes for each. For a short log that is up to 18 bytes more than the record will take.
  - Not covered: the record grows between the check and the chain write, because a snapshot records its attempt at that moment. The size is checked again before the write, and the answer is the same, but the tail is sealed. Writes wait until a `Trim` makes room and another `Extend` adds the tail.
  - An `Extend` of a tail that another server has already sealed gets the same check and the same answer. It cannot open the tail again.

**D67. Snapshots and trim follow the Delos and Corfu pattern, at loglet granularity, plus a time-based grace period (like Delta Lake VACUUM).**
- In v1, operators call the Admin `Snapshot` and `Trim` RPCs by hand.
- There are no automatic triggers and no background jobs.

**D68. Snapshot flow.**
- Check that there is something to do. Read the chain. If it has a published snapshot and lists no sealed loglet, read the slot of the first position the snapshot does not cover. When the slot is empty, answer with the published snapshot and change nothing. In every other case, also when the read fails, go on.
- Seal the tail with `Extend` (same config). P is the seal position.
- The replica answers `Capture` with an O(1) copy of its state, once it has applied P. Q is its applied position, and Q ≥ P.
- The attempt is recorded in the chain's garbage list. Its id is that chain version.
- Upload the object.
- A version-checked chain replace publishes the manifest. It retires the previous snapshot into garbage, and it drops every sealed loglet that ends at or before Q into garbage.
- At most one snapshot runs per process. Snapshots from different processes are not prevented. The first to publish wins, and the others answer `ABORTED` and stay as garbage.
- Amended on 2026-12-26: the first step is new. Without it, a snapshot of a quiet table did all the work and was then refused (issue #36).
  - The check reads the stores and not the replica's applied position, because the replica may not have applied another server's commits yet.
  - One empty slot is enough. A loglet's slots fill in order and the seal takes the next free one, so no later entry exists and the tail is not sealed.
  - The chain must list no sealed loglet, for two reasons. The tail then holds every position the snapshot does not cover, because a chain's first loglet never starts past its snapshot. And there is no loglet that a snapshot should retire.
  - An `Extend` of a quiet table leaves a sealed loglet listed, and `Trim` cannot delete it before a snapshot retires it. An `ok` would hide that. The snapshot goes on, and it answers `ABORTED` until there is a new commit.
  - A tail check through the replica was rejected. When an `Extend` stopped between the seal and the chain write, the tail check waits for a chain that only another `Extend` writes, and the snapshot would never get to its own `Extend`.

**D69. Snapshots live only in S3, whatever backend holds the log.**
- One object per snapshot, at `<prefix>/vt:<virtual table>/snap:<id>`.
- Written by multipart upload, in parts of at most 64 MiB. Completing the upload sends `If-None-Match: *`, so an object is never overwritten. Loads read it back with ranged GETs.
- The manifest (id, covers, location, bytes, parts, checksum) lives in the chain.
- A local-file store with the same behaviour serves the tests.
- Settings: `PULICAT_SNAPSHOT_BUCKET`, `PULICAT_SNAPSHOT_PREFIX` and `PULICAT_SNAPSHOT_S3_ENDPOINT`.

**D70. No resource spikes.**
- The replica state uses rpds persistent maps, with `Arc` keys and values. Copying it is O(1). A write while a copy is held copies only one path. imbl was rejected because it pulls `rand_core` into core.
- Amended on 2026-12-30: the keys and values are no longer wrapped in an `Arc`. rpds keeps each entry behind a shared pointer of its own, and it never clones a key or a value when it inserts or removes one. So the wrappers added two blocks to every key and nothing to the O(1) copy. A key held six blocks and about 178 bytes beyond its own bytes and its value's. It now holds four blocks and about 130 bytes, and a resource gate checks both.
- Encoding runs on its own thread, never on the driver task. It hands each part to the uploader only when the uploader asks. So at most 2 parts are in memory, 128 MiB.
- Uploads are paced by `PULICAT_SNAPSHOT_BYTES_PER_SEC` (default 16 MiB/s).
- Loading streams the object frame by frame.
- Tier-1 gates count allocations and bytes held. They do not time anything.

**D71. Checksums are CRC-64/NVME (crc-fast).**
- Each frame has its own checksum. The manifest holds a checksum over the whole object.
- Both are checked on every load.
- A missing or bad object makes the loader re-read the chain and retry 5 times. After that it refuses to start, and it names the snapshot.

**D72. Trim.**
- The chain keeps a garbage list. Each item records when its wait for the grace period started.
- Amended on 2026-12-27 by D94: the wait starts at a time of the meta store, in a chain replace of its own after the item left the chain. Snapshot makes this replace after its publish, and Trim makes it first for the items that have no time yet.
- Trim marks the due items (chain replace), deletes them whole, then forgets them (chain replace). A crash in the middle of the delete leaves the marks, and the next Trim finishes the job.
- Grace period: default 24 h. From the environment, at least 120 s (D82). Any value from code, for tests.
- Deletes run highest key first, in batches of 50 positions:
  - DynamoDB: `BatchWriteItem`, 25 keys per request.
  - Postgres: one `DELETE` per 50 positions. It needs the DELETE privilege only for Trim. Serving still needs only SELECT and INSERT on the log table.
  - S3: `DeleteObjects` with exact keys, never LIST.
- A refused permission answers `PERMISSION_DENIED`.
- Trim takes no position. The old `covers` field is reserved.

**D73. A gap is never the end of the log.**
- A loglet request is sent only while the cached chain is younger than 60 s and still lists that loglet. The chain is re-read at 30 s.
- A call on a loglet the chain no longer lists, or a read below the chain's first loglet, is answered `Trimmed`. The replica then refuses calls until the server reloads it from the snapshot.
- Amended on 2026-12-27 by D94: the reply counts only if the store gave it less than 60 s after the meta store gave the cached chain.
- An empty read inside a sealed loglet re-reads the chain. It does not report the reader as caught up.
- Reason: trimming deletes a loglet's seal marker, and that marker is what otherwise protects stale caches.

**D74. Accepted limits.**
- There is no chain re-read before an upload completes. An object that completes after its attempt was trimmed is an accepted leak. That was the user's decision. The sim counts these leaks.
- Multipart uploads that never complete are cleaned up by a bucket lifecycle rule (`AbortIncompleteMultipartUpload`).
- A restored replica still scans the tail loglet from its start to find the tail. The galloping search stays deferred.

**D75. Budgets and dependencies.**
- The pulicat-core budget is 3,650 LOC. The pulicat budget is 7,700 LOC.
- Core may depend on serde, postcard, rpds and crc-fast.

**D76. The whole-server simulation uses turmoil (0.7.2), not madsim.**
- Reason: turmoil runs the real tonic, hyper and h2 over a simulated TCP stack, and it is a plain dependency of one crate. madsim replaces tonic's transport, and needs `--cfg madsim`, patched forks (including getrandom) and a second full target directory.

**D77. The server takes an `Env`.**
- `Env` holds a replica-id source, the snapshot encoder mode and an optional injected backend: a meta store, a loglet-store lookup that may refuse a backend, and an optional snapshot store.
- Amended on 2026-12-27 by D94: `Env` no longer holds a wall clock. The server needs none.
- `serve` is `serve_with(Env::real(), ..)`.
- Injected stores are object-safe `DynStore` and `DynSnapshotStore` traits, with blanket impls over the core store traits.
- Reason: the simulation controls time, randomness and storage without the server depending on the simulation crates.

**D78. The simulation runs the snapshot encoder as a task.**
- In the simulation the encoder is `Encoder::Task`, a tokio task with the same demand-driven handoff as the thread. The request channel is bounded to one.
- Reason: an OS thread makes timing nondeterministic under turmoil. The bound of two parts in memory and the handoff code stay exercised.

**D79. `tokio_unstable` is set workspace-wide.**
- `--cfg tokio_unstable` is set in `.cargo/config.toml` for the whole workspace, so turmoil seeds tokio's internal RNG (the order of ready `select!` branches) from the simulation seed.
- Reason: one target directory. The flag only unlocks APIs.

**D80. The line budget rises for the simulation seams.**
- The `pulicat` budget rises from 7,700 to 7,850 LOC. `pulicat-core` stays at 3,650 LOC.

**D81. The whole-server simulation is `pulicat/server-sim`.**
- It is excluded from the line budget, like `pulicat/sim`. No crate may depend on it.
- Its stores wrap the sim's `MemStore` and `MemSnapshotStore` outside the simulated hosts, so data survives crashes.
- Store stalls and lost answers end at the adapter's request timeout, as a real adapter's do.

**D82. The trim grace must be longer than the chain cache age.**
- A server cut off from the stores keeps serving from its cached chain, which may be up to 60 s old. Trim deletes a loglet together with its seal. If the grace is shorter than the cache age, a stale server can write into a deleted loglet and acknowledge a commit that is not in the log. The whole-server simulation reproduces this with a grace under 60 s.
- The minimum grace is 120 s (`MIN_TRIM_GRACE_SECS`), twice the 60 s cache age; it was 1 h. The simulation trims only after the cache age has passed.
- Amended on 2026-12-27 by D94: a grace longer than the cache age was not enough, because the two were measured by different servers' clocks. Both are now measured by the stores' clocks.

**D83. The large whole-server sweep is `make sim-pulicat`.**
- `make check` runs 64 seeds. `make sim-pulicat` runs 1,000 seeds in release and prints the coverage table (about 7 min). It is a separate target from `make sim-pulicat-sm` (about 17 min).

**D84. `Submit` gains an Append op.**
- `Append { key, value, n }` adds `n` (at least 1) to the counter at `key`, where a missing counter counts as 0. It stores `value` at `key` followed by `/` and the new counter as 20 zero-padded digits. The response returns each Append's new counter.
- It is one op of a `Submit`, so it commits atomically with the other ops and their conditions.
- Reason: a sequence and the entries it numbers commit in one transaction, with no read followed by a version-checked put, and no retries when several clients write one sequence.
- To settle at the types checkpoint of its experiment: how the counter is encoded, whether `Put` and `Delete` may touch a counter key, and what happens when a counter would pass `u64`.
- Amended on 2026-12-14 by D91: the op also takes extra counters (`also`) and conditional puts (`put_if`).

**D85. A prefix Scan read.**
- `Scan { prefix, from, limit, consistency }` returns the keys under `prefix`, at or after `from`, in ascending byte order, with their values and versions, all read at one log position, and a cursor for the next page. Page limits are set at the types checkpoint.
- Reason: listing without index keys that clients keep by hand.
- Not added, by decision: expiring keys, range delete and watch. Deadlines stay in values, deletes are paged, and clients poll.

**D86. A counter is a plain value of 20 ASCII digits.**
- The counter at an Append's key is stored as exactly 20 zero-padded decimal digits, the same as the suffix of the keys it numbers.

**D87. Put and Delete may touch a counter key, and Append never overwrites.**
- A counter is plain data: a Put may set it and a Delete resets it to 0.
- An Append on a value that is not 20 digits aborts with `NotACounter`. An Append whose entry key already exists aborts with `KeyExists`, so entries are write-once.
- In one transaction, no other op may use a key that starts with an Append's key followed by `/` (`AppendOverlap`, refused before the log). An Append key is at most 1,003 bytes, so its entry keys fit the 1 KiB key limit.
- Amended on 2026-12-14 by D91: the same rule covers the prefix of every `also` counter and every `put_if` key.

**D88. A counter that would pass `u64` aborts the transaction with `CounterOverflow`.** `n` is at least 1.

**D89. Scan pages.**
- A page holds 1 to 1,000 keys, and stops before its keys plus values pass 1 MiB; it always returns at least one key if any is left.
- The request starts at `From(key)` (inclusive) or `After(key)` (exclusive), or at the prefix; the start must lie under the prefix. The cursor is the last key returned, given only when more keys may follow, and is passed back as `After`.
- Every page is read at one log position `at`. Pages are not one snapshot. `at` is the first position the replica had not applied, so a client whose next page must be no older passes `AtLeast(at - 1)` (when `at > 0`).

**D90. A commit carries its Append counters, in dedup and in snapshots.**
- `Committed { version, counters }`, one counter per Append in op order, so a retried transaction gets the same counters back.
- The snapshot format becomes 2; the reader still loads format 1.
- A binary from before Append cannot decode a log entry that holds one: a cluster finishes its upgrade before the first Append.

**D91. `Append` gains extra counters and conditional puts.**
- Signature: `Append { key, value, n, also: [(counter key, n)], put_if: [(key, condition, value)] }`.
- It adds `n` to the counter at `key` and stores `value` at `key` + `/` + the new counter (as D84), together with the new value of each `also` counter. It adds each `also` amount to its counter (a missing counter counts as 0) and stores no entry for it.
- Each `put_if` key is written only if its condition holds. The condition is the same as a Put's: `Exists`, `NotExists` or `VersionEq`. Any mismatch, `NotACounter` or `CounterOverflow` aborts the whole transaction.
- The response returns the new counter of `key` and of every `also` counter, in order. This extends D90's `Committed.counters`.
- It counts as one op toward D20's 100-op limit. Its size is bounded by the ~350 KB log entry and the 64 KiB value. There is no cap on the number of `also` or `put_if` items.
- D87's `AppendOverlap` extends to both lists: no other op in the transaction may touch a key under an `also` counter's prefix (the counter followed by `/`), and none may touch a `put_if` key.
- A key named twice among the op keys and the `also` counters of a transaction is `DuplicateKey`. A `put_if` key that anything else in the transaction touches (another op, a counter, or a second `put_if` item) is `AppendOverlap`.
- The checks run in this order: the Append's own counter, the `also` counters in order, the `put_if` conditions in order. The first failure is the abort reason, at the Append's op index.
- A plain Append (both lists empty) keeps its bytes in the log. An Append with either list is stored as a new variant, so a binary from before this change cannot decode it: a cluster finishes its upgrade before the first such Append.
- Example: `Append(key="i", n=1, value=<file record>, also=[d/17/0/l +50, d/17/1/l +30, d/17/2/l +20], put_if=[d/17/0/p/48000 @v7 -> state, ...])` returns `[9001, 1250, 830, 470]`. The record lands at `i/9001`, and the three partition counters become 1250, 830 and 470.
- Reason: with any-broker, same-zone routing, every level-0 file holds every partition. Today's commit costs 2 ops per partition (an Append that writes an entry row, and a producer-state Put). At the 1 GB/s benchmark (6 brokers, 288 partitions) a file needs 3 + 288 + 288 = 579 ops, 6 `Submit`s and about 53K pulicat ops a second, and it cannot be one `Submit`, which breaks K4. With this op a file is one `Submit` of about 4 ops plus the Append, with one record row instead of 288 entry rows, and counters and producer states changed in place.
- Considered and kept as the fallback: raise D20's op cap (the real bound is the 350 KB entry) and keep per-partition Puts. Rejected for now because it keeps one entry row per partition per file.
- Amended on 2026-12-14 by D91: D84's signature gains `also` and `put_if`, and D87's overlap rule covers them.

**D92. A replica writes an entry only where the dedup table can still recognise a repeat.**
- When a replica builds an entry, it gives the entry a bound: the replica's applied position plus the dedup window. The writer never stores the entry at or past its bound.
- Reason: an entry had no time limit. A replica that was cut off from the store, or that was still replaying the log, could store its copy of a transaction a window or more after another replica had committed it. The record was gone by then, so every replica applied the transaction again (issue #26).
- Why the bound is enough: a replica puts a transaction into an entry only while it has not applied it. Any other copy is therefore at the applied position or later, and its record is still there at every position below the bound.
- The bound stays the same while the entry is in flight, also when the entry is sent again after `Busy` or moves to a new loglet. The replica may have applied the other copy by then, so a newer bound would be too high.
- When every slot below the bound is taken, the entry is not in the log and can no longer get there. Its transactions go back to the front of the queue, and their callers keep waiting. The next tick or submit puts those not answered yet into a new entry with a new bound.
- The bound exists only in memory. The entry format, the apply rule and the snapshots do not change, so old and new binaries apply every log the same way. A server that runs an older binary has no bound and can still cause the defect until it is upgraded.
- Cost: a replica that is more than a window behind builds and drops one entry per tick or accepted submit until it has caught up. It uses no log slots.
- A loglet whose store assigns the positions must make "below the bound, or not at all" part of its append.
- Not covered: a client's request that the network delivers after its transaction has left the dedup window. The replica cannot tell it from a new one.
- Considered and rejected: store the applied position in the entry, and have every replica skip an entry that lands too late. This needs a new entry version, which an older binary takes for the end of the log.

**D93. A store call that is asked again keeps its id.**
- A listing, a read-back or a chain read with no reply after 20 ticks (1 s by default) is sent again under the same `ReqId`. The first good reply to any copy counts.
- Reason: each copy had a new id, and only the reply to the newest one counted. When every reply took 20 ticks or longer, each came after its call had been replaced. A slow store stopped every commit and every linearizable read (issue #38).
- An error reply repeats the call, on the next tick, only when every copy has failed. If each error caused a repeat, a store that takes 1 s or longer to fail would get two to three times as many calls. A copy whose reply is lost never fails, so after a loss only the 20 ticks repeat the call.
- Why this is safe: a reply to a copy that had been replaced was dropped before, and it is accepted now. It answers the same question as the newest copy, and it was asked after the step began. The protocol already had to allow for a network that duplicates and delays a request (D34, D37).
- How old a reply can be: before, 20 ticks. Now only the store's request timeout limits it (`PULICAT_REQUEST_TIMEOUT_MILLIS`, 5 s by default, no maximum). A log call is sent only while the cached chain is younger than 60 s (D73), so its reply counts up to a chain age of about 65 s, where it was about 61 s. The trim grace is at least 120 s (D82). A timeout above 60 s with that grace would break D82, so `operations.md` tells the operator to stay well below.
- Amended on 2026-12-27 by D94: a reply that the store gave too late does not count, however long it was on its way. The server also refuses to start with a timeout of more than a quarter of what the grace leaves above 60 s.
- A new question gets a new id: the next page, the next slot, the read-back of a write, and the same write sent again after an empty read-back. A late reply to an earlier question is dropped.
- A write is still never sent again while its outcome is unknown (D37). A write with no reply after 20 ticks is read back, so a slow append costs one more read.
- The age of the cached chain counts from the first copy of the read, because the reply may be the one to that copy. When the chain could not be read for more than 60 s, the first reply is therefore too old to use, and the server reads the chain once more.
- Considered and rejected: ask again only after the request timeout. The operator sets that timeout, so the core would have to be told it. One lost answer would stop a server's commits for more than 5 s instead of 1 s, because a server has one append in flight.

**D94. The stores' clocks, and no server's clock, decide when a loglet reply is too old and when garbage may be deleted.**
- Every definite store reply carries the store's time.
- A loglet reply counts only if its time is less than 60 s after the time on the reply that brought the cached chain. This holds for every kind of reply: a write, an entry, an empty page, a seal, and another server's entry in the slot. A later reply, or one with no time, is taken as an error: a write is read back (D37), a read is repeated, and the chain is read again.
- Garbage starts with no time. A later chain replace gives it the meta store's time on a chain read that shows the item, so the wait never starts before the item left the chain. Trim compares that with the time on another chain read.
- Reason: each server measured the age of its chain with its own clock, and Trim measured the grace with the clock of the server it ran on. A paused server, a clock that was ahead, or a reply that took very long could each confirm a commit that is not in the log (issues #29, #30 and #50).
- A server still sends a loglet request only while its chain is younger than 60 s on its own clock (D73). This saves useless requests. The safety does not depend on it.
- It assumes:
  - The clocks of all stores used together agree within (grace − 60 s) / 2, less one request timeout. That is 25 s at the minimum grace of 120 s and the default timeout of 5 s. The timeout counts because the time on a reply can differ by that much from when the store did the work, once for the chain read and once for the loglet request. This is why the timeout has a limit (D93). The clock of one store must not step back by more than that either, for example in a database failover.
  - Put-if-absent is atomic, and a chain read is current.
  - Loglet ids are never reused.
- A proof in Lean of a model of this rule shows that, under these assumptions, every confirmed commit is in the log at the position the client was told. The model is not the code. The simulation tests the code with stopped and slow server clocks, and with stores whose clocks differ.
- Garbage that a server from before this change recorded keeps the time that server wrote.
- Not covered: a write can still land in a deleted loglet. It is never confirmed or read as part of the log, and it stays in the store.
- Considered and rejected: read the chain again after every loglet reply. It needs no clock, but it adds a read of the meta store to every commit, and an outage of that store would stop commits at once instead of after 60 s.

**D21. Security: no auth code in v1.**
- The system runs inside a private network or service mesh, and mTLS is terminated by infrastructure.

---

## 10. Operating snapshots and trim

- **When to snapshot:** when the bytes appended since the last snapshot reach the size of the last snapshot. Or when (entries since the snapshot × measured apply time per entry) exceeds the restart budget (e.g. 30 s).
- **When to trim:** after G = 2 × the longest observed replica lag or downtime. G must be at least the time to write one snapshot, and at least 120 s (the enforced floor).
- **Permissions:**
  - Trim on DynamoDB needs `dynamodb:BatchWriteItem` (delete). On Postgres it needs DELETE on `<name>_log`. On S3 it needs `s3:DeleteObject`.
  - Snapshots need `s3:PutObject` (multipart), `s3:GetObject`, `s3:DeleteObject` and `s3:AbortMultipartUpload` on the snapshot prefix.
- **Lifecycle:** set an `AbortIncompleteMultipartUpload` rule on the snapshot bucket.
