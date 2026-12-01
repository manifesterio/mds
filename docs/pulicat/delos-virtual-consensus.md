# Delos & Virtual Consensus: Core Concepts

> **Primary paper:** *Virtual Consensus in Delos*, Balakrishnan et al. (Facebook), OSDI 2020.
> **Follow-up paper:** *Log-structured Protocols in Delos*, Balakrishnan et al., SOSP 2021.
> These are summary notes in my own words, written as groundwork for designing our system. Check exact API signatures and protocol details against the papers before relying on them.

---

## 1. What Delos is

- Delos is a strongly consistent control-plane storage system that Facebook built to replace a mix of ZooKeeper, MySQL and other metadata stores.
- It is built on the **shared log** pattern. Every replica keeps a local copy of the database (a local store such as RocksDB). Writes are appended to a totally ordered log, and every replica applies the log in order to its local state.
- The same core supports more than one API ("personalities"). Two examples are a table store (**DelosTable**) and a ZooKeeper-compatible API (**Zelos**).
- **Main goal:** change the consensus protocol, its implementation, and where it is deployed **without downtime and without rewriting the database**.

### Replica request flow

1. **Write:** the API layer turns the request into a log entry and appends it to the shared log. An *apply* thread reads entries in order and applies them to the local store. The write returns once the entry has been applied locally.
2. **Strongly consistent read:** call **sync**. This means `checkTail` on the log, then play the log forward up to that tail, then read from the local store. The result is linearizable.
3. **Stale or local read:** read the local store directly.

---

## 2. Virtual consensus: the core idea

> Hide the consensus protocol behind a **shared-log API**. Then build that log as a **chain of simpler, replaceable log segments** that can be swapped in production.

There are two layers of abstraction:

| Layer | What it is | What it has to provide |
|---|---|---|
| **VirtualLog** | The single, logical, never-ending log the database sees | Consensus semantics *and* reconfiguration |
| **Loglet** | One segment of the log, backed by a specific protocol or implementation | Ordered, durable appends plus a **fault-tolerant seal**, and *no* reconfiguration or leader election |

The VirtualLog maps ranges of log positions to loglets. Only the **tail loglet** accepts appends. Earlier loglets are **sealed** and serve reads only.

```
Log positions:   [0 ......... 999] [1000 ........ 5499] [5500 ........ ∞)
Loglet:              ZKLoglet          NativeLoglet#1      NativeLoglet#2  ← active
State:               sealed            sealed              accepting appends
```

---

## 3. The Loglet abstraction

A loglet is a *minimal* log. Its API (in essence):

| Operation | Semantics |
|---|---|
| `append(entry) → pos` | Adds the entry at the next position. Durable and totally ordered. |
| `checkTail() → (tailPos, isSealed)` | Returns the first unwritten position and whether the loglet is sealed |
| `readNext(minPos, maxPos)` | Reads committed entries in a range |
| `prefixTrim(pos)` | Garbage-collects entries before `pos` (a hint) |
| `seal()` | Stops all future appends. After it returns, the tail is fixed. |

### What a loglet does *not* need to do

- **Reconfiguration.** It never changes its own membership or recovers from losing its sequencer or leader. The VirtualLog handles that by sealing the loglet and moving on to a new one.
- **Highly available appends.** Appends can stop working when a component fails, for example a non-replicated sequencer. That is acceptable because the system recovers by switching to a new loglet.

### What a loglet *must* do

- **Safety:** acknowledged appends are durable and appear in one total order.
- **Fault-tolerant seal and checkTail.** These must succeed even when some nodes have failed, because sealing is how the VirtualLog gets around a stuck loglet.

> Key insight: separating **ordering and data** (the loglet) from **reconfiguration** (the VirtualLog) means each loglet can be a simple, fast protocol that is not fault-tolerant on its own. Fault tolerance of *liveness* comes from the layer above.

---

## 4. The VirtualLog

### API

- The data-plane API matches the loglet API: `append`, `checkTail`, `readNext`, `prefixTrim`.
- It adds a reconfiguration API:
  - **`reconfigExtend`**: seals the current tail loglet and adds a new loglet to the chain, so new appends go to the new loglet. This is how you switch protocols or replace failed machines.
  - **`reconfigTruncate`**: removes the oldest loglet(s) from the chain after a prefix trim, for garbage collection and tiering.
  - **`reconfigModify`**: changes the configuration of an existing sealed loglet, for example replacing a failed replica that serves reads.

### MetaStore

- The **MetaStore** holds the chain: the mapping from log ranges to loglet configurations.
- It is a **versioned register with conditional writes**: write version *v+1* only if the current version is *v*.
- It needs its own consensus, but it is touched **only during reconfiguration**. That makes it low-throughput and off the critical path.

### Reconfiguration protocol (extend)

1. **Seal** the current tail loglet. The seal is fault-tolerant, so it works even when the loglet's sequencer is dead.
2. Call **`checkTail`** on the sealed loglet to learn its final tail position `T`.
3. **Write a new chain to the MetaStore with a conditional write** on the current version: `[..., old loglet up to T), new loglet from T onward`.
4. Clients whose appends fail because the loglet is sealed **re-read the chain from the MetaStore** and retry on the new tail loglet.

If two reconfigurations race, the conditional write in the MetaStore ensures only one of them wins.

### Client-side behavior

- Clients cache the chain. A `sealed` error, or a version mismatch, makes them refresh it.
- Reads are routed by position to whichever loglet owns that range.
- `checkTail` on the VirtualLog checks the tail loglet. If that loglet is sealed, the client refreshes the chain and tries again.

---

## 5. Loglet implementations in Delos

### ZKLoglet (initial)

- A loglet built on ZooKeeper. Delos launched with it so it could reach production quickly.

### NativeLoglet (the production workhorse)

- **Components:**
  - a **sequencer**, a single node that assigns positions
  - a set of **LogServers** that store entries
- **Append path:**
  1. The client sends the entry to the sequencer.
  2. The sequencer assigns a position and forwards the entry to all LogServers.
  3. The entry is committed once a **majority** of LogServers acknowledge it.
- **Seal:**
  1. Set a seal bit on a **majority** of LogServers.
  2. Sealed LogServers reject new writes.
  3. Because no sequencer is involved, this works even if the sequencer is dead.
- **checkTail:** query a majority of LogServers and compute the tail from their responses.
- **Reads:** usually served from the LogServer on the same machine as the replica.
- **The sequencer is not fault-tolerant on purpose.** If it fails, the VirtualLog seals this loglet and extends the chain with a new NativeLoglet that has a new sequencer. Leader election has effectively been replaced by reconfiguration.

### Composite loglets

- Loglets can be **composed**. For example, a **striped loglet** spreads appends across several underlying loglets to increase throughput.
- The VirtualLog has the same API as a loglet, so it can in principle serve as a loglet itself.
- **Cold or backup loglets** can hold older, sealed sections of the log in cheaper storage, using `reconfigModify` and `reconfigTruncate`.

### Deployment modes

| Mode | Layout | Trade-off |
|---|---|---|
| **Converged** | Database replica, LogServer and sequencer share the same machines | Fewer machines, local reads, simple to run |
| **Disaggregated** | The log tier (LogServers) runs on separate machines from the database replicas | Scale each tier separately, isolate failures, share the log tier |

Because of virtual consensus, a running system can **move between modes, or between loglet types, through `reconfigExtend`**, with no downtime.

---

## 6. Why it matters (claims from the paper)

- **Protocol migration in production with no downtime.** Delos switched from ZKLoglet to NativeLoglet live.
- **Faster development.** Teams can build and roll out a new loglet without touching the database or the reconfiguration logic.
- **Simpler protocols.** Loglets skip leader election and membership changes, which are the hardest parts of consensus to get right.
- **Flexibility.** Different parts of the log can use different storage and protocols, and the system can change its deployment topology over time.

---

## 7. Follow-up: log-structured protocols (SOSP 2021)

This paper builds on virtual consensus. It splits the replicated state machine *above* the log into a **stack of engines**. Each engine implements one protocol feature as a layer.

- **Engine interface (in essence):**
  - **propose:** moving down the stack. An engine can add headers and send the entry on toward the log.
  - **apply:** moving up the stack. When an entry comes back from the log in order, each engine strips its header, updates its own state, and passes the entry up.
  - **postApply:** a callback that runs after the transaction is applied.
- **Engines share a local store.** State changes within a single apply are atomic across all layers.
- **Example engines:**
  - **BaseEngine:** the bottom layer, which talks to the VirtualLog
  - **ObserverEngine:** metrics and tracing
  - **BatchingEngine:** groups proposals into one log entry
  - **SessionOrderEngine:** ordering per client session
  - **TimeEngine:** a shared notion of time recorded in the log
  - **LeaseEngine:** leases for fast local reads
  - **ViewTrackingEngine:** tracks views and configuration
  - **Snapshot/Checkpoint engines:** log trimming and catch-up
  - **BrainDoctorEngine:** administrative and repair operations
- **Benefit:** features can be reused across different database APIs, and a protocol can be upgraded with a log entry that switches behavior at a fixed position in the log.

---

## 8. Design takeaways for our system

1. **Expose a shared-log API** (`append / checkTail / readNext / prefixTrim`) as the *only* boundary between the database or state machine and consensus.
2. **Keep loglets simple.** Each loglet only needs safe ordered appends and a fault-tolerant `seal` plus `checkTail`. Recover liveness by reconfiguring, not with leader election inside the loglet.
3. **The MetaStore is the only component that must run full consensus.** It changes rarely, so pick something boring and proven, such as a small Raft group, etcd, ZooKeeper, or a conditional write in object storage.
4. **Fit the chain to the write protocol.** Seal, then `checkTail`, then a conditional write of the new chain. Clients refresh the chain whenever they see `sealed` or a version mismatch.
5. **Start with a cheap loglet.** Begin with a trivial or external-service loglet, then migrate live to a native sequencer-plus-LogServers loglet. This is the path Delos took.
6. **Plan tiering from day one.** Sealed loglets are immutable, so they can be offloaded to cold storage and dropped with `reconfigTruncate`.
7. **Make the state machine above the log a stack of engines** if we expect protocol features such as batching, leases and sessions to keep growing.
8. **Testing (ties into the DST notes in `dst-rust-polarsignals.md`).** Loglets, the sequencer, LogServers and the MetaStore all map naturally onto message-driven state machines. That makes seal and reconfiguration races, sequencer crashes and partial-majority failures easy to cover with deterministic simulation.

---

## Open questions to settle in our design

- Where does the MetaStore live, and what consistency or conditional-write primitive does it use?
- Who triggers reconfiguration: failure detection on clients, a separate controller, or an operator?
- What is the loglet's durability target (memory, local disk, or object storage), and how big is its quorum?
- Do we run converged or disaggregated to begin with?
- How do we checkpoint and trim, and how does a new replica catch up (snapshot plus log suffix)?
