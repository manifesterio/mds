# Implementation as Experiments

> Each step is an experiment with a hypothesis, measurable success criteria, and checkpoints.
> At every checkpoint, work **stops**, I report the evidence, and you choose **Approve / Adjust / Pivot / Stop**.
> Design reference: [`design-principles.md`](design-principles.md). Decision IDs (D1–D28) refer to it.

---

## How we work

**Roles**
- **Opus (main session)**: plans, writes task briefs, reviews diffs, runs the tests itself to check every claim, and reports to you. It does not write implementation code.
- **Sonnet subagents**: implementation work.
- **Haiku subagents**: mechanical work, such as scaffolding, CI scripts, renames and LOC reports.

**Rules for a delegated task**
1. A task's scope **ends at a checkpoint**. The agent stops there, even if the next step is obvious.
2. **Never decide alone when there's a deviation.** If the design is ambiguous, wrong, or more expensive than expected, the agent stops and reports options. It never picks one quietly.
3. **Everything must have evidence.** Every success criterion is shown as a command and its output, not a description.
4. **Types before logic.** Types and signatures are reviewed by you before any logic is built on them.

**Global kill and pivot signals.** These stop the current experiment immediately:
- LOC heading past 130% of its budget
- an invariant we can't state or check
- 1k DST seeds taking more than 30 s
- the need to change any D-decision

**Checkpoint report format**
```
Experiment / checkpoint: E3 / C3a
Status: PASS | PARTIAL | FAIL
Criteria:        [x] I1–I4 hold over 10k seeds   (cmd + output)
                 [ ] planted bug (b) caught       (not caught after 2k seeds)
LOC delta:       core +310 (total core 720 / 3000)
Deviations:      what differs from the design and why
Surprises:       what we learned
Decision needed: question + options + my recommendation
Next:            what the next checkpoint would do
```

**Version control.** Proposed: `git init`, one branch per experiment (`exp/E3-casloglet`), and one commit per checkpoint, made only after you approve.

---

## Status

| Exp | Title | Model | Checkpoints | Status |
|---|---|---|---|---|
| E0 | Workspace skeleton and guardrails | Haiku | C0 | **done**: C0 approved |
| E1 | Core types (the design in code) | Sonnet | C1 | **done**: C1 approved, 641 LOC |
| E2 | DST harness | Sonnet | C2a, C2b | **done**: C2a and C2b approved |
| E3 | CasLoglet (leaderless append + seal) | Sonnet | C3-0, C3a, C3b, C3c | **done**: all checkpoints approved; loglet.rs 545 lines |
| E4 | VirtualLog, MetaStore, manual reconfig | Sonnet | C4-0, C4a, C4b | **done**: all approved; core 2,042 |
| E5 | Replica: transactions, batching, dedup, reads | Sonnet | C5-0, C5a, C5b, C5c | **done**: all approved; core 2,797 |
| E5r | Core refactor: break the codec, entry and store module cycle | Sonnet | C5r | **done**: cycle check in make check |
| E6 | DynamoDB adapter, thin gRPC server, e2e smoke | Sonnet | C6-0, C6p, C6a, C6b | **done**: all approved; total 4,095 LOC |
| E10 | Store-contract suite | Sonnet | C10-0, C10a, C10b | **done**: all approved; MemStore and DynamoDB pass all 14 checks |
| E7b | Postgres store (`tokio-postgres`, `deadpool-postgres`) | Sonnet | C7b-0, C7b-c, C7b-1/2 | **done**: one store over two tables (`<name>_log` with no version column, `<name>_meta` with `ver`); the contract now promises replaces only on `chain`; MemStore, DynamoDB and Postgres pass all 15 checks; total 4,681 LOC |
| E11 | Monorepo layout and an extraction-ready pulicat | Haiku, Sonnet | C11-0, C11a, C11b, C11c, C11d | **done**: pulicat under `pulicat/`, server as a library on injected connections, in-process gRPC, `pulicat` CLI, `tracing`, Kafka skeleton and `manifester` binary, monorepo dependency rules (D60); pulicat 5,208 LOC, kafka 176, manifester 303 |
| E7a | S3 store (`object_store`, SeaweedFS) | Sonnet | C7a-0, C7a-1a, C7a-1b, C7a-2, C7a-3 | **done**: S3 used as a write-ahead log (conditional PUT and GET of exact keys, no listing; D61); `list_from` reads the run on every store (D62); MemStore, DynamoDB, Postgres and S3 pass all 17 checks; the server serves `PULICAT_BACKEND=s3` (D65); `Extend` refuses a loglet the process cannot serve or read (D66); built red-green; pulicat 5,702 LOC |
| E8 | Snapshots and trim | Sonnet | C8-0, C8a-1, C8a-2, C8a-3, C8b, C8c | **done**, on main at 4cb8c5b: snapshots and trim on every backend, with contract checks (D67–D75); 4 planted bugs caught in simulation |
| E9 | Whole-server simulation (turmoil) | Sonnet | C9-0, C9a, C9b, C9c | **done** on branch `exp/E9-turmoil`: server seams, three servers under network, process, store and clock faults, linearizability and reference checkers, snapshot/trim/crash/reload scenarios, `make sim-server`; no server bug found; decisions D76–D83 |

Later, not planned in detail yet:
- At the end: sim cleanups. `Contents` should answer questions itself instead of exposing `entries` and `layout`. Look at the width of the core directory.

---

## E0. Workspace skeleton and guardrails (Haiku)

**Hypothesis:** the compiler and lints can enforce DST discipline from day one, at almost no LOC cost.

**Deliverable:**
- A Cargo workspace with four crates: `core`, `sim`, `adapters`, `server` (D25).
- Workspace lints.
- A `clippy.toml` that bans these in `core`:
  - `Instant::now`, `SystemTime::now`
  - `HashMap`/`HashSet`
  - `thread::spawn`
  - `unwrap`/`expect`
- `#![forbid(unsafe_code)]` in `core`.
- A check that dependencies point only inward. `core` must not depend on tokio, rand or the time crates.
- A LOC budget script (D26).
- One `make check` that runs all of the above.

**Success criteria:**
- [ ] `make check` passes on the empty workspace.
- [ ] Each guardrail is shown to fire:
  - adding `Instant::now()` to `core` fails clippy
  - adding `tokio` to `core` fails the dependency check
  - lowering the LOC budget below the actual count fails the budget check

**C0:** report, and show the lint and budget configuration.

## E1. Core types: the design in code (Sonnet)

**Hypothesis:** the decisions so far can be written as types, so that most misuse fails to compile.

**Deliverable:** **types and trait signatures only, no logic**:
- **IDs and positions:** `LogPos`, `Version{pos,idx}`, `VirtualTableId`, `LogletId`, `ChainVersion`, `ReplicaId`, `BatchId`, `TxnId`
- **Bounded data:** `Key`, `Value`
- **Transactions:** `Op`, `Condition`, `Txn`, `TxnOutcome`
- **Log contents:** `Entry` (`Data` / `Seal`), the `EntryV1` envelope
- **Configuration:** `LogletConfig` enum, `Chain`
- **Traits and the rest:** the `CasStore` trait, error enums, the `StateMachine` trait (`receive`/`tick`), `ReadConsistency`

**Success criteria:**
- [ ] It compiles, and no bare `u64`/`String` appears in a public signature.
- [ ] At least 5 `compile_fail` tests show that misuse is rejected, for example:
  - a `LogPos` passed where a `Version` is expected
  - a `Value` used as a `Key`
  - a non-exhaustive match on `Entry`
  - a mutable state machine reached without going through `receive`/`tick`
- [ ] Bounds are checked at runtime: `Key` over 1 KiB, `Value` over 64 KiB and `Txn` over 100 ops are rejected by `TryFrom`.
- [ ] `core` is at most 400 LOC.

**C1 (the most important checkpoint): you read the types file before any logic is written.**

## E2. DST harness (Sonnet)

**Hypothesis:** a custom bus of about 600 LOC gives fast, fully deterministic, fault-injecting simulation (P11, P12, D14).

**Deliverable (in `sim`):**
- A priority queue ordered by delivery time.
- One seeded RNG, with the seed printed at startup.
- An event log and its hash.
- Invariant hooks.
- Faults:
  - drop, delay, duplicate or reorder a message
  - IO error before or after the effect
  - crash and restart, losing unsynced state
- An in-memory `CasStore` fake, written as a state machine.

**Success criteria:**
- [ ] **Determinism:** 1,000 seeds each run twice give identical event-log hashes.
- [ ] **Diversity:** at least 95% of 1,000 seeds give distinct schedules.
- [ ] **A planted bug is caught:** a toy CAS counter with a deliberate bug fails an invariant within 1,000 seeds, and the failing seed reproduces it.
- [ ] 1,000 toy seeds run in under 10 s.

**C2a:** bus, RNG and event log (no faults yet), so you can review the bus API.
**C2b:** faults, the fake, and the planted-bug demonstration.

## E3. CasLoglet: leaderless append and seal (Sonnet)

**Hypothesis:** the leaderless conditional-append loglet (D3, D4, rules W1–W4) is correct under faults in at most about 500 LOC.

**Success criteria:**
- [ ] **No violations:** 10k seeds with all faults, 3–5 writers racing and 1 sealer, produce no violations of I1–I6.
- [ ] **Planted bugs are each caught within 2k seeds:**
  - (a) skipping W1's read of `p` before writing `p+1`
  - (b) seal written at `tail+1`
  - (c) a MaybeApplied outcome treated as a failure, so the writer moves to the next slot
- [ ] **Every append outcome is exercised.** The coverage counter is above 0 for each of: won, lost the race, maybe-applied and it was ours, maybe-applied and the slot was empty, sealed.
- [ ] The loglet is at most 500 LOC.

**Pivot signal:** with 5 writers under contention, liveness (L1) stalls, or most appends retry more than 3 times. Either one means revisiting D4.

**C3a:** append, checkTail and readNext, with I1–I4 holding.
**C3b:** seal, with I5–I6 holding.
**C3c (added after C3b):**
- One shared claim-a-slot routine for the writer and the sealer.
- Constant seal bytes, which removes the last call that could go unanswered.
- A seal-completion criterion, with latency numbers.
- `loglet.rs` ≤ 520 lines, with no golfing.

## E4. VirtualLog, MetaStore and manual reconfig (Sonnet)

**Success criteria:**
- [ ] **No violations:** I7–I9 hold, plus I1–I6 across loglet boundaries, over 10k seeds.
- [ ] **Each scenario passes:**
  - `reconfigExtend` to a loglet with a *different backend configuration*, in the middle of a workload
  - two admins racing each other
  - an admin that crashes in the middle of reconfiguration, followed by a rerun
- [ ] **Planted bugs are caught:**
  - extend without sealing first
  - extend with the wrong end
  - a chain write that skips the version check (lost update)
- [ ] **Quiet-phase completion:** every call answered, and every reconfiguration finished.

**C4-0:** types only, covering the chain messages, VirtualLog routing, the reconfiguration steps and the invariant signatures.
**C4a:** VirtualLog append and read across loglets, refreshing the chain on `Sealed`, and reconfiguration by a single admin.
**C4b:** racing admins, a crash in the middle of reconfiguration, extending to a different backend, and the planted bugs.

## E5. Replica: transactions, batching, dedup and reads (Sonnet)

**Success criteria:**
- [ ] **Model check:** replaying the committed transactions in log order against a simple reference model gives the same state and the same commit/abort outcome for every transaction (I10, I12).
- [ ] **At-most-once:** clients retry with the same `txn_id` through different replicas, and no transaction is applied twice (D13).
- [ ] **Reads:** `Linearizable` and `AtLeast(pos)` behave as defined in I11 and D12.
- [ ] **Batching works (D28):**
  - under load, the average number of transactions per entry is above 1
  - no entry exceeds 350 KiB
  - a full queue answers `UNAVAILABLE`
  - a retry while the transaction is pending takes over the waiting reply
- [ ] `core` is at most 2,900 LOC after E5.

**C5-0:** types only, covering the replica state machine, client messages, the batcher, the dedup window, the read modes and the invariant signatures.
**C5a:** transaction apply and the model check, with one replica and no batching.
**C5b:** batching, several replicas, dedup and reads.
**C5c (added after C5b):**
- Fix the `RefModel::state()` leak.
- Bring the 10k-seed replica sweep down to 5 minutes or less without weakening the checks.
- Recover from `Busy` instead of stalling.
- Answer each call exactly once, ignoring duplicate call ids.

## E6. DynamoDB adapter, thin gRPC server and e2e smoke (Sonnet)

**Success criteria:**
- [ ] **The adapter works against DynamoDB Local:**
  - when several replicas race `put_if_absent`, exactly one wins
  - `list_from` returns entries in order and is consistent right after a write
  - `put_if_version` conflicts behave correctly
- [ ] **End-to-end smoke test** through the `.proto`: put, get, a conditional transaction, and a retry with the same `txn_id`.
- [ ] **The server is a pure adapter (D23):** it only decodes, feeds and encodes, with no protocol branching. This is checked in review.
- [ ] Total LOC is at most 6k (D26).

**C6-0:** types only, covering the `.proto`, the DynamoDB `CasStore` adapter signatures, the server driver design, and the dependency and make-target choices.
**C6p (added):**
- `ListFrom` returns `Page { items, exhausted }`, and core pages on that flag.
- The sim fake returns random short pages.
- A planted bug that ignores the flag must be caught.
- Full `make sim`, with all previous results unchanged.
**C6a:** the DynamoDB adapter, tested against DynamoDB Local.
**C6b:** the server driver and gRPC, with an end-to-end smoke test.

## E8. Snapshots and trim (Sonnet)

**Status:** done, on main at 4cb8c5b.

**Hypothesis:** a replica can snapshot its state to S3, and the log can be trimmed behind the snapshot, without losing data or breaking stale caches (D67–D75).

**Success criteria:**
- [x] The chain rules and the snapshot format hold.
- [x] A stale chain is refused, and capture and reload work.
- [x] Simulation of snapshots and trim under faults passes. It catches the 4 planted bugs.
- [x] Trim and S3 snapshot storage pass the contract checks on DynamoDB, Postgres and S3.
- [x] Admin `Snapshot` and `Trim`, startup load and replica reload work end to end on all three backends.

**Checkpoints:**
- **C8-0:** types, and the state on persistent maps.
- **C8a-1:** chain rules and the snapshot format.
- **C8a-2:** stale-chain guard, capture and reload.
- **C8a-3:** simulation of snapshots and trim under faults, with 4 planted bugs caught.
- **C8b:** trim and S3 snapshot storage on DynamoDB, Postgres and S3, with contract checks.
- **C8c:** Admin `Snapshot` and `Trim`, startup load, replica reload, and e2e on all three backends.

**Next:** E9 (turmoil layer).

## E9. Whole-server simulation (turmoil) (Sonnet)

**Status:** done on branch `exp/E9-turmoil`, not yet merged.

**Goal:** run the real server (tokio driver, gRPC, timeouts, snapshot encoder, startup load and reload, Admin RPCs) inside a deterministic turmoil simulation with several servers, injected in-memory stores and simulated gRPC clients, under network, process, store and clock faults (D76–D83).

**Checkpoints:**
- **C9-0:** design: turmoil, the `Env` seams, the encoder task, and the `server-sim` layout. Approved.
- **C9a:** the seams, and a one-server simulation of the happy path.
- **C9b:** several servers, faults, the linearizability checker, planted bugs, and coverage.
- **C9c:** snapshot, trim, crash and reload scenarios, and seed sweeps in `make`.

**C9a result:**
- The server takes an `Env` (`serve_with`); the placeholder for injected stores is gone (not-built list 5 → 4).
- `pulicat/server-sim` runs one server and a client as turmoil hosts over in-memory stores: puts, conditionals, linearizable and at_least reads, Admin Snapshot, and a restart that loads the snapshot.
- A seed replays to the same trace (full history with timings, plus a store digest), checked for 300 seeds.
- Finding: on a restart, turmoil drops the old host's tasks in an order set by process-wide task ids, so connections closed in a different order between two runs of one seed and drew different latencies. The harness now closes a restarted host's connections in accept order.
- pulicat 7,833 of 7,850 lines.

**C9b result:**
- Three servers, a client per server, and fault links between each server and the stores: delay, error, indeterminate answers, lost answers, stalls and cut-offs, plus network partitions, clock skew and restarts.
- Checkers: a Wing–Gong–Lowe linearizability search over Submit and Get (linearizable and at_least reads), and a replay of the durable log against the reference model, which every acknowledged write must match.
- Planted bugs (dropped acknowledged write, overwrite, retry under a new transaction id, hidden newest slot) are each caught. The simulation found no server bug.
- Finding: a server that hits a store error during its startup bootstrap exits, and the simulation restarts it.

**C9c result:**
- Admin Extend, Snapshot and Trim run from an operator host, which repeats a call that got no answer. The snapshot store has its own fault link.
- Crash points: after a snapshot part, after complete, during a trim's deletes, and during a snapshot load. Servers restart 100 to 1,600 ms later.
- New invariants: snapshot contents equal the reference state at `covers`; trim never deletes anything the chain references, and only after the grace on the true clock; one snapshot at a time per process; one `put_part` in flight per upload; every call after the faults heal is answered, and every server serves at the end. A static check forbids unbounded channels in the server.
- Planted bugs (a dropped snapshot part, a flipped snapshot byte, a `delete_run` past its end, deleting the published snapshot, one server's clock an hour ahead) are each caught. The simulation found no server bug.
- Coverage over 200 seeds: 1,143 startup loads, 406 reloads, 63 crashes mid-snapshot, 107 mid-trim, 69 mid-reload, 594 loglets and 330 snapshot objects deleted.
- Findings:
  - A trim inside the chain cache age lets a cut-off server write into a deleted loglet (D82). The minimum grace, lowered from 1 h to 120 s, prevents it.
  - While an Extend is half done (tail sealed, chain not yet written), a server rereads the chain and the loglet in a loop with no pause. Against a real store this is a burst of requests for the length of that window.
  - A crash during Extend or Snapshot can leave the tail sealed with the chain unchanged. Writes wait until an operator repeats the call, which matches having no automatic triggers.
- Runtimes: `make check` runs 64 seeds; 200 seeds in release take under 2 min; `make sim-server` (1,000 seeds) takes about 7 min (D83).

## E10. Store-contract suite (Sonnet)

**Hypothesis:** one set of contract checks, written once, holds the sim `MemStore` and every real backend to the same definition of `CasStore`. That is what makes simulation results apply to the real backends.

**Success criteria:**
- [x] `check_store_contract` runs 14 checks (D54) and reports every violation.
- [x] The sim `MemStore` passes it in `make check`, and `DynamoStore` passes it on DynamoDB Local in `make check-all`.
- [x] `dynamo_local.rs` is gone. Each of its tests is covered by a contract check, except the test of `execute`, which stays on its own.
- [x] `MemStore` stops listings at the end of the group (D52), and a full `make sim` passes, with every invariant held and every planted bug caught.
- [x] `StoreValue` is capped at 399 KiB (D53).
- [x] `check-deps` allows `pulicat-contract` only as a dev-dependency of sim and adapters (D51).

**C10-0:** types only: the contract's types, the list of checks, and how each backend plugs in. Approved with D51–D54.
**C10a:** the contract crate; the `MemStore` run in `make check`; the core changes (key groups, the `list_from` doc, the value cap); `MemStore` listings stop at the group's end; a full `make sim`.
**C10b:** the DynamoDB run, `dynamo_local.rs` removed, and `make check-all` against DynamoDB Local.
- Check 10 pages with a limit of 4, not 3. DynamoDB keeps the item that crosses its 1 MB page cap, so three 350 KiB items fill a limit-3 page exactly and no page is short. With limit 4 it returns 3 of 4.
- Listings are strict: a listing never returns an item outside its start key's group. The approved examples are pinned as exact tests on `MemStore`.

## E11. Monorepo layout and an extraction-ready pulicat (Haiku, Sonnet)

**Hypothesis:** pulicat can move under `pulicat/` and become a library that serves injected connections without any behaviour change, and a Kafka skeleton can embed it over in-process gRPC while `check-deps` keeps pulicat free of Kafka.

**Success criteria:**
- [x] The move changes no behaviour: every test passes and per-seed trace hashes for seeds 0..200 are byte-identical before and after (`core`, `sim` and `contract` trees are identical to `main`).
- [x] `serve(Connections, Config)` serves TCP or in-process connections; a `KvClient` talks to an in-process server on DynamoDB and PostgreSQL.
- [x] `pulicat` CLI: `serve` and `decode chain|entry`.
- [x] No `eprintln!` logging in adapters or server; a host subscriber receives pulicat's events, which carry `virtual_table` while serving.
- [x] `manifester serve --roles=...` wires controller (embedding pulicat) and broker (reaching the controller over gRPC), tested in one process and in two.
- [x] `check-deps` enforces the monorepo rules, each shown to fire; line budgets per system.

**C11-0:** plan and open questions; settled as D60.
**C11a:** the pure move (`crates/` to `pulicat/`, docs to `docs/pulicat/`).
**C11b:** `pulicat-proto` with the in-process transport, the server as a library, `Config::new` and `Listen`, the `pulicat` CLI. Conversions became plain functions, because the protobuf types now live in another crate.
**C11c:** `tracing`. Then `ops/` became `tools/`.
**C11d:** the Kafka skeleton, `bin/manifester`, `tests/e2e`, `deploy/Containerfile` (not built yet), the dependency rules and per-system budgets.
- Parallel e2e tests once drew table names from a microsecond clock and silently shared tables. Names are now unique per test, and test setup fails when a table already exists.
