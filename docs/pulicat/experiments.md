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
| E9 | Whole-server simulation (turmoil) | Sonnet | C9-0, C9a, C9b, C9c | **done** on branch `exp/E9-turmoil`: server seams, three servers under network, process, store and clock faults, linearizability and reference checkers, snapshot/trim/crash/reload scenarios, `make sim-pulicat`; no server bug found; decisions D76–D83 |
| E13 | Append and prefix Scan (D84, D85) | Sonnet, Opus | C13-0, C13a, C13b, C13c, C13d | **done**: C13-0 to C13d (decisions D86–D90) |
| E13b | Append with extra counters and conditional puts (D91) | Sonnet, Opus | C13b-0, C13b-a, C13b-b | **done**: C13b-0 to C13b-b (decision D91); runs before Kafka's E15 |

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
- Full `make sim-pulicat-sm`, with all previous results unchanged.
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
- Runtimes: `make check` runs 64 seeds; 200 seeds in release take under 2 min; `make sim-pulicat` (1,000 seeds) takes about 7 min (D83).

## E10. Store-contract suite (Sonnet)

**Hypothesis:** one set of contract checks, written once, holds the sim `MemStore` and every real backend to the same definition of `CasStore`. That is what makes simulation results apply to the real backends.

**Success criteria:**
- [x] `check_store_contract` runs 14 checks (D54) and reports every violation.
- [x] The sim `MemStore` passes it in `make check`, and `DynamoStore` passes it on DynamoDB Local in `make check-all`.
- [x] `dynamo_local.rs` is gone. Each of its tests is covered by a contract check, except the test of `execute`, which stays on its own.
- [x] `MemStore` stops listings at the end of the group (D52), and a full `make sim-pulicat-sm` passes, with every invariant held and every planted bug caught.
- [x] `StoreValue` is capped at 399 KiB (D53).
- [x] `check-deps` allows `pulicat-contract` only as a dev-dependency of sim and adapters (D51).

**C10-0:** types only: the contract's types, the list of checks, and how each backend plugs in. Approved with D51–D54.
**C10a:** the contract crate; the `MemStore` run in `make check`; the core changes (key groups, the `list_from` doc, the value cap); `MemStore` listings stop at the group's end; a full `make sim-pulicat-sm`.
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

## E13. Append and prefix Scan (Sonnet, Opus for refactors)

**Status:** all checkpoints C13-0 to C13d are approved and done (decisions D86–D90). The gRPC API moved ahead of the backend tests (the user's call), so C13c is the gRPC API plus the backend tests and C13d, the simulation, came last. Branch `exp/E13-append-scan` from main e9f47b3.

**Hypothesis:** pulicat can number entries with an `Append` op inside `Submit` (D84) and list keys with a prefix `Scan` read at one log position (D85). Both run in the replica's in-memory state, so no store changes, and S3 still sees no LIST. The existing harnesses (KV sweep, replica world, server simulation, backend runs) can prove them without new machinery.

**Scope:** pulicat only. No Kafka code and no Kafka names in pulicat. The backends hold only the log and snapshots, so the adapters and the store contract (`check_store_contract`) do not change.

### What the survey found (facts the plan rests on)

- The replica state is `KvState` (`core/kv.rs`): a persistent map `Key -> (Version, Value)` plus a dedup table of `TxnId -> TxnOutcome`. Apply checks every condition against the state as it stood before the transaction, then writes.
- On a retry, dedup returns the stored outcome. Today that outcome is `Committed(Version)`. So an Append's counters must be stored in the outcome, which changes the dedup encoding and the snapshot format (format byte `1`).
- Reads (`Get`, `TransactGet`) are answered from one `KvState` at one applied position, behind the consistency gate. The ordered range `entries_after` (used by the snapshot writer) already exists. Scan reuses both.
- Keys are 1..=1,024 arbitrary bytes with no reserved space. An Append writes `key/` plus 20 digits, so an Append key can be at most 1,003 bytes. `decimal20` already exists.
- `Txn::new` refuses two ops on the same key. It cannot see the derived `key/…` keys, which depend on state.
- Adding `Op::Append` as the last variant keeps old log entries decodable (postcard varint tags). A binary from before E13 cannot decode an entry with an Append. A mixed-version cluster must finish upgrading before the first Append (an accepted limit, written in the docs).
- The server simulation's linearizability checker models only single-key puts and reads. Append and Scan are checked there by the reference replay instead.
- Line budget: `tools/loc.sh` reports pulicat-core 3,635 / 3,650 and pulicat **7,841** / 7,850 (not 7,833).

### Decisions to settle at C13a (each with my recommendation)

1. **Counter encoding.** The counter at `key` is an ordinary value: exactly 20 ASCII digits, zero-padded, the same as the suffix of the entry keys. A `Get` shows it readably, and the format matches the keys it numbers.
2. **Put and Delete on a counter key.** They are allowed; a counter is plain data. A Put may set a counter (for example, to start a sequence at an offset), and a Delete resets it to 0. To make this safe, two rules apply:
   - An Append on a value that is not 20 digits aborts with a new reason, `NotACounter`.
   - An Append whose entry key `key/<new>` already exists aborts with `KeyExists`. So entries are write-once, and a reset counter can never overwrite one.
   - Inside one transaction, `Txn::new` refuses any other op whose key starts with an Append key followed by `/`. This is a new `TxnError`, answered with INVALID_ARGUMENT.
3. **A counter would pass `u64`.** The transaction aborts with a new reason, `CounterOverflow`, at the Append's index, and writes nothing. It is a normal abort, because it depends on the state. `n` is a `NonZeroU64`.
4. **Scan page limits and the cursor.**
   - `limit` is 1..=1,000 keys. A page also stops before its keys plus values pass 1 MiB, always returning at least one key. With 1 KiB keys and 64 KiB values, every page stays far below gRPC's 4 MiB default.
   - The cursor is plain, not opaque: the response's `cursor` key. The next page passes it as `after`. The request starts with either `from` (inclusive) or `after` (exclusive).
   - `from` and `after` must start with `prefix`, or the request is INVALID_ARGUMENT. `prefix` is 0..=1,024 bytes, and an empty prefix scans the whole table.
   - The response carries `at`. `at` is the first position not applied, so a later page that must read no older state passes `AtLeast(at - 1)` (corrected during C13d; `AtLeast(at)` would wait for a new entry). Each page is one consistent position; pages are not one snapshot.
5. **The stored outcome (found by the survey, not in D84).**
   - `Committed` becomes `Committed { version, counters }`, with one counter per Append in op order.
   - The snapshot format byte goes to `2`, and the reader keeps format `1`, whose outcomes have no counters.
   - Alternative: refuse format-1 snapshots, which is about 10 lines less but forces a fresh snapshot after the upgrade.

Example tables (call → result) are written at C13a. For instance: counter missing, then `Append(k, v, n=3)` → `Committed { counters: [3] }`, `k = "00000000000000000003"`, `k/00000000000000000003 = v`.

### Checkpoints

The order is types, core, backend checks, simulation, gRPC. Each logic checkpoint is red then green, and both runs go in its report.

| Checkpoint | Content | Tests that gate it |
|---|---|---|
| **C13-0** | This plan. | — |
| **C13a** | Types and signatures only, with bodies `unimplemented!`: <br>• `Op::Append { key: CounterKey, value, n: NonZeroU64 }` (`CounterKey` is 1..=1,003 bytes) <br>• `AbortReason::{NotACounter, CounterOverflow}`, `TxnError::AppendOverlap` <br>• `TxnOutcome::Committed { version, counters }` <br>• `ScanPrefix`, `ScanStart::{From, After}`, `ScanLimit`, `MAX_SCAN_BYTES` <br>• `ReplicaRequest::Scan`, `ReplicaResult::Scanned { at, items, cursor }` <br>• snapshot format 2 <br>• the draft proto messages (text in this doc only) <br>• the example tables for decisions 1–5 | `make check` green with no behaviour change; the Committed shape change compiles everywhere |
| **C13b** | Core: Append apply, the overlap rule, counters in dedup and snapshots (reading formats 1 and 2), Scan behind the read gate. | Red, then green: <br>• KV unit tests from the agreed tables <br>• retry returns the same counters <br>• snapshot round-trip with counters, and a pinned format-1 snapshot still loads <br>• an old entry without Append still decodes <br>• Scan answers under Stale, Linearizable and AtLeast, at one `at` <br>• pages: limit, 1 MiB cut, `after`, prefix edges (empty prefix, a key equal to the prefix, `0xFF` bytes) |
| **C13c** | Checks on every backend. A shared Append/Scan suite (in `pulicat/contract`, outside the budget) runs the server's replica driver over MemStore, DynamoDB Local, Postgres 17 and SeaweedFS on the Air. | Red, then green, on all four: <br>• entries with Appends round-trip through each log, including a near-limit entry <br>• restart replay and snapshot reload give the same counters and Scan results <br>• a retry after a lost answer returns the same counters <br>• Scan issues no store request beyond the consistency gate's tail read (counted on MemStore); the existing no-LIST rule on S3 still holds <br>• 5 runs per backend; only tests that pass 5 of 5 are gated |
| **C13d** | Simulation. <br>• Core `make sim-pulicat-sm`: Append in the KV sweep and the replica world; Scan in the reads; `RefModel` learns counters; new checks that each Scan page equals the reference at its `at`, that Linearizable and AtLeast scans are fresh, and that counters are dense and returned once. <br>• Server sim: append and scan clients; the reference replay checks counters and pages. | <br>• 3 planted bugs, each firing in at most 5% of seeds and caught within 1,000 (counter advanced by 1 rather than n; an Append that overwrites an existing entry; a Scan page that drops the key at its cut) <br>• `make sim-pulicat-sm` at 10k seeds and `make sim-pulicat` at 1,000 seeds green <br>• per-seed trace hashes for seeds 0..200 replay identically |
| **C13e** | gRPC API: <br>• `Op.append = 4` <br>• `Committed.counters` <br>• `rpc Scan` <br>• edge conversions and the status-code table in `kv.proto` <br>• the CLI `decode entry` shows Appends <br>• per-backend e2e through gRPC <br>• docs: D86 onward, status table | Red, then green: <br>• conversion tests (oversize `CounterKey`, `from` outside the prefix, limit 0 or 1,001 → INVALID_ARGUMENT) <br>• e2e on all three backends and in process <br>• `make check` and `make check-all` with all backends |

### Budget

- **Lines (estimate):**
  - core +250: types 50, Append and overlap 70, outcome and snapshot format 40, Scan 70, limits 20.
  - server, proto and cli +130.
  - The tests, sim, server-sim and contract are outside the budget.
- **Proposed raise (you agreed to one; these numbers are yours to confirm):**
  - pulicat-core 3,650 → 3,950.
  - pulicat 7,850 → 8,300.
  - Raise once at C13a, and report the actual counts at each checkpoint.
- **Kill signals:** stop and ask if any of these happens:
  - core goes past +400;
  - `make sim-pulicat-sm` takes more than 25 min (about 15 today) or `make sim-pulicat` more than 10;
  - any D-decision other than D84 and D85 needs to change.
- **Runs:** every build, test and Podman run happens on the Air (rsync from the repo root). `make sim-pulicat-sm` and the 5-run backend loops run detached under `caffeinate`.

### Roles

- Sonnet writes C13b–C13e.
- Opus at high effort does the `Committed` shape change across crates at C13a (a refactor).
- Haiku does the budget, docs and status-table edits.
- I write the briefs, review the diffs, and run every claim myself with real exit codes.

### Draft gRPC messages (C13a; built at C13e)

```proto
service Kv {
  // ...Submit, Get, TransactGet as today.
  // Lists keys under a prefix in byte order, all read at one log position.
  rpc Scan(ScanRequest) returns (ScanResponse);
}

message Op { oneof op { Put put = 1; Delete delete = 2; Check check = 3; Append append = 4; } }

// Adds n (at least 1) to the counter at key (missing = 0) and stores value at key + "/" +
// the new counter as 20 zero-padded digits. key is 1..=1003 bytes.
message Append { bytes key = 1; bytes value = 2; uint64 n = 3; }

message Committed {
  Version version = 1;
  // The new counter of each Append, in op order.
  repeated uint64 counters = 2;
}

message AbortReason {
  oneof reason {
    KeyExists key_exists = 1; KeyMissing key_missing = 2; VersionMismatch version_mismatch = 3;
    NotACounter not_a_counter = 4; CounterOverflow counter_overflow = 5;
  }
}

message ScanRequest {
  bytes prefix = 1;                            // 0..=1024 bytes
  oneof start { bytes from = 2; bytes after = 3; }   // must start with prefix; absent = prefix
  uint32 limit = 4;                            // 1..=1000
  ReadConsistency consistency = 5;             // required
}

message ScanResponse {
  uint64 at = 1;
  repeated ScanItem items = 2;
  optional bytes cursor = 3;                   // pass as `after` for the next page; absent = done
}

message ScanItem { bytes key = 1; Version version = 2; bytes value = 3; }
```

### Agreed behaviour (approved at C13-0; the tests of C13b–C13e are written from these tables)

Notation: `k/3` means the key `k/00000000000000000003`. A counter value `3` means the 20 ASCII digits `00000000000000000003`. `MAX` is `u64::MAX`.

**Append**

| # | State before | Submit | Outcome | State after |
|---|---|---|---|---|
| A1 | `k` missing | `Append(k, a, 3)` | `Committed { counters: [3] }` | `k = 3`, `k/3 = a` |
| A2 | `k = 3` | `Append(k, b, 1)` | `[4]` | `k = 4`, `k/4 = b` |
| A3 | `k = "abc"` | `Append(k, c, 1)` | `Aborted { 0, NotACounter }` | unchanged |
| A4 | `k = "3"` or `"0000000000000000000a"` (not 20 digits) | `Append(k, c, 1)` | `Aborted { 0, NotACounter }` | unchanged |
| A5 | `k = MAX` | `Append(k, d, 1)` | `Aborted { 0, CounterOverflow }` | unchanged |
| A6 | `k` missing, `k/1 = x` | `Append(k, e, 1)` | `Aborted { 0, KeyExists }` | unchanged |
| A7 | `k = 4`, then `Delete(k)` commits | `Append(k, z, 1)` (and `k/1` exists) | `Aborted { 0, KeyExists }` | unchanged: entries are write-once |
| A8 | `k` set by `Put(k, 100)` | `Append(k, y, 1)` | `[101]` | `k = 101`, `k/101 = y` |
| A9 | `j`, `k` missing | `[Put(j, 1), Append(k, f, 2)]` | `[2]` | `j`, `k`, `k/2` all carry the txn's version |
| A10 | `k`, `m` missing | `[Append(k, g, 1), Append(m, h, 5)]` | `[1, 5]` (op order) | both written |
| A11 | `j` missing | `[Check(j, Exists), Append(k, i, 1)]` | `Aborted { 0, KeyMissing }` | unchanged |
| A12 | two txns in one log entry, each `Append(k, _, 1)`, `k` missing | | `[1]`, then `[2]` | the second sees the first |
| A13 | after A1 committed | the same `TxnId` again | the same `Committed { version, counters: [3] }` | applied once |
| A14 | | `[Append(k, ..), Put(k/1, ..)]`, or any op on a key starting `k/` | refused by `Txn::new`: `AppendOverlap` (INVALID_ARGUMENT) | nothing |
| A15 | | `[Append(k, ..), Append(k, ..)]` | refused: `DuplicateKey` (as today) | nothing |
| A16 | | `Append` with a 1,004-byte key, or `n = 0` | refused at the edge (INVALID_ARGUMENT) | nothing |
| A17 | `k = 99999999999999999999` (20 digits, above `MAX`) | `Append(k, w, 1)` | `Aborted { 0, NotACounter }` (approved at C13b) | unchanged |

**Scan.** The state holds `a`, `a/1`, `a/2`, `a/3`, `b`, `b/1`, `0xFF`, `0xFF 0xFF`. The cursor is `None` exactly when no key under the prefix follows the last item returned.

| # | Scan | Items | Cursor |
|---|---|---|---|
| S1 | `prefix a/`, no start, `limit 10` | `a/1 a/2 a/3` | `None` |
| S2 | `prefix a/`, `limit 2` | `a/1 a/2` | `a/2` |
| S3 | `prefix a/`, `After(a/2)`, `limit 2` | `a/3` | `None` |
| S4 | `prefix a/`, `limit 3` | `a/1 a/2 a/3` | `None` |
| S5 | `prefix a` | `a a/1 a/2 a/3` (a key equal to the prefix is included) | `None` |
| S6 | empty prefix | all 8, in byte order | `None` |
| S7 | `prefix a/`, `From(a/2)` | `a/2 a/3` | `None` |
| S8 | `prefix a/`, `From(b)` or `After(b)` | refused: start outside the prefix (INVALID_ARGUMENT) | |
| S9 | `prefix c` | none | `None` |
| S10 | `prefix 0xFF` | `0xFF`, `0xFF 0xFF` | `None` |
| S11 | 20 keys `p` + 1 byte, each with a 64 KiB value, `limit 1000` | the first 15 (16 would pass 1 MiB of keys plus values) | the 15th key |
| S12 | `limit 0` or `limit 1001` | refused (INVALID_ARGUMENT) | |
| S13 | after a commit at `p` through another replica: `Linearizable`, or `AtLeast(p)` | `at >= p`, and the write is visible | |
| S14 | `Stale` | `at` is this replica's applied position | |
| S15 | after A1 | `prefix k/` returns `k/3 = a` with the Append's version | `None` |

**C13d result:**
- Core sim: a reference model checks Append counters and Scan pages. Append and Scan join the replica-world mix, with coverage counters.
- Planted bugs: three rare ones (append steps by one, append overwrites an entry, scan drops the page cut) are caught.
- Server sim: Append and Scan join the workload (about one third of ops), checked against the reference. Two planted bugs (counter off by one, scan drops an item) are caught.
- Verified on the build machine: `make check` exit 0 (114 s); `make sim-pulicat-sm` exit 0 (1,224 s, about twice the 545 s before E13); `make sim-pulicat` exit 0 (328 s). Lines: core 3,926 of 3,950, pulicat 8,204 of 8,300.
- `tools/playground.sh` gained `append`, `scan`, `scanall` and `counters` (a narrated demo), tried against the gRPC server on DynamoDB.
- Known gap, not fixed: the three older planted KV bugs fire in every seed rather than rarely. The scan planted bug is only in the KV sweep, not in the replica world.

## E13b. Append with extra counters and conditional puts (Sonnet, Opus for refactors)

**Status:** all checkpoints C13b-0 to C13b-b are approved and done (2026-12-14). It runs after E13 and before Kafka's E15. Decision D91. Branch `exp/E13b-append-counters` from main 68c566a.

**Goal:** one `Append` op that numbers one entry and also moves other counters and writes version-checked values, so that a Kafka level-0 file commits in one `Submit` whatever the number of partitions it holds.

**Hypothesis:** `Append { key, value, n, also, put_if }` (D91) runs in the replica's in-memory state like E13's Append. It needs no store change, S3 still sees no LIST, and the existing harnesses (KV sweep, replica world, server simulation, backend runs) can prove it. A level-0 file of 288 partitions then costs about 4 ops plus the Append, against 579 ops today.

**Scope:** pulicat only. No Kafka code and no Kafka names in pulicat. The backends and the store contract do not change.

**Agreed behaviour to write at C13b-0 (examples):**

| # | State before | Submit | Outcome |
|---|---|---|---|
| X1 | `i` = 9000; `d/17/0/l` = 1200; `d/17/1/l` missing | `Append(i, rec, 1, also=[d/17/0/l +50, d/17/1/l +30])` | `Committed { counters: [9001, 1250, 30] }`; `i/9001 = rec`; no entry under `d/17/0/l/` or `d/17/1/l/` |
| X2 | as X1, `d/17/0/p/48000` at version v7 | the same, with `put_if=[d/17/0/p/48000 @v7 -> s]` | committed; the key holds `s` |
| X3 | as X2, the key is at version v8 | the same | `Aborted`, `VersionMismatch` at the Append's index; no counter moves |
| X4 | `d/17/1/l` = "abc" | X1 | `Aborted`, `NotACounter`; nothing changes |
| X5 | `d/17/0/l` = `MAX` | X1 | `Aborted`, `CounterOverflow`; nothing changes |
| X6 | a `put_if` key expects absent, and it exists | X2 | `Aborted`, `KeyExists` |
| X7 | | `[Append(i, .., also=[c +1]), Put(c/5, ..)]`, or an op on a `put_if` key | refused by `Txn::new`: `AppendOverlap` |
| X8 | | a counter named in both `key` and `also`, or twice in `also` | refused: `DuplicateKey` |
| X9 | after X1 | the same `TxnId` again | the same `counters` |
| X10 | | an Append whose log entry would pass the ~350 KB limit | refused (INVALID_ARGUMENT). There is no cap on the number of `also` or `put_if` items; a commit with 288 `also` counters and 288 `put_if` items of 900 bytes fits |

**Rules the tests pin (C13b-0):**
- `counters` holds, for each Append in op order, its own new counter and then one new counter per `also` item, in the order given.
- Every key an op touches counts for the duplicate and overlap rules: the op's key, each `also` counter and each `put_if` key. A key named twice among the op keys and the `also` counters of one transaction is `DuplicateKey`. A touched key that starts with any Append counter (`key` or an `also` counter) followed by `/` is `AppendOverlap`. A `put_if` key that anything else in the transaction touches (another op, a counter, or a second `put_if` item) is also `AppendOverlap`.
- An Append's checks run in this order: its own counter, the `also` counters in order, the `put_if` conditions in order. The first failure is the abort reason, reported at the Append's op index.
- An aborted transaction writes nothing: no counter moves and no `put_if` value is written.
- Every key the Append writes (its counter, its entry, each `also` counter, each `put_if` key) carries the transaction's version.
- A plain Append (both lists empty) keeps the bytes it has in the log today. An Append with either list is a new variant on the wire, so a binary from before this change cannot decode it.
- A `put_if` item carries the same condition as a Put: `Exists`, `NotExists` or `VersionEq`.

### gRPC messages (drafted at C13b-0; built at C13b-a)

```proto
// Adds n to the counter at key and stores value at key + "/" + the new counter, as before.
// It also adds each `also` amount to its counter (missing = 0, no entry stored), and writes
// each `put_if` value if its condition holds. Everything commits or aborts together.
message Append {
  bytes key = 1; bytes value = 2; uint64 n = 3;
  repeated AlsoCounter also = 4;
  repeated PutIf put_if = 5;
}

// key is 1..=1003 bytes; n is at least 1.
message AlsoCounter { bytes key = 1; uint64 n = 2; }

// cond is required.
message PutIf { bytes key = 1; Condition cond = 2; bytes value = 3; }

message Committed {
  Version version = 1;
  // For each Append in op order: its new counter, then the new counter of each `also` item.
  repeated uint64 counters = 2;
}
```

**Checkpoints:**

| Checkpoint | Content | Tests that gate it |
|---|---|---|
| **C13b-0** | Types and signatures only, bodies `unimplemented!`: the extended `Op::Append`, `AbortReason` and `TxnError` changes, the `Committed` shape, the draft proto messages, and the example tables above. | `make check` green with no behaviour change |
| **C13b-a** | Core and contract checks: apply, the overlap rule, counters in dedup and snapshots, entry size bound; the shared suite on MemStore, DynamoDB Local, Postgres 17 and SeaweedFS on the Air. The `also` and `put_if` fields in `kv.proto` and their conversions are built here, not at C13b-b, so that the backend tests run through gRPC. | Red, then green: the tables X1–X10; a retry returns the same counters; a snapshot round-trip; an old entry without `also` still decodes; 5 runs per backend ; conversion tests. |
| **C13b-b** | The CLI and simulation: the CLI `decode entry`; the KV sweep, the replica world and the server simulation gain the new fields, and `RefModel` learns them. | Red, then green: 3 planted bugs, each firing in at most 5% of seeds and caught within 1,000 (an `also` counter that skips its add, a `put_if` that ignores the version, an abort that leaves one counter moved); `make sim-pulicat-sm` and `make sim-pulicat` green; `make check` and `make check-all` |

**C13b-0 result (approved 2026-12-14):** `Op::Append` gained `also: Vec<(CounterKey, NonZeroU64)>` and `put_if: Vec<PutIf>`, with `PutIf { key, cond, value }`. `Committed` did not change shape. Budgets were raised to pulicat-core 4,100 and pulicat 8,530. The replica-world trace hashes changed because the `Debug` text of an Append now prints the two lists; behaviour is the same and the new hashes are accepted.

**C13b-a result (approved 2026-12-14):**
- Core: `Txn::new` refuses duplicate counters and overlaps, and apply checks the own counter, the `also` counters and the `put_if` conditions in order before writing anything. 24 new core tests, 22 of them seen red first.
- gRPC: `Append.also` and `Append.put_if` in `kv.proto`, with conversions and conversion tests.
- Backends: the e2e test and the snapshot-and-trim test for the new fields pass 5 of 5 on DynamoDB Local, Postgres 17 and SeaweedFS.
- Size: an Append with 288 `also` counters and 288 `put_if` items of 900 bytes commits. One too large for a log entry is refused with INVALID_ARGUMENT.
- Verified on the build machine: `make check`, `make check-all` with the three backends, `make sim-pulicat-sm` and `make sim-pulicat` all exit 0. Lines: core 4,046 of 4,100, pulicat 8,341 of 8,530.

**C13b-b result (approved 2026-12-14):**
- Core simulation: the KV sweep and the replica world generate Appends with `also` and `put_if`, including aborting and refused transactions. The reference model computes both lists with its own code.
- Planted bugs in the core: an `also` counter that skips its add, a `put_if` that ignores a stale version, and an abort that moves a counter. Each was caught in 0 of 100 seeds before the simulation knew the fields. Each now fires only in the wild seeds (1 in 32) and is caught first at seed 5.
- Server simulation: the workload sends `also` and `put_if`, checked against the reference. One planted bug (an `also` counter recorded one too high) fires in 23 of 1,000 seeds and is caught at seed 7.
- CLI: `decode entry` prints `also` and `put_if`. A plain Append prints as before.
- The core and the reference never disagreed apart from the planted bugs.
- Verified on the build machine: `make check`, `make check-all` with the three backends, `make sim-pulicat-sm` (995 s) and `make sim-pulicat` (291 s) all exit 0. Lines: core 4,086 of 4,100, pulicat 8,408 of 8,530.

**Budget:** pulicat-core +150 and server, proto and cli +80 (about 400 with tests), then raise the budgets at C13b-0 and report the real counts at each checkpoint.

**Kill signals:** stop and ask if core goes past +250; if `make sim-pulicat-sm` takes more than 25 min; or if any D-decision other than D84, D87 and D90 needs to change.

**Roles:** as E13. Sonnet writes C13b-a and C13b-b, Opus at high effort changes the `Committed` and `Op::Append` shapes across crates at C13b-0, Haiku does the budget, docs and status-table edits. Every build and test runs on the Air.
