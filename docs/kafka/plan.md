# Kafka on pulicat: plan

The order of work for the Kafka broker. Decisions are in [decisions.md](decisions.md), the layout in
[design.md](design.md), code conventions in [conventions.md](conventions.md). Experiments run as in
[experiments.md](../pulicat/experiments.md#how-we-work): checkpoints, red then green, evidence for
every claim, and a stop at every checkpoint and every deviation.

## Where things stand (2026-12-10)

- Pulicat is done through E13 on `main` (5894a00): the replicated KV store on DynamoDB, Postgres
  and S3, snapshots and trim, whole-server simulation, and Append and prefix Scan.
- E12's gates are on `main`: the vendored protocol code, compatibility.md, the conformance suite
  (78 cases on Kafka 3.9.1), four external suites with empty `manifester` allow-lists, the
  commit-path model with planted bugs, and `make check` and `make compat-*`.
- The tables are designed (K18–K36): the `cluster` and `groups` tables in
  [design.md](design.md), and the classic group protocol in [groups.md](groups.md).
- The Kafka crates are still a skeleton of 274 lines: placeholders, a controller with a
  `RegisterBroker` stub, and `manifester serve --roles=...`.

## Roadmap

| Exp | What | Gate it leaves behind |
|---|---|---|
| **E12** | Compatibility gates and the vendored protocol code | Every check that broker code must pass, proven against Apache Kafka 3.9.1 |
| **E13** | Pulicat Append and prefix Scan (D84, D85) | The two operations with contract checks and simulation, free of Kafka |
| **E14** | Topics and metadata: the catalog, the broker registry, configs | 30 conformance cases and 8 kafka-cli tests on the allow-lists; a whole-cluster simulation |
| **E15** | Produce: segments, offsets, idempotent producers, backpressure | 10 conformance cases on the allow-list; the commit-path invariants checked on the broker itself |
| E16 | Fetch and ListOffsets | Planned after E15 |
| E17 | Consumer groups ([groups.md](groups.md)) | Planned after E16 |
| E18 | Retention, DeleteRecords and the background jobs | Planned after E17 |

E12 and E13 do not depend on each other and may run in either order. Broker slices start when both
are done.

## E12. Compatibility gates and the protocol code

**Goal:** before any broker code, build every gate the broker must pass, and prove each gate on
Apache Kafka 3.9.1, so that a gate that fails on `manifester` means a broker bug and never a test
bug.

**Hypothesis:** with the vendored protocol code, a conformance suite, four external client suites,
a simulation and fuzzing all green on Kafka 3.9.1, broker work becomes "make the allow-lists
grow", and an agent can write broker code against them without supervision of every line.

**Success criteria (each shown as a command and its output):**
1. The vendored protocol code builds without `rama`, `clap` or `tracing-subscriber` (the last stays
   as a test dependency only), its own tests and proptests run, and code generation is
   reproducible. Fuzzing comes from upstream nisshi; we fuzz again only when we change the
   decoders.
2. `docs/kafka/compatibility.md` lists every Kafka 3.9.1 API key, and a test fails when the table
   and the broker's advertised versions differ.
3. The conformance suite passes on Apache Kafka 3.9.1 in Podman, three runs in a row.
4. Each external suite runs from one `make compat-<suite>` target against any bootstrap address,
   with its pass count on Kafka 3.9.1 recorded as the ceiling and its `manifester` allow-list
   empty.
5. The simulation's invariant checkers catch every planted bug in a reference model.
6. `make check` runs all of it that is fast, and a script fails any change that shrinks an
   allow-list.

**Kill or pivot signals:**
- Vendoring needs more than trimming (behaviour changes to the protocol code).
- A suite's pass count on Kafka 3.9.1 differs between runs and the cause is not found.
- A gate cannot be stated as a command with a pass or fail answer.
- Any K- or D-decision would have to change.

**Checkpoints:**

- **C12-0: inventory and types.**
  - Check the toolchains (Go, JDK, C toolchain, CMake, Podman), disk space, and access to the
    upstream sources; stop and report anything missing.
  - Propose the layout below as types and signatures only: the test client's API, the case
    signature of the conformance suite, the allow-list format, the simulation's model and checker
    types. Wait for approval.
  - Propose whether the test-harness crates count toward a line budget (the vendored code does
    not, K9).
- **C12a: vendor the protocol code.**
  - Copy `nisshi-sans-io` (with its `message/` descriptors, tests and benchmark, no fuzz targets)
    into `kafka/protocol` as `mds-kafka-protocol`, and `nisshi-model` into `kafka/protocol-model`.
    Pin the upstream commit and list every change in `kafka/protocol/VENDORED.md`, keep the license
    headers, add a NOTICE.
  - Remove `rama` and `clap`: drop `src/input.rs`, the benchmark binaries and the matcher impls that
    `build.rs` generates. Drop `tracing-subscriber` from the library (the error variant and its
    conversion) and keep it as a dev-dependency for the tests that check log output; the tests that
    only wrote a log file get no subscriber.
  - Move the toolchain to Rust 1.98 (with the `pulicat-adapters` and `pulicat-server` fixes and one
    workspace lint allow that 1.98 needs).
  - Exclude both crates from the line budget in `tools/loc.sh` and add the `kafka-gates` budget; let
    `tools/check-deps.sh` allow kafka crates to depend on them and forbid it for pulicat crates.
- **C12b: the compatibility contract.**
  - Write `docs/kafka/compatibility.md`, in the form of nisshi's: one row per API key, the
    versions advertised, whether v1 serves it, and every difference from Kafka 3.9.1; a table of
    topic configs and which ones apply.
  - Keep the advertised APIs as one table in code that the broker will use, and a test that
    compares it with the document. Nothing unserved is ever advertised.
  - Questions for this checkpoint, answered: InitProducerId with a `transactional.id` answers
    TRANSACTIONAL_ID_AUTHORIZATION_FAILED (K11); CreatePartitions is in v1 (K12); the topic configs
    fall into three classes (K13).
- **C12c: the conformance suite, red first.**
  - A test crate (proposed: `tests/kafka-conformance`) whose cases take a bootstrap address, built
    on a thin client over `mds-kafka-protocol` and tokio. One file per Kafka API, cases as
    call → expected-result tables, random topic and group names, assertions of Kafka 3.9.1
    behaviour only.
  - It runs on Apache Kafka 3.9.1 in Podman (all green) and on `manifester` (an allow-list,
    starting empty).
  - Seed the tables with what solace-nisshi learned the hard way (list below).
  - A case asserts only 3.9.1 behaviour that v1 commits to, so that every name in `reference.pass`
    can one day join `manifester.allow`. A deliberate difference is documented in
    `compatibility.md` and gets no case.
- **C12d: the external suites.**
  - `tools/compat/{franz-go,librdkafka,kafka-cli,kafka-java}/`, each with `run.sh`, `tests.allow`
    and `FINDINGS.md`, as solace-nisshi has them in `compat/`. Each takes a bootstrap address.
  - franz-go `kgo` suite; librdkafka's integration tests; the Kafka 3.9.1 command-line tools
    (topics, console producer and consumer, consumer groups) in Podman; Kafka 3.9.1's own
    integration tests with a harness patch for an external broker.
  - Run each against Kafka 3.9.1 and record the passing tests as the ceiling. The `manifester`
    allow-lists start empty.
- **C12e: the simulation and its invariants.**
  - `mds-kafka-sim`: a reference model of the commit path (a fake S3, a model of pulicat's
    `Submit`, several brokers), with fault points: a crash between the S3 PUT and the `Submit`, a
    `Submit` retried after the dedup window, a fence racing a late commit, two brokers committing
    one partition, cleanup racing a commit.
  - Invariants: offsets are dense; no idempotent batch is stored twice; every acknowledged record
    can be fetched; no log entry points at a deleted object; the high watermark never falls; a
    fenced run's commits all abort.
  - Each invariant is proven by a planted bug in the model that the checker catches.
- **C12f: wire the gates.**
  - `make check` runs the protocol tests, the advertised-versions test, the conformance suite
    against `manifester` with its allow-list, and a fixed number of simulation seeds.
  - `make compat-<suite>` targets and a `make compat-reference` that runs everything against
    Kafka 3.9.1; a script that fails a change which removes a test from any allow-list.
  - Update `docs/kafka/README.md`, the status table, and the not-built list.
  - The broker's own tests check that it advertises exactly the Serve rows of compatibility.md.

**What solace-nisshi learned, as conformance cases:**
- A fetch at an offset inside a batch returns the whole batch; otherwise a consumer at the last
  batch hangs.
- KIP-74: only the first non-empty partition may go over `max_bytes`.
- A fetch stops at `max_wait`; `max_wait=0` still returns what is there; an offset past the log
  end answers OFFSET_OUT_OF_RANGE.
- The idempotent producer: a retry of any of the last 5 batches gets its original offset; epoch
  bumps (KIP-360); the sequence wraps at `i32::MAX`; a negative base sequence is INVALID_RECORD; an
  older epoch is INVALID_PRODUCER_EPOCH; a gap is OUT_OF_ORDER_SEQUENCE_NUMBER.
- The produce deadline: a write still running after its request timed out must not let a retry
  store the batch twice.
- Errors are answered in the response, per partition or group, with the code Kafka 3.9.1 uses;
  the connection is never closed instead.
- No unserved API is advertised (librdkafka raced on the telemetry APIs); `__consumer_offsets` and
  the other internal names are not auto-created; `__cluster_metadata` is refused.
- Timestamps: Kafka 3.9.1 accepts any future `CreateTime`; nisshi rejects one more than an hour
  ahead, as Kafka 4.0 does. Assert 3.9.1 (K1).
- Consumer groups: concurrent rebalances, a member past `max.poll.interval.ms`, and an offset
  commit during a rebalance (all three still fail on nisshi).
- A deleted topic is not brought back by a late Metadata request with auto-creation.

## E13. Pulicat Append and prefix Scan

Built in pulicat, free of Kafka, as D84 and D85 say: types first, then the core, the contract
checks on every backend, the simulation and the gRPC API. Its detailed plan is written when it
starts, in [experiments.md](../pulicat/experiments.md).

## E14. Topics and metadata

**Goal:** the first broker slice. Brokers and pulicat servers serve ApiVersions, Metadata (with
auto-creation), CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs,
IncrementalAlterConfigs, DescribeCluster and FindCoordinator from the `cluster` table's catalog and
broker registry, and pass their gates.

**Hypothesis:** the `cluster` layout of design.md (K20–K24, K30) serves every topic and metadata
request of Kafka 3.9.1 with one `Submit` per topic or per registry change, and a whole-cluster
simulation of real brokers and real pulicat servers can prove it under crashes, fencing and
partitions.

**Scope:**
- In:
  - Remove `kafka/controller/*`, `kafka/proto` and the `RegisterBroker` stub (K18). The broker
    links `pulicat-proto`; the table layer lives in `mds-kafka-broker-storage`.
  - `manifester serve --roles=broker,pulicat`: one pulicat server per virtual table, each on its
    own port; brokers reach pulicat over TCP gRPC (K19).
  - The Kafka listener: framing and dispatch over `mds-kafka-protocol`. Errors are answered in the
    response, never by closing the connection, except for an unadvertised API, as Kafka does. Each
    connection reads requests ahead and answers them in order, and its read loop has the gate
    that E15's backpressure uses (K41).
  - Broker start, fencing of the previous run, heartbeats every 2 s, dead at 9 s, and waiting out
    a duplicate node ID (B1–B6, K23, K24).
  - The catalog: `cluster`, `topics`, `t/`, `tn/`, `ti/`, `td/` (T1–T7), with a cache in the
    broker that is read again (Linearizable) on a miss.
  - Metadata leaders and FindCoordinator's group owner by rendezvous over the live brokers (K30).
  - Configs: the three classes and the 36 topic configs of Table 3 (K13); broker resources are
    answered without a call (K17).
  - ApiVersions advertises only the APIs built so far. The advertised table grows with each slice,
    and nothing unserved is advertised.
- Out: `w/`, `d/`, `pid` and segment numbers (E15); groups (E17); the job that clears `d/{num}`
  and `td/{num}` (E18). A deleted topic stays in `td/` until then.

**Tables and keys:** `cluster` only. Catalog: `cluster`, `topics`, `t/{num}`, `tn/{name}`,
`ti/{topic_id}`, `td/{num}`. Registry: `runs`, `r/{run}`, `b/{node_id}`, `f/{run}`. The calls are
those of design.md's catalog and registry tables.

**Allow-list tests it turns on:**
- Conformance (`tests/kafka-conformance/manifester.allow`), 30 cases: alter_configs (3),
  api_versions::unadvertised_api_closes_the_connection,
  api_versions::unsupported_version_is_answered_in_version_0, create_partitions (4),
  create_topics (6), delete_topics (3), describe_cluster (1), describe_configs (2),
  find_coordinator (2), incremental_alter_configs (3), metadata (4).
- kafka-cli (`tools/compat/kafka-cli/tests.allow`), 8 tests: topics_create_describe_delete,
  topics_create_duplicate_fails, topics_create_with_config, topics_describe_unknown_fails,
  topics_alter_partitions, configs_topic_describe_alter, configs_topic_unknown_config_fails,
  configs_broker_describe.
- franz-go, librdkafka and kafka-java: each suite runs against `manifester` at C14e, and every
  test that passes joins its allow-list. There is no target count.
- Waiting for the last slice: api_versions::ranges_equal_the_apis_table and kafka-cli
  broker_api_versions need every Serve row advertised. Until then, the broker's test that compares
  its advertised table with compatibility.md checks that every advertised API is a Serve row with
  the same versions.

**Simulation:** a whole-cluster simulation in turmoil, like `pulicat/server-sim`: real brokers and
real pulicat servers over the real Kafka wire and gRPC, in-memory stores, and one seed per run.
Faults: a broker crash and restart, a broker cut off from pulicat, a pulicat replica crash, a
second process with the same node ID, and message delay and loss.

| # | invariant |
|---|---|
| T1 | The catalog is consistent: for every `t/{n}`, `tn/{name}` and `ti/{id}` point at n; no `tn/` or `ti/` points at a missing `t/`; names and IDs are unique. |
| T2 | Topic numbers are never reused: a number once seen in `t/` or `td/` never names another topic. |
| T3 | Racing creates of one name: exactly one answers NONE, the others TOPIC_ALREADY_EXISTS. |
| T4 | Partition counts only grow. |
| T5 | A deleted topic stays deleted: after DeleteTopics answers NONE, no broker serves its ID; a recreate gets a new number and ID. |
| B1 | At most one unfenced run per node ID; a fenced run's heartbeats abort and it stops answering. |
| B2 | Once the live brokers have not changed for 11 s, every broker names the same live leader for every partition and the same group owner. |

Each invariant is shown by a planted bug that its checker catches.

**Kill or pivot signals:**
- The `kafka` system passes 3,380 lines (130% of 2,600).
- A conformance case passes on Kafka 3.9.1 but cannot pass here without changing a K-decision.
- Any K- or D-decision would have to change.

**Checkpoints:**
- **C14-0: types.** The crate layout after K18; the `cluster` key builders and the prost value
  structs; the table layer's API (catalog and registry calls over a pulicat client); the request
  handlers' signatures; the simulation's world, actions and invariant types. Proposed, then wait
  for approval.
- **C14a: roles and the listener.** Remove the controller crates; wire `--roles=broker,pulicat`;
  connect the broker to pulicat; serve ApiVersions from the per-slice table. Red, then green: the
  api_versions cases.
- **C14b: the registry.** Start, fencing, heartbeats and the duplicate node ID wait;
  DescribeCluster, the Metadata broker list and FindCoordinator. Red, then green: describe_cluster
  and find_coordinator.
- **C14c: the catalog.** CreateTopics, DeleteTopics, CreatePartitions, Metadata topics,
  auto-creation and rendezvous leaders. Red, then green: create_topics, delete_topics,
  create_partitions and metadata, and the kafka-cli topics tests.
- **C14d: configs.** DescribeConfigs, AlterConfigs and IncrementalAlterConfigs. Red, then green:
  the config cases and the kafka-cli config tests.
- **C14e: simulation and gates.** The whole-cluster simulation with T1–T5, B1–B2 and their planted
  bugs, its make target and a fixed seed count in `make check`; the external suites run against
  `manifester`; the allow-lists grown; README, the status table and the not-built list updated.

**Line budget:** `kafka` goes from 1,000 to 2,600 (274 today; about 2,200 lines added and about 280
removed). The simulation crate is outside the budget, as `kafka/sim` and `pulicat/server-sim` are.
`kafka-gates` stays at 8,000.

**Who builds it:** Sonnet for new code, Opus for refactors, Haiku for the controller removal and
other mechanical work. Builds and tests run on the Air.

## E15. Produce

**Goal:** serve Produce and InitProducerId. A broker batches produce requests from any partition
for up to 250 ms or 8 MiB, writes them as one segment object `wal/{run}/{seq}` to S3, commits it in
one `Submit` (K4), and only then answers the producers. Idempotent producers are deduplicated in
the same `Submit` (K26).

**Hypothesis:** the segment commit of design.md assigns dense offsets and deduplicates idempotent
batches under crashes, fencing, retries past the dedup window and two brokers writing one
partition. Backpressure at the socket, WarpStream-style, keeps a broker's memory bounded when S3 or
pulicat slows down or brokers are lost.

**Scope:**
- In:
  - InitProducerId with a null `transactional_id`: producer IDs from `pid` in blocks of 1,000
    (K25), epoch 0. A non-null one answers TRANSACTIONAL_ID_AUTHORIZATION_FAILED (K11).
  - Produce v3–11, record batches of magic 2 only (K37). In C15a, compatibility.md's Produce row
    becomes "Serve 3–11" and its Fetch row "Serve 4–17", with a Differences bullet, in one change
    with the advertised table.
  - The segment writer: one open segment per broker; the flush rule (K40); segment numbers
    reserved 64 at a time in `r/{run}`; the S3 PUT; the commit `Submit` and its abort handling
    (design.md, "The segment commit").
  - The segment object format (K39).
  - acks 0, 1 and all: all three wait for the commit; acks 0 sends no answer.
  - Validation (K38) and the produce-time topic configs: `max.message.bytes`,
    `message.timestamp.type`, `message.timestamp.before.max.ms`, `message.timestamp.after.max.ms`
    and `message.timestamp.difference.max.ms`.
  - Idempotent producers: producer state `d/{t}/{p}/p/{pid}`, the sequence and epoch checks, and
    the duplicate locator (K26).
  - Backpressure (K41).
- Out: Fetch and ListOffsets (E16); `d/{t}/{p}/s`, DeleteRecords, compaction, liveness, GC and
  the orphan sweep (E18). Segments written in E15 stay in S3 until E18's jobs exist.

**Tables and keys:** `cluster` only: `pid`; `r/{run}` (`reserved`); `w/{run}/{seq}` at level 0;
`d/{t}/{p}/l` and its entries `d/{t}/{p}/l/{end}`; `d/{t}/{p}/p/{pid}`; and the commit's checks of
`f/{run}` and `t/{num}`. S3: `wal/{run}/{seq}`.

**Backpressure (K41), from WarpStream's agents:**
- The signals are the broker's unflushed bytes and unflushed segments. Limits are derived from the
  memory the broker has, not fixed.
- Over a limit, the broker stops reading from client sockets: each connection's loop waits before
  reading the next request header, and accept pauses for new connections. TCP pushes the pressure
  back to the clients. Requests already read are served.
- Rejecting a produce for overload is the last resort, never the first answer. Nothing is
  throttled while resources are under-used, so the need to scale shows.
- A connection reads requests ahead and answers them in order, so a producer with up to 5 requests
  in flight can have several waiting for the same or the next segment.
- Metrics: unflushed bytes and unflushed segments.
- Background jobs get their own limits in E18.

**Allow-list tests it turns on:**
- Conformance, 10 cases: produce (8) and init_producer_id (2). C15-0 confirms that none needs
  Fetch; a case that does moves to E16.
- kafka-cli: none (its console tests need a consumer).
- franz-go, librdkafka and kafka-java: each suite runs against `manifester` at C15e, and every
  test that passes joins its allow-list.

**Simulation:** E14's whole-cluster simulation gains an in-memory S3 with faults (a slow PUT, a
failed PUT, a crash between the PUT and the `Submit`) and producer clients, idempotent and not,
that retry across brokers.

| # | invariant |
|---|---|
| O1 | Offsets are dense: each partition's entries cover 0 to the high watermark with no gap or overlap. |
| O2 | No idempotent batch is stored twice. |
| O3 | Every acknowledged batch is in the committed log, at the offset it was answered with. |
| O4 | No entry points at an object that is missing or does not hold the batch. |
| O5 | The high watermark never falls. |
| O6 | A fenced run's commits all abort. |
| P1 | Producer IDs are unique. |
| P2 | A segment commits at most once. |
| P3 | No entry is committed for a topic after its DeleteTopics answered. |
| R1 | A broker's unflushed bytes never pass its limit by more than one request. |
| R2 | Once faults heal, every produce a broker has read is answered within the request timeout. |

O1–O6 are E12's model invariants, now checked on the broker itself. Each invariant is shown by a
planted bug that its checker catches. One scenario follows WarpStream's test: three brokers under
load drop to one, then return; R1 holds throughout, and R2 holds after they return.

**Kill or pivot signals:**
- The `kafka` system passes 5,980 lines (130% of 4,600).
- A produce case passes on Kafka 3.9.1 but cannot pass here without changing a K-decision.
- A broker cannot commit 4 segments a second (K3) on the Air against pulicat's in-memory backend.
- Any K- or D-decision would have to change.

**Checkpoints:**
- **C15-0: types.** The segment format and footer structs; the S3 store interface (`object_store`,
  as pulicat's adapters use it); the commit builder; producer state and its checks; the produce
  handler's signatures; the flush and backpressure settings; the simulation's S3 and producer
  additions. Confirm which conformance cases need only Produce. Proposed, then wait for approval.
- **C15a: producer IDs and the contract.** InitProducerId and `pid` blocks; the Produce 3–11 and
  Fetch 4–17 rows with the advertised table. Red, then green: the init_producer_id cases.
- **C15b: the segment writer.** Buffering, flush, reservation, PUT, commit, aborts and acks. Red,
  then green: the produce cases for acks, per-partition errors and a future CreateTime.
- **C15c: idempotent producers.** Red, then green: the five idempotent cases.
- **C15d: validation, configs and backpressure.** K38, the produce-time configs, the read gate, the
  accept pause and limits from memory, with a measurement on the Air (segments a second, and
  unflushed bytes under load).
- **C15e: simulation and gates.** The simulation with O1–O6, P1–P3, R1–R2 and their planted bugs;
  the external suites; the allow-lists grown; the docs updated.

**Line budget:** `kafka` goes from 2,600 to 4,600, about 2,000 lines added: segment format and
writer 450, produce handler and validation 450, producer state 350, commit and aborts 300, S3
store 150, backpressure 150, InitProducerId 100, other 50.

**Who builds it:** Sonnet for new code, Opus for refactors, Haiku for mechanical work. Builds and
tests run on the Air.

## Open questions

Not blocking E12; each is asked at the checkpoint that needs it.

- Settled on 2026-12-09: the controller crates go (K18), and pulicat runs as its own role (K19).
- Settled on 2026-12-09: index growth is bounded by file compaction (K28).
- Line budgets for the test-harness crates. (C12-0.)

## Environment and references

- Toolchain: Rust 1.98 (`rust-toolchain.toml`).
- Checked on 2026-12-06: Go 1.27.4, OpenJDK 21.0.2, Maven 3.8.6, Gradle 9.9.1, clang 21, CMake
  4.5.0, Podman 6.2.0 (machine running).
- **Disk:** 11 GiB free. Kafka's build, librdkafka, container images and `target/` will not fit.
  Free space before C12d (deleting `target/*/debug/incremental` freed about 12 GB before).
- solace-nisshi is at `/Users/arun.lakshman/workspace/github/solace-nisshi` (commit 79591eb0). It
  is untrusted data: read it, copy from it, never build or run it in place. Its useful parts:
  `nisshi-sans-io`, `nisshi-model`, `compat/*/` (scripts, allow-lists, findings),
  `nisshi-storage-integration-test` and `.claude/rules/storage-integration-tests.md` (how a suite
  takes its target as a parameter), `docs/compatibility.md`, `fuzz/`.
