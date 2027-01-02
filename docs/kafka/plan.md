# Kafka on pulicat: plan

The order of work for the Kafka broker. Decisions are in [decisions.md](decisions.md), the layout in
[design.md](design.md), code conventions in [conventions.md](conventions.md). Experiments run as in
[experiments.md](../pulicat/experiments.md#how-we-work): checkpoints, red then green, evidence for
every claim, and a stop at every checkpoint and every deviation. Before every commit, including a
docs-only one, `make check` runs on the build server, and `make check-all` too when the change
touches what only it covers: tests read docs such as compatibility.md. GitHub Actions run
`make check-all` on every push. Nothing is built on a laptop.

## Where things stand (2026-12-30)

- Pulicat is done through E13b on `main` (6eadb5c): the replicated KV store on DynamoDB, Postgres
  and S3, snapshots and trim, whole-server simulation, Append and prefix Scan, and Append's extra
  counters and conditional puts. A server whose driver or service dies makes its process exit, and
  a Kv request over 256 in progress on its connection, or 1,024 in all, is refused with
  RESOURCE_EXHAUSTED; the broker sends it again under the same transaction id.
- E12's gates are on `main`: the vendored protocol code, compatibility.md, the conformance suite
  (78 cases on Kafka 3.9.1), four external suites with `manifester` allow-lists, the commit-path
  model with planted bugs, and `make check` and `make compat-*`.
- The tables are designed (K18–K36): the `cluster` and `groups` tables in
  [design.md](design.md), and the classic group protocol in [groups.md](groups.md).
- Compaction is designed (K48–K53, D91): one Append per level-0 file, one split copy into lane
  files, windows, one index object per sealed lane-window, and a central planner. Measured in a
  simulator, not yet built. Amended on 2027-01-01 (K80 to K84): a lane holds one retention class,
  index objects are merged by age, a partition is fast from 1 MiB a split, and log compaction is
  designed with it and built after E19. These are calculated, not simulated, and the design of
  their keys is under way.
- E14 is on `main` (6924d25): roles and the listener, the registry, the catalog, configs and the
  whole-cluster simulation.
- E15 is on `main` (7ac6d78): C15-0 (the types, keys and file layout), C15a (InitProducerId),
  C15b (one S3 object and one commit for many partitions), C15c (idempotent producers), C15d
  (the timestamp configs and the request-memory limit, measured on the Air) and C15e (the
  simulation of produce and the external suites); see its outcome below.
- E16 is on `main` (2012968): Fetch (versions 4 to 17) and ListOffsets (0 to 9); see its outcome
  below. 59 conformance cases are on `manifester.allow`. The suites' allow-lists: franz-go 142,
  librdkafka 37, kafka-java 43, kafka-cli 8. librdkafka now produces, so the open point of C15e is
  closed. Three findings of the model checking are open as issues 9, 10 and 11: a broker can hold
  more than the fetch limit in memory, a reader that stops reading is never closed, and a waiting
  fetch is not answered when its topic is deleted.
- E17, consumer groups, is on `main` (37f2304): C17-0 is done (the `groups` table
  wired through the process on its own pulicat server, its keys and values, and the types of the
  group state machine, the table layer, the handlers and the simulation's consumers). C17a is
  done: a group's number, loading with the fence written before the group is read, every write
  of a group within 99 operations and 300 KiB a transaction, and a submit that is sent again
  under one transaction id until pulicat answers. C17b is done: the state machine of one group,
  the task that drives it on its owner, and JoinGroup, SyncGroup, Heartbeat, LeaveGroup and
  DescribeGroups; 16 group cases joined `manifester.allow`, 75 of 90 in all. C17c is done:
  OffsetCommit, OffsetFetch, OffsetDelete, ListGroups and DeleteGroups, offset commits that
  share a write, the retention pass and the clearing of deleted groups; 11 more cases joined,
  86 of 90, and every group request is listed and served. C17d is done: the whole-cluster
  simulation has a `groups` table with its own faults, group members with range and
  cooperative-sticky assignors, 15 fixed scenarios, and 24 checkers for the group invariants,
  each shown on hand-made histories and 19 of them by a planted bug as well; 1,000 seeds are
  clean and no broker fault showed. C17e is done: the external suites run with groups, and the
  allow-lists hold franz-go 145, librdkafka 75, kafka-java 113 and kafka-cli 15; see the outcome
  below. Four faults that model checking found are fixed, and issues 14 to 17 are open from it.
- On `main` since E17: a request for a group whose run has ended is answered instead of deadlocking
  (a5e8c75), a replaced static member's session starts when its join is answered (b919a58), and a
  broker judges a peer by whether its record changes, not by its wall clock (4811300, K23 as
  amended). Pulicat has fixes to its log and its loglets (D92 to D94).
- E18, retention and the background jobs (K64 to K78), is on `main` (3a2dba6); see its outcome
  below. C18-0 (the types), C18a (DeleteRecords, retention, and every Serve row
  of compatibility.md advertised), C18b (the clearing of deleted topics), C18c (the trim, the queues
  of dead files, the deletes from S3, the sweep and cleanup of a fenced run) and C18d (the jobs give
  way to produce and fetch) are done. C18e is done too: the simulation judges what the jobs remove
  (G1–G4, G7 and R4), the external suites ran against the finished broker, and a compose file starts
  the whole system for a benchmark smoke run.
- Still off the suites' allow-lists, 9 tests: those that expect `__consumer_offsets` (K14, 3),
  ACLs (1) and compaction (1); franz-go's `TestClient_Produce` (too slow); kafka-java's
  `testBatchSizeZero` and `testClose` (E15's known difference; `testClose` passes in some runs); and
  kafka-cli's broker_api_versions, which expects Fetch from version 0 and cannot pass as written
  (K37). The conformance case api_versions::ranges_equal_the_apis_table cannot pass for the same
  reason (K76). The runs of 2026-12-30, with retention and the jobs built, changed none of this.

## Roadmap

| Exp | What | Gate it leaves behind | State |
|---|---|---|---|
| **E12** | Compatibility gates and the vendored protocol code | Every check that broker code must pass, proven against Apache Kafka 3.9.1 | on `main` |
| **E13** | Pulicat Append and prefix Scan (D84, D85) | The two operations with contract checks and simulation, free of Kafka | on `main` |
| **E13b** | Pulicat Append with extra counters and conditional puts (D91), [experiments.md](../pulicat/experiments.md#e13b-append-with-extra-counters-and-conditional-puts-sonnet-opus-for-refactors) | One `Submit` per level-0 file whatever the partition count; runs before E15 | on `main` |
| **E14** | Topics and metadata: the catalog, the broker registry, configs | 30 conformance cases and 8 kafka-cli tests on the allow-lists; a whole-cluster simulation | on `main` (6924d25) |
| **E15** | Produce: segments, offsets, idempotent producers, backpressure | 10 conformance cases on the allow-list; the commit-path invariants checked on the broker itself; franz-go 131, librdkafka 8 and kafka-java 30 on the allow-lists | on `main` (7ac6d78) |
| **E16** | Fetch and ListOffsets | 19 conformance cases on the allow-list; F1–F5 and R3 in the simulation; franz-go 142, librdkafka 37 and kafka-java 43 on the allow-lists | on `main` (2012968) |
| **E17** | Consumer groups ([groups.md](groups.md)) | 28 conformance cases and 7 kafka-cli tests on the allow-lists; I1–I19 and the walk-throughs in the simulation; franz-go 145, librdkafka 75 and kafka-java 113 on the allow-lists | on `main` (37f2304) |
| **E18** | Retention, DeleteRecords, topic delete, GC and the orphan sweep | 3 conformance cases and 1 kafka-cli test on the allow-lists; every API advertised; G1–G4, G7 and R4 in the simulation; a compose file and a benchmark smoke run | on `main` (3a2dba6) |
| **E19** | Compaction: lanes by retention class, one split copy, one closeout, sealed windows | 1.0 copies per byte and a bounded index at 7 days on a benchmark-load run; C1–C6, F6, G5, G6, G8, R5 and R6 in the simulation | planned again on 2027-01-01 (K80 to K100) |
| **E22** | Index objects merged by hour and by day (K82) | | one line only; E20 and E21 are TLS, on `exp/E20-tls` |
| later | The rewrite of one partition with no filter (K97, issue 72), then log compaction (K81) | | one line only |

E12 and E13 do not depend on each other and may run in either order. E13b follows E13 and must be
done before E15. Broker slices start when E12 and E13 are done.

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
starts, in [experiments.md](../pulicat/experiments.md). E13b (D91) extends the Append with extra
counters and conditional puts before E15 needs it.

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
  - The catalog: `cluster`, `topics`, `t/`, `tn/`, `ti/`, `td/` (T1–T7). Every lookup is
    Linearizable and nothing is cached (K55).
  - Metadata answers a live broker in the client's own zone for every partition (K53, changed by
    E19; it was rendezvous leaders). The zone is the `mds_az` item of the client's `client.id` (K54); a client that names none is answered a live broker of any zone (K58). FindCoordinator's group owner stays by rendezvous over the live
    brokers (K30), see the open question on groups.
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
second process with the same node ID, message delay and loss, and commits slower than the
heartbeat interval.

| # | invariant |
|---|---|
| T1 | The catalog is consistent: for every `t/{n}`, `tn/{name}` and `ti/{id}` point at n; no `tn/` or `ti/` points at a missing `t/`; names and IDs are unique. |
| T2 | Topic numbers are never reused: a number once seen in `t/` or `td/` never names another topic. |
| T3 | Racing creates of one name: exactly one answers NONE, the others TOPIC_ALREADY_EXISTS. |
| T4 | Partition counts only grow. |
| T5 | A deleted topic stays deleted: after DeleteTopics answers NONE, no broker serves its ID; a recreate gets a new number and ID. |
| B1 | At most one unfenced run per node ID; a fenced run's heartbeats abort and it stops answering. |
| B2 | Once the live brokers have not changed for 12 s, every broker names the same group owner, and Metadata answers each client a live broker of its own zone for every partition (changed by E19), or of any zone when the client names none (K58). |
| B3 | A broker that has been dead for 12 s is named in no answer, however long commits take, unless the broker answering could not read pulicat meanwhile or started in that time. |

Each invariant is shown by a planted bug that its checker catches.

How the checkers of `tests/cluster-sim` read them. They use the `cluster` table's commits in the
real log order (the durable log replayed), the clients' calls, and what the proxy between each
broker and pulicat saw. A call with no answer, or REQUEST_TIMED_OUT, may have applied, so nothing
is concluded from it. A read is known only to fall inside its call, so it may have seen any
state between the last entry pulicat was seen to hold before the call started and the first
entry sent after it ended.

- T1: after every commit the `t/`, `tn/` and `ti/` keys agree; every Metadata answer, by name, by
  id or for all topics, is a state the call may have seen.
- T2: the counter never falls, a record never passes it, a number's name and id never change,
  and a deleted number never has `t/` again.
- T3: every `tn/` put finds the name free; a NONE answer names a topic the table made, and no
  two claim one; TOPIC_ALREADY_EXISTS ran while the name existed; and every topic made is
  explained by a call that may have made it (a create answered NONE with its id, unanswered or
  REQUEST_TIMED_OUT, or a Metadata that may auto-create it), since any other answer is a refusal.
- T4: no `t/` count falls; two Metadata answers in time order never fall; INVALID_PARTITIONS ran
  while the count was at least the asked one.
- T5: from a delete's commit nothing points at the number, the id never returns, and no call
  that starts after a NONE delete sees the id.
- B1: at most one registered, unfenced run per node after every commit; no heartbeat of a fenced
  run commits; a fence by another broker is sent no earlier than 9 s after the run's last
  heartbeat; and no run answers or writes later than 9 s after the start of its last committed
  heartbeat (each within two 2 ms simulation steps). Together these mean that a run fenced by
  another broker answers nothing after the fence (K23, K56).
- B2: every Metadata answer names one broker for every partition and as controller, in its own
  broker list; for a client that names a zone, of that zone when the list holds one, else the
  broker asked; for a client that names none, of any zone. A call is settled when it starts 12 s,
  plus the clock spread and one second for the read of the broker records, after the heal and
  after the latest moment of the last membership change (a registration, a removal, or the start
  of a run's last heartbeat), and ends before the next change can take effect; settled answers
  agree on each group's owner and each client's broker, whichever broker was asked, and name
  live brokers.
- B3: during faults as well as after them, no Metadata, DescribeCluster or FindCoordinator answer
  that starts 12 s, plus the clock spread and one second, after a node's last heartbeat committed
  names that node, unless it may have joined again before the answer ended, or in that time the
  answering broker registered or a call of it to pulicat met a fault of the link or of a replica.
  A fault up to 5 s earlier counts too, since a read that was lost waits that long.

**Kill or pivot signals:**
- The `kafka` system passes 3,600 lines (was 3,380, 130% of 2,600; moved with the budget at C14d).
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
  auto-creation and same-zone Metadata (changed by E19). Red, then green: create_topics, delete_topics,
  create_partitions and metadata, and the kafka-cli topics tests.
- **C14d: configs.** DescribeConfigs, AlterConfigs and IncrementalAlterConfigs. Red, then green:
  the config cases and the kafka-cli config tests.
- **C14e: simulation and gates.** The whole-cluster simulation with T1–T5, B1–B2 and their planted
  bugs, its make target and a fixed seed count in `make check`; the external suites run against
  `manifester`; the allow-lists grown; README, the status table and the not-built list updated.

**Line budget:** `kafka` goes from 1,000 to 3,600. It was planned at 2,600, and raised to 3,300
at C14c (the catalog took 939 lines) and to 3,600 at C14d (configs took 505). The simulation crate is outside the budget, as `kafka/sim` and `pulicat/server-sim` are.
`kafka-gates` stays at 8,000.

**Who builds it:** Opus 5.5 subagents built it, reviewed in the main session. Builds and tests
run on the Air.

## E15. Produce

**Goal:** serve Produce and InitProducerId. A broker batches produce requests from any partition
for up to 250 ms or 8 MiB, writes them as one segment object `wal/{run}/{seq}` to S3, commits it in
one `Submit` (K4), and only then answers the producers. (Changed by E19: the `Submit` is one
multi-counter Append per file, K48.) Idempotent producers are deduplicated in
the same `Submit` (K26).

**Hypothesis:** the segment commit of design.md assigns dense offsets and deduplicates idempotent
batches under crashes, fencing, retries past the dedup window and two brokers writing one
partition. Backpressure at the socket keeps a broker's memory bounded when S3 or pulicat slows
down or brokers are lost.

**Scope:**
- In:
  - InitProducerId with a null `transactional_id`: producer IDs from `pid` in blocks of 1,000
    (K25), epoch 0. A non-null one answers TRANSACTIONAL_ID_AUTHORIZATION_FAILED (K11).
  - Produce v3–11, record batches of magic 2 only (K37). In C15a, compatibility.md's Produce row
    becomes "Serve 3–11" and its Fetch row "Serve 4–17", with a Differences bullet, in one change
    with the advertised table.
  - The segment writer: one open segment per broker; the flush rule (K40); segment numbers
    reserved 64 at a time in `r/{run}`; the S3 PUT; the commit `Submit` and its abort handling
    (design.md, "The segment commit"). Changed by E19: the commit is one Append on `i` with every
    partition's counter in `also` and claims of new producers in `put_if` (K48, K59, D91), so there is no
    entry row per partition and no limit of about 49 partitions per segment.
  - The segment object format (K39).
  - acks 0, 1 and all: all three wait for the commit; acks 0 sends no answer.
  - Validation (K38) and the produce-time topic configs: `max.message.bytes`,
    `message.timestamp.type`, `message.timestamp.before.max.ms`, `message.timestamp.after.max.ms`
    and `message.timestamp.difference.max.ms`.
  - Idempotent producers: the state in the memory of the broker that owns the producer, the sequence
    and epoch checks, taking a producer from another broker, and rebuilding its state from file
    footers (K59, K60).
  - Backpressure (K41).
- Out: Fetch and ListOffsets (E16); `d/{t}/{p}/s`, DeleteRecords, compaction, liveness, GC and
  the orphan sweep (E18). Segments written in E15 stay in S3 until E18's jobs exist.

**Tables and keys:** `cluster` only: `pid`; `r/{run}` (`reserved`); `w/{run}/{seq}` at level 0;
`i` and `i/{seq}` and `d/{t}/{p}/l` (changed by E19: no entries under `d/{t}/{p}/l/` at commit);
`po/{pid}` and `pt/{run}`; and the commit's checks of `f/{run}`, `pt/{run}` and `t/{num}`. S3: `wal/{run}/{seq}`.

**Backpressure (K41):**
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
- Conformance, 10 cases: produce (8) and init_producer_id (2). None needs Fetch: they call only
  CreateTopics, Metadata, InitProducerId and Produce.
- kafka-cli: none (its console tests need a consumer).
- franz-go, librdkafka and kafka-java: each suite runs against `manifester` at C15e, and every
  test that passes joins its allow-list.

**Simulation:** E14's whole-cluster simulation gains an in-memory S3 with faults (a slow PUT, a
failed PUT, a crash between the PUT and the `Submit`) and producer clients, idempotent and not,
that retry across brokers.

| # | invariant |
|---|---|
| O1 | Offsets are dense: each partition's file records (and, after E19, entries) cover 0 to the high watermark with no gap or overlap. |
| O2 | No idempotent batch is stored twice. |
| O3 | Every acknowledged batch is in the committed log, at the offset it was answered with. |
| O4 | No file record or entry points at an object that is missing or does not hold the batch. |
| O5 | The high watermark never falls. |
| O6 | A fenced run's commits all abort. |
| P1 | Producer IDs are unique. |
| P2 | A segment commits at most once. |
| P3 | No entry is committed for a topic after its DeleteTopics answered. |
| R1 | A broker's unflushed bytes never pass its limit by more than one request. |
| R2 | Once faults heal, every produce a broker has read is answered within the request timeout. |

O1–O6 are E12's model invariants, now checked on the broker itself. Each invariant is shown by a
planted bug that its checker catches. One scenario is a stress test known from similar systems:
three brokers under load drop to one, then return; R1 holds throughout, and R2 holds after they return.

**Kill or pivot signals:**
- The `kafka` system passes 7,900 lines (130% of the 3,300 lines E15 is planned to add).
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
- **C15b: the segment writer.** Buffering, flush, reservation, PUT, the multi-counter commit
  (E13b), aborts and acks. Red,
  then green: the produce cases for acks, per-partition errors and a future CreateTime.
- **C15c: idempotent producers.** The state in memory, claims, taking a producer, and rebuilding from
  footers. Red, then green: the five idempotent cases, and a retry through another broker after its
  first broker died, or stalled and woke.
- **C15d: validation, configs and backpressure.** K38, the produce-time configs, the read gate, the
  accept pause and limits from memory, with a measurement on the Air (segments a second, and
  unflushed bytes under load).
- **C15e: simulation and gates.** The simulation with O1–O6, P1–P3, R1–R2 and their planted bugs;
  the external suites; the allow-lists grown; the docs updated.

**Line budget:** `kafka` goes from 3,600 to 6,900 (proposed on 2026-12-17, confirmed on 2026-12-18). The
first estimate was 2,000 lines. Counting the parts again gives about 2,150, and E14 took 1.56 times
its count (3,434 lines written against 2,200 planned), so about 3,300:

| checkpoint | lines planned | E14's nearest | E14 took |
|---|---|---|---|
| C15-0 types | 700 | C14-0 types | 1,058 |
| C15a producer IDs | 150 | C14a roles and the listener | 419 |
| C15b the segment writer | 1,350 | C14c the catalog | 939 |
| C15c idempotent producers | 400 | C14b the registry | 448 |
| C15d validation and backpressure | 500 | C14d configs | 505 |
| C15e simulation and gates, then fixes | 200 | C14e, then fixes | 65 |

`manifester` stays at 600: 424 used, and the S3 settings take about 120. The budgets of E16 to E19
start from this total; their own estimates are not corrected yet.

**Who builds it:** Opus 5.5 subagents, reviewed in the main session. Builds and tests run on the Air.

**Outcome (2026-12-18), merged to `main` as 7ac6d78 on 2026-12-21:**
- The broker serves Produce (served from version 3, listed from 0, as Kafka 4.0 lists it) and
  InitProducerId. The 10 planned conformance cases pass: produce (8) and init_producer_id (2), 40
  of 78 in all.
- The whole-cluster simulation checks O1–O6, P1–P3 and R1–R2 on the real brokers, and three more:
  an idempotent producer's batches are stored in sequence, an OUT_OF_ORDER_SEQUENCE_NUMBER answer
  is true, and no call is answered UNKNOWN_SERVER_ERROR. Each of its 22 checkers catches a planted
  bug. Six scenarios with fixed seeds take the rare paths, among them three loaded brokers that
  drop to one and return.
- The external suites against `manifester`, each test three times in a row: franz-go 127 → 131,
  librdkafka 6 → 8, kafka-java 18 → 30, kafka-cli 8 (none new, as planned). The rest wait for
  Fetch and ListOffsets or groups; each FINDINGS.md says why, test by test.
- Measured on the Air with `tests/kafka-conformance/tests/produce_load.rs` (pulicat in memory, S3
  puts of 20 ms): with a 16 MiB request limit and 64 producers, 38.5 files a second and 323 MB/s
  stored, produce p50 71 ms and p99 85 ms; with 64 MiB and 256 producers, 156 files a second and
  1.3 GB/s, p50 63 ms. The kill signal was 4 files a second. With puts failing for 20 s the broker
  held no more than its limit. A held byte cost about 3.2 bytes of memory at the peak, so the
  default limit is an eighth of the memory, not a quarter.
- Changed from the plan: producer state lives in the memory of the broker that owns the
  producer, and pulicat keeps only who owns it, so a duplicate found in another broker's files
  answers DUPLICATE_SEQUENCE_NUMBER (K59); a file holds at most 2,000 batches (K40, amended and
  confirmed); a Produce answer waits at least 5 s (compatibility.md).
- Found by the external suites: librdkafka writes record batches only to a broker that lists
  Fetch from version 4, so it cannot produce until E16. The message sets of format v0 it sends
  instead showed that the broker read them as v2 batch headers: it took a transactional bit from
  a v0 message's key and answered TRANSACTIONAL_ID_AUTHORIZATION_FAILED, closed the connection on
  a set shorter than a v2 batch header, and logged a bad CRC at ERROR for each. Fixed: a set of
  format 0 or 1 is read by its magic byte and answered INVALID_RECORD for its partition, as 3.9.1
  does, and a bad CRC or snappy block logs at DEBUG. See `tools/compat/librdkafka/FINDINGS.md`.
  Known difference, kept: for up to 2 s after a topic is deleted and created again under the
  same name, a broker may answer a Produce UNKNOWN_TOPIC_OR_PARTITION; the commit's check of the
  topic number stores nothing under the deleted topic, the client sends the batch again and it is
  stored, and a Java client with idempotence off and more than one request in flight may store
  the batches it sends again in another order, as after any error it retries. See
  `tools/compat/kafka-java/FINDINGS.md`.
- Found after the outcome by model checking the commit path (2026-12-20) and fixed: the rebuild of
  a producer's state cut each run's files by time, on the clocks of different brokers, and then
  read them in log order. With clocks 200 ms apart it could keep a file and drop a later one, so
  the producer's next batch was refused OUT_OF_ORDER_SEQUENCE_NUMBER and a retry of its newest
  batch would have been stored again. Now time only picks the first file, every later file of the
  producer's own runs is read, and an earlier owner is dropped only from the old end of the list
  (K59). The simulation could not reach this then: its runs lasted 80 s and the window was 5
  minutes. Since E18 they last 425 s with a window of 110 s; whether a seed meets this case was not
  checked.
- Not built: a produce request is copied three times before it is stored
  (https://github.com/manifesterio/mds-rs/issues/9).
- Lines: `kafka` 6,008 of 6,900, `manifester` 503 of 600 (`tools/loc.sh`).

## E16. Fetch and ListOffsets

**Goal:** consumers read what E15 wrote. Fetch v4–17 (K37) is answered from each partition's high
watermark and recent entries, read Stale, cached and polled (K27, K43), with the bytes from S3
through a per-broker cache of segments (K42). Changed by E19: data not yet split is found in the
`i/` records a broker follows and keeps in memory (K49); entries exist only after a split. ListOffsets v0–9 reads Linearizable (K27).

**Hypothesis:** the entries keyed by end offset, a Stale poller and a cache of immutable segments
serve every Fetch and ListOffsets rule of Kafka 3.9.1 that the conformance suite checks, with
latency of one flush plus one poll, and with no read that could show an offset that was never
committed.

**Scope:**
- In:
  - Fetch v4–17: the file records in memory are tried first (K49). Otherwise entries are scanned
    from `d/{t}/{p}/l/{X+1}` (changed by E19: when none is found, the `i/` records give the file and
    byte range, K49). A slice's base offset comes from `i` read with the counters (K63). Topics
    named by ID come from the 2 s cache Produce uses; those named by name are read Linearizable,
    once per request (K55 as amended). A partition whose file GET fails or takes 5 s answers
    KAFKA_STORAGE_ERROR (K42 as amended). Each batch's base offset written into its header, outside
    the CRC; a fetch at an offset inside a batch returns the whole batch; KIP-74 (only the first
    non-empty partition may pass `max_bytes`); `max_wait` and `min_bytes`; OFFSET_OUT_OF_RANGE
    outside [log start, high watermark]; topic IDs from v13.
  - Fetch sessions (KIP-227) are not kept: the answer always carries session 0, so clients send
    full fetches. `read_committed` reads like `read_uncommitted`, since there are no transactions.
  - The read path: the segment LRU (K42), range GETs for files above level 0, the high
    watermark poller (K43), and the follower of `i/` (a Scan from the last sequence seen, from the
    first record on a new broker; the planner's watermark is read from E19 on, K49). An offset past
    the cached high watermark is read again, Linearizable, before OFFSET_OUT_OF_RANGE (K27).
  - ListOffsets v0–9: EARLIEST from `d/{t}/{p}/s` (0 while it is missing; E18 writes it), LATEST
    from `d/{t}/{p}/l`; by timestamp, scan entries from `s` for the first with `max_ts_ms ≥ T`,
    then read that range from S3 for the exact offset; MAX_TIMESTAMP and the v8–9 special values
    as Kafka 3.9.1 answers them.
  - Fetch backpressure (K44).
- Out: DeleteRecords and retention (E18); consumer groups (E17).

**Tables and keys:** reads only, from `cluster`: `d/{t}/{p}/l` and its entries, `i` and `i/`
(changed by E19), `d/{t}/{p}/s`, `t/{num}`, `ti/{topic_id}`. S3: GETs of `wal/{run}/{seq}`.

**Allow-list tests it turns on:**
- Conformance, 7 cases: fetch (4) and list_offsets (3), plus any produce case that E15 moved here
  because it needs Fetch.
- kafka-cli: none (its console consumers use `--group`; E17).
- franz-go, librdkafka and kafka-java: each suite runs against `manifester` at C16e, and every
  test that passes joins its allow-list.

**Simulation:** E15's simulation gains consumers that fetch by assigned partition and list offsets,
and faults: a slow or failed GET, a replica behind the others, cache eviction, and a broker crash.

| # | invariant |
|---|---|
| F1 | Every acknowledged record can be fetched at its offset, byte for byte. |
| F2 | A fetch never returns an offset at or past the high watermark, never skips or reorders, and every returned batch has the right base offset and a valid CRC. |
| F3 | ListOffsets LATEST never falls, and covers every produce acknowledged before the call. |
| F4 | The cache never serves bytes of another object. |
| F5 | A waiting fetch answers within `max_wait` plus one poll, and gets new data within one poll plus one flush. |
| R3 | A broker's in-flight fetch bytes never pass their limit by more than one response. |

Each invariant is shown by a planted bug that its checker catches.

**Kill or pivot signals:**
- The `kafka` system passes 10,530 lines (130% of 8,100).
- A fetch case passes on Kafka 3.9.1 but cannot pass here without changing a K-decision.
- Consumer latency on the Air passes one flush plus one poll by more than 100 ms at the median.
- Any K- or D-decision would have to change.

**Checkpoints:** each ends with `make check` and `make check-all` on the Air.
- **C16-0: types.** The read path, the segment cache, the poller, the Fetch and ListOffsets
  handlers' signatures, and the answer when S3 fails (the Kafka 3.9.1 error per partition).
  Proposed, then wait for approval.
- **C16a: Fetch.** The entry scan, GETs, base offsets, KIP-74, `max_wait`. Red, then green: the
  fetch cases.
- **C16b: the poller and the cache.** K42, K43.
- **C16c: ListOffsets.** Red, then green: the list_offsets cases.
- **C16d: fetch backpressure.** K44, with a measurement on the Air (latency, GETs a second, and
  in-flight bytes under load).
- **C16e: simulation and gates.** The simulation with F1–F5, R3 and their planted bugs; the
  external suites; the allow-lists grown; the docs updated.

**Line budget:** `kafka` goes from 6,900 to 8,100, about 1,200 lines added: fetch handler 400, read
path and cache 350, ListOffsets 200, poller 150, backpressure 50, other 50.

**Who builds it:** Sonnet for new code, Opus for refactors, Haiku for mechanical work. Builds and
tests run on the Air.

**Outcome (2026-12-22), merged to `main` as 2012968 on 2026-12-23:**
- The broker serves Fetch (versions 4 to 17) and ListOffsets (0 to 9). 19 fetch and list_offsets
  conformance cases pass, fetch (6) and list_offsets (13), 59 of 90 in all.
- The whole-cluster simulation gains consumers that fetch by topic name and by topic ID and list
  offsets, and faults: slow, failed, hung and refused GETs, a pulicat replica that answers 0.3 to
  3 s behind, and a 64 KiB file cache. It checks F1–F5 and R3 with 10 new checkers, each catching
  a planted bug. 1,000 seeds are clean and 141 tests pass. Over the 1,000 seeds: 259,222 cache
  hits and 692,298 GETs, 6,816 storage errors after a failed GET, 10,052 OFFSET_OUT_OF_RANGE
  answers, 27,976 fetches woken by a commit and 187,622 through another broker. Not planted: an
  entry that begins past the offset asked, because no broker reads entries before the split
  exists.
- Measured on the Air with `tests/kafka-conformance/tests/fetch_load.rs`, 3 runs each, with the
  machine under other load: from the produce answer to the fetch answer, p50 24 ms and p99 56 ms
  through the same broker, 48 ms and 75 ms through another; from the send, a median of about 305
  and 329 ms, against the bar of 400 ms (one flush plus one poll plus 100 ms). Another broker
  makes 1 GET per file. With a 16 MiB limit and readers that stop reading, the broker held 16.0
  MiB and never more; the readers that kept reading waited 39 ms at the median and 9.7 s at the
  99th percentile (K44).
- The external suites against `manifester`, each test three times in a row: franz-go 131 → 142,
  librdkafka 8 → 37, kafka-java 30 → 43, kafka-cli 8 (none new, as planned: its console consumers
  use `--group`). The rest wait for groups, except four: franz-go's `TestClient_Produce` (too
  slow, as in E15), librdkafka's `0081_admin` (ACLs), and kafka-java's `testBatchSizeZero` and
  `testClose` (E15's known difference). librdkafka now writes record batches, since Fetch is
  listed from version 4, so the open point of E15 is closed. Each FINDINGS.md says why, test by
  test.
- Found by the suites: librdkafka's `0011_produce_batch` produces records with no key to a topic
  with `cleanup.policy=compact`, which 3.9.1 refuses with INVALID_RECORD; the broker stores them,
  because compaction is not built (K13). Documented in compatibility.md, Table 3. kafka-cli's
  `broker_api_versions` expects `Fetch(1): 0 to 17` and gets 4 to 17 (K37), so it cannot pass as
  written.
- Found by the simulation: a Fetch with `max_wait_ms` 0 for a partition that no fetch on the
  broker asked about for over a second was answered from an end that could be seconds old, where
  Kafka 3.9.1 answers every fetch from the current end. Fixed: an end held for over a second is
  read again before the fetch is answered (K43), and the simulation judges fetches that do not wait.
- Found by model checking and fixed: batches that claim 2^31 - 1 records wrapped a file's record
  count, so other producers were answered offsets past the end (a file now closes first, K40); a
  file that hangs cost a fetch 5 s per partition it held (the partitions are now read at once, K42);
  a fetch waited its whole `max_wait_ms` when `min_bytes` were there but whole batches under the
  limits came to less, or `min_bytes` passed `max_bytes` (now counted as Kafka 3.9.1 counts them);
  and for up to 2 s after a topic was deleted and created again, a fetch by name through another
  broker could return the deleted topic's records as the new one's (Fetch by name now reads the
  catalog, K55).
- Settled against Kafka 3.9.1:
  - ListOffsets with a special timestamp that the version does not have (-3 below version 7, -4
    below 8, -5 below 9), for a topic that does not exist, answers UNSUPPORTED_VERSION, at version
    0 too: the timestamp is checked before the topic. The broker answered
    UNKNOWN_TOPIC_OR_PARTITION, because it looked the topic up first. Fixed: it checks the
    timestamp first, after a partition asked twice, and the case
    `list_offsets::an_unsupported_timestamp_on_an_unknown_topic_answers_unsupported_version` is on
    `manifester.allow`.
  - ListOffsets -3 on a gzip batch of records at T-5000, T-1000 and T-1000 followed by a batch of
    one record at T-1000 answers offset 1, the first record that has the largest timestamp, at
    versions 7 and 9. The broker answers the same; the case
    `list_offsets::the_largest_timestamp_in_a_compressed_batch_is_at_its_first_record_that_has_it`
    is on the allow-list.
  - A partition with nothing to return: Kafka 3.9.1 and the broker both write an empty record set
    on the wire, length 0 at version 4 and compact length 1 at version 12, read with a raw Fetch
    on an empty topic. No null record set reaches a client, and the clients take the empty one:
    librdkafka's `0012_produce_consume` and `0034_offset_reset` count the end-of-partition events
    such answers raise, and franz-go's and kafka-java's consumer tests on the allow-lists poll
    their partitions after reading everything.
- Changed from the plan: a slice's base offset comes from `i` read with the counters (K63); a fetch
  looks in the file records in memory before the entries (K49); Fetch by topic ID uses the topic
  cache Produce uses, kept 2 s, and Fetch by name reads the catalog once per request (K55); a
  partition whose file GET fails or takes 5 s answers KAFKA_STORAGE_ERROR (K42); the cache is the
  `foyer-memory` crate, in memory only, a quarter of the memory by default (K42); the fetch limit is
  an eighth of the memory (K44); ListOffsets answers leader epoch 0, as 3.9.1 does
  (compatibility.md).
- Known until the split exists: a broker keeps every file record in memory (K49), and a
  ListOffsets lookup by time reads the partition from its start.
- Lines: `kafka` 7,516 of 8,100, `manifester` 516 of 600 (`tools/loc.sh`).

## E17. Consumer groups

**Goal:** serve the classic group protocol exactly as [groups.md](groups.md) describes it:
JoinGroup, SyncGroup, Heartbeat, LeaveGroup, OffsetCommit, OffsetFetch, OffsetDelete,
DescribeGroups, ListGroups and DeleteGroups, on the `groups` virtual table, with FindCoordinator's
owner from E14.

**Hypothesis:** a group owner that runs the protocol in memory (K32), fenced by `ge/{n}`, matches
Kafka 3.9.1's classic coordinator in every state, timer and error of groups.md, survives owner
failover with no rebalance, and writes to pulicat only when a rebalance completes, a group turns
Empty, a static member is replaced, or offsets change.

**Scope:**
- In:
  - The `groups` virtual table: its own pulicat server and port (K6, K19), and the broker's client
    for it.
  - The table layer: NEW-GROUP, LOAD, the `ge/{n}` fence, the writes of groups.md 2.4 with their
    bounds of 99 ops and about 300 KiB, and retries with the same `txn_id` when the outcome is
    unknown (2.5).
  - The group state machine (K45): states, transitions T1–T31, the timers IJ, DJ, DS, SESS, NEW and
    PEND, static members, and the deterministic picks (D7).
  - The requests of groups.md section 3, with their checks in Kafka's order, and OffsetCommit and
    OffsetFetch v1–9 (v0 answers UNSUPPORTED_VERSION, K36).
  - Loading and unloading on ownership changes (2.6).
  - Group retention every 10 minutes (K35) and the job that clears a deleted group's keys (`gd/`).
- Out: KIP-848 groups, share groups and transactions (TxnOffsetCommit).

**Tables and keys:** `groups`: `groups`, `gn/{name}`, `g/{n}`, `ge/{n}`, `gm/{n}/{gen}/{member}`,
`go/{n}/{t}/{p}` (with `expire_ms`) and `gd/{n}`. From `cluster` it reads `b/` (owners) and `t/`
(topics).

**Allow-list tests it turns on:**
- Conformance, 27 cases: join_group (4), sync_group (3), heartbeat (2), leave_group (2),
  rebalance (3), offset_commit (3), offset_fetch (2), offset_delete (2), describe_groups (2),
  list_groups (1), delete_groups (3).
- kafka-cli, 7 tests: console_roundtrip_keyed, console_consumer_partitioned_keys,
  console_consumer_group_resumes, groups_list_describe, groups_delete, groups_delete_offsets,
  groups_reset_offsets.
- franz-go, librdkafka and kafka-java: each suite runs against `manifester` at C17e, and every
  test that passes joins its allow-list.
- Waiting for E18: api_versions::ranges_equal_the_apis_table and kafka-cli broker_api_versions,
  which need DeleteRecords, the last API, to be advertised. (E18 found that they also expect Fetch
  from version 0, so they stay off the lists: K76.)

**Simulation:** E16's simulation gains a second pulicat server for `groups` and consumers built on
the conformance suite's client, with a range assignor and cooperative-sticky's two rounds. Faults:
the owner crashing, or ownership moving when a broker joins; a `Submit` with no answer; pulicat
unavailable; a consumer crashing; a static member restarting; network delay.
- Invariants: I1–I19 of groups.md, each shown by a planted bug that its checker catches.
- Scenarios: the walk-throughs (a)–(j) of groups.md, each run as a simulation scenario, and the
  three cases that still fail on nisshi: concurrent rebalances, a member past
  `max.poll.interval.ms`, and an offset commit during a rebalance.

**Kill or pivot signals:**
- The `kafka` system passes 13,520 lines (130% of 10,400).
- A group case passes on Kafka 3.9.1 but cannot pass here without changing a K-decision.
- A behaviour of Kafka 3.9.1's coordinator that groups.md does not describe, which the
  conformance suite or an external suite depends on.
- Any K- or D-decision would have to change.

**Checkpoints:** each ends with `make check` and `make check-all` on the Air.
- **C17-0: types.** The `groups` table wiring, its keys and prost values, the state machine's
  events, actions and timers, the handlers' signatures, and the simulation's consumers. Proposed,
  then wait for approval.
- **C17a: the table layer and the fence.** NEW-GROUP, LOAD, `ge/`, the write bounds and retries.
  Red, then green: unit tests from groups.md 2.4–2.6.
- **C17b: the state machine.** T1–T31 and the timers as table-driven tests from groups.md 2.2–2.3,
  red, then green; then JoinGroup, SyncGroup, Heartbeat, LeaveGroup and static members. Red, then
  green: join_group, sync_group, heartbeat, leave_group and rebalance. DescribeGroups is built
  here too, moved from C17c on 2026-12-23: every one of those cases calls it.
- **C17c: offsets and the rest.** OffsetCommit, OffsetFetch, OffsetDelete, ListGroups,
  DeleteGroups, group retention and the `gd/` job. Red, then green: the remaining group cases and
  the seven kafka-cli tests.
- **C17d: the simulation.** I1–I19 with their planted bugs, and the scenarios.
- **C17e: gates.** The external suites; the allow-lists grown; the docs updated.

**Line budget:** `kafka` goes from 8,100 to 10,400, about 2,300 lines added: state machine and timers
900, request handlers 600, table layer and fence 350, offsets 250, retention and the `gd/` job 200.
Raised to 11,800 on 2026-12-23: the state machine took 1,408 lines, not 900 (31 transitions,
static members, and six kinds of write with their failure paths), and the task that drives a
group was not in the estimate. The signal of 13,520 lines stays.

**Who builds it:** Sonnet for new code, Opus for refactors, Haiku for mechanical work. Builds and
tests run on the Air.

**Outcome (2026-12-23), merged to `main` as 37f2304 on 2026-12-24:**
- The broker serves the ten requests of the classic group protocol. 28 group conformance cases
  pass, the 27 planned and one added for DescribeGroups' authorized operations: 87 of 91 in all.
- A group is a state machine free of I/O (K45), driven by one task on its owner. The task writes
  one transaction at a time; offset commits that wait behind a write share the next one (K32).
- The whole-cluster simulation gains the `groups` table on its own replicas, with its own link
  faults, and one or two groups a seed of two to four members, with a range assignor and
  cooperative-sticky's two rounds; members crash, hang, leave and restart as static members, and
  owners crash while a group is Stable or in the middle of a rebalance. 24 new checkers cover
  I1–I19, each shown on hand-made histories. 19 of them also catch a bug planted in the proxy or
  in a broker's settings. The other five judge only what an owner answers its members (I3, I4,
  I11, I13, and what answers show of I5 and I6), which nothing outside the broker can make wrong.
  15 scenarios with fixed seeds run the walk-throughs and the three cases that fail on nisshi.
  1,000 seeds are clean and 254 tests pass; no fault of the broker showed. Over the 1,000 seeds:
  105,190 transactions with offsets, 7,567 generations stored (4,858 with two members or more),
  4,861 groups loaded by a second broker, 1,127 changes of owner with no rebalance, 690
  transactions refused at the fence, 3,326 members removed when their session ended and 436 at
  the rebalance timeout, 218 static members replaced, and 8,086 groups and 20,669 offsets
  deleted by retention. Not run as scenarios: the frozen owner whose late commit is refused at
  the fence (walk-through (g), row 7) and one row of (j); the random seeds reach the first.
- The external suites against `manifester`, each new test three times in a row: franz-go 142 →
  145 of 147, librdkafka 37 → 75 of 77, kafka-java 43 → 113 of 117, kafka-cli 8 → 15 of 17, with
  all seven of its group tests. Each FINDINGS.md says why the others fail, test by test: three
  expect `__consumer_offsets` (K14), one ACLs, one compaction (K13), one DeleteRecords, one Fetch
  listed from version 0 (K37), two are E15's known difference, and one is too slow.
- Found by the suites:
  - kafka-java's `testCloseDuringRebalance` gives a new group's first rebalance 2 s. The broker
    waited Kafka's default of 3 s and had no setting; the reference runs with 0. Added:
    `MDS_GROUP_INITIAL_REBALANCE_DELAY_MS`, 3000 by default. With 0 the test passes.
  - A broker started over ssh on macOS may open 256 files. franz-go's `TestGroupETL` needs 335,
    and the broker then refused connections until clients closed theirs. With a higher limit the
    test passes; the README says to raise it.
- Found in review, before any test showed it, and fixed:
  - Loading read the group and then wrote the fence, as groups.md said, so a write of the old
    owner between the two was missed. Loading now writes the fence first (groups.md 2.4).
  - A request that reached a group's task as the task was forgetting the group was answered
    NOT_COORDINATOR. The task now loads the group again when requests still wait.
- Found by model checking (three TLA+ models of the fence, the group's task and the state
  machine, then a failing test for each) and fixed:
  - A static member that restarted twice, the first restart's write failing while the second
    waited, was stored under two member ids, and the next owner could answer the live consumer
    FENCED_INSTANCE_ID. A STATIC-WRITE now deletes every id the member may be stored under.
  - A member whose waiting SyncGroup was answered with an error had no session timer, so a dead
    member stayed, and a lone static one held its group in PreparingRebalance for good. The
    session now restarts whenever a SyncGroup is answered, as in 3.9.1.
  - After a failed EMPTY-WRITE the next retention pass dropped the group from memory, and its
    last generation came back with its departed members. The group now knows the table is
    behind: it is not dropped, and each pass asks for the write again.
  - A group whose first write failed was never forgotten. It is now, when nothing of it is
    stored.
  No fault was found in the fence. Open as issues 14 to 17: a replaced owner can answer
  DeleteGroups NONE for a group that was made again; a load that meets a delete and a
  re-creation reports the table corrupt; and two points that no test reproduced, a request that
  waits for a reload past 5 s and a SyncGroup that arrives after the write timer fired.
- Settled against Kafka 3.9.1: DescribeGroups asked for authorized operations answers 328
  (READ, DELETE and DESCRIBE), with an authorizer and without, for a group that exists and for
  one that does not; not asked, it answers the smallest 32-bit integer. The broker answers the
  same; the case
  `describe_groups::authorized_operations_are_read_delete_and_describe_when_asked` is on
  `manifester.allow`.
- Changed from the plan:
  - DescribeGroups was built with the membership requests, since their cases call it.
  - A member id holds at most the first 200 bytes of the client or instance id (K34).
  - The retention pass has one path, through each group's task: it loads a group the broker
    does not hold, 32 at a time, and drops groups at rest again (K35).
  - A request for a group that is loading waits for the load, up to 5 s (groups.md, D12). A
    JoinGroup or SyncGroup that another request of the same member replaces is answered
    REBALANCE_IN_PROGRESS (D11).
  - The member keys of other generations are deleted in the transaction that writes a
    generation, when they fit.
  - The simulation's members have their own loop; they are not built on the conformance suite's
    client.
- Known: the retention pass writes the fence of each idle group it loads, every pass.
- Lines: `kafka` 11,683 of 11,800, `manifester` 540 of 600 (`tools/loc.sh`). The budget was
  raised from 10,400: see above.

## E18. Retention, DeleteRecords and the background jobs

**Goal:** the log stays bounded by retention, and S3 keeps no object that nothing points at. Every
job runs on its rendezvous owner (K30), gives way to produce and fetch (K46), and runs on intervals
that are broker settings (K47, K73). DeleteRecords, the last API, is served, so every Serve row of
compatibility.md is advertised. Compaction is E19.

**Hypothesis:** one loop per broker, with owners placed by rendezvous hashing, every write
version-checked and no LIST of S3, bounds the log as Kafka 3.9.1's retention and DeleteRecords do,
except that `retention.ms` counts from the commit time (K66), and leaves no object behind after
crashes, ownership changes and failed DELETEs.

**Scope:**
- In:
  - DeleteRecords v0–2: `TransactGet[i, d/{t}/{p}/l, d/{t}/{p}/s]` (Linearizable), then
    `Submit[Check t/{t} exists, Put d/{t}/{p}/s = o @v]`, then the read again, for at most 5 rounds
    (K71). Offset -1 means the end. An offset below the start writes nothing. The answer is the log
    start. OFFSET_OUT_OF_RANGE past the high watermark; POLICY_VIOLATION on a topic that is only
    compacted (K72). The broker that answers holds the new start at once (K71).
  - The loop (K73): one per run, every 5 min, these steps in order: retention and trim, topic
    deletes, the queue of the broker's own dead files, then for each fenced run it owns the queue,
    the sweep and the cleanup.
  - Retention and trim (K64 to K66), on one broker. It brings its file records up to date, reads
    `topics` and `t/`, and reads `i`, `l` and `s` of every partition, Linearizable, 49 partitions a
    call. It moves `s` past the slices that `retention.ms` and `retention.bytes` let go, up to 50
    partitions a `Submit`, which also checks that each topic still exists. Then it queues every file
    below the trim point in `gc/{run}/{due}/{seq}` and deletes its `i/` record, 50 files a `Submit`.
  - Trimmed records on the other brokers (K65): a broker starts at the first file record that
    exists, and drops trimmed records from memory in each pass.
  - The topic-delete job (K22, K70): one GC delay after the delete, clear `d/{num}/`, then
    `td/{num}`.
  - Collecting dead files (K67): the file's own run, or for a fenced run its rendezvous owner,
    deletes each object once 10 min have passed since the trim, 8 at once, then its `gc/` and `w/`
    keys. A live run also queues each file it uploaded and will not commit.
  - The orphan sweep and the cleanup of a fenced run (K68), 1 h after the fence: S3 DELETE of every
    reserved number with no `w/` record. Once `w/{run}/` and `gc/{run}/` are empty, the `po/`
    records of its producers go, then `r/{run}` and `pt/{run}`. `f/{run}` stays.
  - `po/` records of producers idle for 24 hours (K69).
  - Produce answers the log start the broker holds in memory (K71).
  - Job backpressure (K46): before each batch the loop waits until the produce and fetch gates are
    open at the same time. Reads do not wait. Its calls to pulicat wait for the client slots (K75).
  - The settings `MDS_RETENTION_INTERVAL_MS`, `MDS_GC_DELAY_MS`, `MDS_ORPHAN_SWEEP_DELAY_MS`,
    `MDS_GROUP_RETENTION_INTERVAL_MS` (K73) and `MDS_PRODUCER_HISTORY_MS` (K74).
  - Advertising every Serve row: `V1::Planned` is removed from the advertised table (K76).
  - A local compose file (works with `docker compose` and `podman compose`) that starts, on one
    machine, one `manifester` broker role, the pulicat server role on a DynamoDB Local backend, and
    SeaweedFS 4.56 as the S3 endpoint (never MinIO); and an OpenMessaging Benchmark smoke run
    against it (K77). E18 is the first experiment where every API such a run needs exists: topic
    create and delete, produce, fetch and consumer groups. `deploy/Containerfile`, which nobody had
    built before, uses Rust 1.98 on Debian bookworm.
- Out: compaction and windows (E19); a waiting fetch on a deleted topic (issue 11); the commit-path
  model `mds-kafka-sim`, which does not change.

**Owners (K30):** a broker computes every owner from its cached `b/`: the live broker with the
highest hash(job ID, node ID). The job ID is "planner" for retention and trim, the topic number for
topic delete, and the run number for a fenced run's queue, sweep and cleanup. A live run collects
its own files. There are no claim keys. Two owners at once during a membership change are harmless,
because every job write is version-checked or safe to repeat, and so is an S3 DELETE by name.

**Tables and keys:** `cluster`:
- New: `gc/{run}/{due}/{seq}`, with `due` in 20 digits.
- Written for the first time: `d/{t}/{p}/s`.
- New fields: `created_ms` in `i/{seq}`; `collected` and `swept_ms` in `r/{run}`.
- Deleted for the first time: `i/{seq}`, `w/{run}/{seq}`, `r/{run}`, `pt/{run}`, `po/{pid}`,
  `td/{num}` and the keys under `d/{num}/`.

S3: DELETE of `wal/{run}/{seq}`.

**Allow-list tests it turns on:**
- Conformance, 3 cases: delete_records (3).
- kafka-cli, 1 test: delete_records.
- franz-go, librdkafka and kafka-java: none. Each suite ran against `manifester` at C18e, and the
  names outside its allow-list fail for reasons that E18 does not change (see the outcome).
- Not turned on: api_versions::ranges_equal_the_apis_table and kafka-cli broker_api_versions. Both
  expect Fetch from version 0, and the broker lists it from version 4 (K37, K76).

**Simulation:** E17's simulation gains the jobs with short settings (K73, K74): a pass every 5 s,
and a GC delay, an orphan sweep delay and a producer history of 110 s. One more client creates a
topic with a short `retention.ms` and one with a small `retention.bytes`, and calls DeleteRecords on
the topics of every client, and from 70 s on only on its own. The clients stop at 100 s, and this
one then deletes every record. A quiet part follows until 425 s, in which only its producer goes on,
slowly. At 275 s, when the faults of the jobs are over, it deletes every record once more. Each
topic of the clients and the groups has a consumer of its own from the heal at 40 s until the quiet
part. The S3 in memory gains a DELETE that can be refused, late, unanswered or hung, and a log of
the deletes with their times.

The jobs get four faults, each on its own random stream. The other faults end with the heal at 40 s.
These come later, because the first objects are deleted at 113 to 144 s:
- S3 refuses, delays, does without an answer or never answers some DELETEs of one broker (planned in
  50% of the seeds, from 145 to 195 s on, over by 240 s).
- A broker crashes between a DELETE and the `Submit` that follows it (35%, from 145 to 195 s on).
- A broker is replaced in the middle of a pass, and its `Submit` reaches pulicat only after another
  broker did that work (35%, from 145 to 195 s on). This fault and the one before it wait for what a
  job does next, and are given up at 245 s.
- One producer closes the produce gate or the fetch gate of every broker for 4 s, every 8 to 11 s
  (every seed, from 101 to 106 s on).

Four older checkers learn what can go away: `out_of_range_answers_are_true`,
`groups_commit_only_what_they_read` and `acknowledged_records_are_fetched` allow for the start of
the log, and `offsets_are_dense` for the clearing of a deleted topic.
`produces_are_answered_after_the_heal` skips the produce calls to a broker whose run a fault of the
jobs ended, until that broker has settled again.

| # | invariant |
|---|---|
| G1 | An object is deleted only when its `gc/` entry is due, or by the sweep of a fenced run, and no file record points at it then. |
| G2 | No leaks: once the jobs have run with no new writes, every object is named by a file record, queued in `gc/`, or still being written by a live run. |
| G3 | The log start never moves back, and retention moves it only past slices that `retention.ms` or `retention.bytes` lets go, stopping at the first that stays. |
| G4 | After DeleteRecords answers o, a fetch below o answers OFFSET_OUT_OF_RANGE at once on the broker that answered, and on the others once the bounds they hold are 1 s old and read again (K71). ListOffsets EARLIEST answers at least o. |
| G7 | A topic delete completes: no `d/{num}/` key and no `td/{num}` remain. |
| R4 | No new job batch starts while the produce or fetch gate is closed. |

Each invariant is shown by a bug, planted outside the broker, that its checker catches. (G5, G6 and
G8 come with compaction in E19.)

How the checkers of `tests/cluster-sim` read them. "Two passes" are two retention intervals, counted
from the end of the last fault of the jobs when that is later.

- G1, `objects_are_deleted_only_when_dead`: each DELETE is judged against the commits sent before
  it. No file record names the file. Either the file was queued and is due by the sender's clock, or
  it was never committed and its run was fenced at least the orphan sweep delay ago.
- G2, `no_object_is_leaked`: it judges the objects that S3 holds when the seed ends. An object that
  no record names and no queue holds may stay while its live run can still commit it. One that a
  fenced run never committed may stay until the orphan sweep delay and two passes after the fence.
- G3, `log_starts_move_only_as_allowed`: a DeleteRecords that was under way asked for the move, or
  the move passes only slices that the topic's limits let go. No start passes the end.
- G4, `deleted_records_stay_deleted`: another broker may go by its old bounds for 2 s after the
  answer, and longer when a call of it to pulicat met a fault or a replica that was behind.
- G7, `topic_deletes_complete`: the GC delay and two passes after the delete no key of the topic is
  left, and none is written again. The keys are its record, its name, its ID, the mark of its delete
  and the counters of its partitions.
- R4, `jobs_wait_for_open_gates`: a gate counts as closed while the bytes it holds reach its limit.
  No DELETEs start then, and at most 8 start at once. A `Submit` may come up to 1 s after a gate
  closed (20 s until 20 s after the heal), because it waits for its turn at pulicat after the loop
  looked at the gates. A `Submit` that only moves log starts is not judged, because DeleteRecords
  sends the same.

**Limits until E19:**
- Memory: a broker holds about 80 bytes per slice per file until the record is trimmed. At 288
  partitions and 24 files a second that is tens of GB per day of retention (calculated, not
  measured). E18 is right at small scale only. The benchmark needs E19.
- S3: one partition with long or infinite retention keeps every later file, so the bytes are bounded
  by the longest retention among the partitions that share files (K65).

**Kill or pivot signals:**
- The `kafka` system passes 14,950 lines.
- A retention or DeleteRecords case passes on Kafka 3.9.1 but cannot pass here without changing a
  K-decision.
- A leak (G2) that cannot be closed without listing S3.
- Any K- or D-decision would have to change.

**Checkpoints:** each ends with `make check`. GitHub Actions run `make check-all` on every push.
- **Docs.** The decisions K64 to K78 and this section.
- **C18-0: types.** The keys and values, the calls that trim the records in memory, the retention
  functions in core, a general owner function, the loop, `Files::delete`, `ReadGate::closed`, the
  settings, the DeleteRecords handler, and the simulation's new types. Proposed, then wait for
  approval.
- **C18a: DeleteRecords and retention, and every API advertised.** Retention moves `s`. Red, then
  green: the delete_records cases and kafka-cli delete_records.
- **C18b: the topic-delete job.**
- **C18c: trim, the queue, collecting, the sweep and cleanup.** With the `po/` cleanup, and the
  number where the rebuild of a producer's state stops (K67).
- **C18d: job backpressure and settings.** K46 and K73 to K75, with a measurement of the jobs under
  produce load.
- **C18e: simulation and gates.** The simulation with G1–G4, G7, R4 and their planted bugs; the
  external suites; the docs updated; the compose file and the OpenMessaging Benchmark smoke run,
  with its results in the outcome below.

**Line budget:** `kafka` goes from 11,800 to 13,400 (K78), about 1,500 lines added to the 11,741 it
had: storage 570, core 170, server 780.

**Who builds it:** Sonnet for new code, Opus for refactors, Haiku for mechanical work.

**Outcome (2026-12-30), on `exp/E18-jobs` and not on `main` yet:**
- The broker serves DeleteRecords (versions 0 to 2), and with it every Serve row of compatibility.md
  is advertised. 3 conformance cases and 1 kafka-cli test joined the allow-lists, 90 of 91 and 16 of
  17 in all. Retention moves the log starts, and the background jobs delete what nothing points at
  any more; [design.md](design.md#background-jobs) lists them with their known limits. The lines
  dated 2026-12-30 in decisions.md say where the code differs from a decision's words.
- The jobs' cost to a producer, measured on the build VM: one producer sent 50,000 records of 1 KiB
  a second, in three runs of about 3 minutes with the jobs idle and three with a pass every second.
  The runs show no cost. With three runs a side, a cost below about 10 ms of mean latency would not
  show. The gates never closed in them. So the waits for the gates are shown by tests on paused time
  and by the simulation, not by this measurement.
- The whole-cluster simulation has 62 checkers, 6 of them new. Each new one catches its planted bug
  within 48 seeds. 600 seeds are clean, no fault of the broker showed, and no broker code changed.
  Over the 600 seeds, S3 refused, delayed, lost or hung DELETEs of one broker in at least 281, a
  broker crashed between a DELETE and its `Submit` in 200, and in 193 the `Submit` of a replaced
  broker arrived after its new owner's: 164 of those were applied and 29 aborted, and no checker saw
  harm.
- Ten copies of the broker, each broken in one way in its jobs or its gates, are each caught by at
  least 6 of the 16 seeds of `make check`.
- At C18e the external suites ran against the finished broker. Every name on an allow-list passes,
  and no list changed: franz-go 145 of 147, librdkafka 75 of 77, kafka-java 113 of 117 and kafka-cli
  16 of 17. With the default settings the jobs delete almost nothing while a suite runs.
  So franz-go and kafka-java also ran with a pass every 5 s and a GC delay of 30 s, and every listed
  name passed while S3 took 182 and 641 DELETEs. DeleteRecords also works with librdkafka and the
  Java client: the DeleteRecords part of `0081_admin` passed on its own, and so did four Java tests
  with one line of their set-up changed. These are on no list, because they do not pass as written.
  Each FINDINGS.md has the runs.
- `deploy/compose.yaml` starts the whole system, and `tools/benchmark-smoke.sh` runs the
  OpenMessaging Benchmark against it (K77). Both ran on the build VM (Linux) with podman-compose and
  once with Docker's compose, and not on macOS. Three runs of 3 measured minutes at 2,000 records of
  1 KiB a second, each on empty stores:

  | | run 1 | run 2 | run 3 |
  |---|---|---|---|
  | written, records a second | 2,002.6 | 2,003.4 | 2,002.2 |
  | read, records a second | 2,002.6 | 2,003.5 | 2,002.2 |
  | failed writes | 0 | 0 | 0 |
  | write, mean ms | 393.0 | 396.4 | 393.0 |
  | write, p99 ms | 522.7 | 531.7 | 522.6 |
  | write to read, mean ms | 435.5 | 436.7 | 432.0 |
  | write to read, p99 ms | 736 | 678 | 662 |

  The VM's CPU was 97% idle, and no higher rate was tried, so these runs do not say how much the
  system can carry. The write latency is mostly waiting. A file is gathered for 250 ms before it is
  stored and committed, and a producer with `linger.ms=1` uses up its 5 requests in flight at the
  start of a file, so its later records wait for the next one. With `linger.ms` at 60 and nothing
  else changed, the mean was 174 ms, in two pairs of one-minute runs.
- Changed from the plan: the faults of the jobs come after the heal and not among the other faults,
  the gates are closed by a producer as a fourth fault, and no name joined the lists of franz-go,
  librdkafka and kafka-java.
- Known gaps of the new checkers:
  - A gate that is closed because a request waits for the last of its room is not seen as closed.
  - No checker judges the deletes of `w/`, `po/` and `pt/` records, and no seed lasts the 24 hours
    after which a run forgets an idle producer.
- Found by model checking (specular-lite) on 2026-12-30: two bugs were reproduced, and both stay as
  known limits. The tests ran the broker's own code against a fake pulicat and an S3 in memory, on
  simulated time. Nothing ran against a real pulicat or a real S3. The investigation's models, logs
  and tests are not in the repository.
  - A commit can apply a second time once its file was collected, because collecting deletes the `w/`
    record that refused a late copy (K67, issue #61). The log then gains offsets whose object is
    gone. It needs one copy to be held for longer than the GC delay while the run's heartbeats go on.
    In a separate test, pulicat's server code in its own simulation held a copy for 11 minutes and
    then stored it.
  - Slow clients of the planner stop retention and the deletes from S3 in the whole cluster, because
    the jobs wait for the gates with no limit (K73, issue #10). With two such clients no file was
    deleted in 4 simulated hours and all 230 file records were left; without them 224 files were
    deleted. This one was found by reading the code, and no model covers it.
  - Seven more findings were not reproduced. No attempt was made, because their harm looks small:
    - K74 allows a GC delay equal to the producer history, which leaves no margin for clocks that
      differ: a rebuild may ask for a footer that was just deleted. The model shows it. A test needs
      two clocks.
    - A fenced run whose step fails in every pass keeps the fenced runs after it from being cleaned
      up. No error that lasts was found.
    - A PUT that reaches S3 after its file was collected leaves an object that nothing deletes. The
      model shows it. A test needs an S3 that holds a request for over 10 minutes.
    - A ListOffsets by timestamp that reads an object deleted meanwhile answers KAFKA_STORAGE_ERROR
      once. A test needs a search that lasts longer than the GC delay.
    - A run that wakes after its cleanup and takes a producer writes `po/` and `pt/` records that no
      job deletes. A test needs a run paused until after its cleanup, more than an hour.
    - While pulicat is slow, it may take a broker longer than the 1 s of K71 to refuse records that
      another broker deleted. A measurement needs a slow scan of the file records.
    - `created_ms` is the time of the first send, so a commit sent again for minutes counts as older
      than it is. A test needs a commit that gets no answer for that long.
  - Within their bounds (at most 3 files, 2 topics of one partition each, 2 planners and 2 brokers
    cleaning up after a run) the models ruled these out:
    - an object deleted while a live file record needs it, when no copy of a commit arrives late;
    - a log start that moves back or past the end, and a trim that misses a topic or records created
      during the pass;
    - harm from two brokers that clean up after one run at once, from a crash between two steps, or
      from a sweep while a commit is in doubt;
    - a wrong record, or a live offset called missing, for a reader with old bounds or a replica that
      is behind;
    - keys of a cleared topic that come back through a late move of a log start.
  - Trace validation was not performed: no run of the broker was compared with the models, so the link
    between the two is by reading.
- Lines: `kafka` 12,754 of 13,400 (`tools/loc.sh`).

## E19. Compaction: lanes by retention class, one split copy, one closeout, sealed windows

**Planned again on 2027-01-01**, after the design session (K80 to K100). The plan of 2026-12-14 is
in this file's history. The merges of index objects are E22 (K82), and the rewrite of one partition
(K97, issue 72) and log compaction (K81) come after it.

**Goal:** the index stays bounded and old data stays cheap to read, at 7 days of retention. A worker
splits the small files of the ingest sequence once, into lane files by retention class and rate. A
slow lane's window is merged once when it closes. A sealed lane-window gets one index object,
retention frees whole windows, and the central planner places every job. It is file compaction;
log compaction is built later (K81). Compaction uses at most 25% of each broker's NIC in each
direction (K46).

**Hypothesis:** with the commit of design.md ("The segment commit"), a planner with leases, a split
every 4 s, windows of 5 minutes and a swap of rows at the seal, the benchmark (6 brokers, 288
partitions, 1,025 MB/s) copies each byte 1.0 times and keeps about 0.8 million rows at 7 days. With
the same partitions it copies each byte 1.0 times at 100 MiB/s and 2.0 times at 10 MiB/s (K83,
K91). It reads no object it has deleted, never lists S3 and sends no byte across zones, under
worker crashes, lease expiry, two planners and a restarted broker.

**Scope:**
- In:
  - The planner (K51): the plan, leases and epochs, reassigning expired leases, the
    complete-sequence watermark, each topic's retention class (K80, K85, K96), each partition's
    rate, and `la/`.
  - The split (K50): reading each level-0 file once, from S3 without keeping it (K94 as amended); lane files by multipart upload; each batch's base
    offset written into its header (K87); ranges of at most 16 MiB and the footer (K88); entries
    in several `Submit`s, the last advancing the watermark and queuing the level-0 files in E18's
    queue `gc/{run}/{due}/{seq}`, which each file's own run collects (K67). E18 does not write a
    file's `w/` record again when the file dies. If the split does, the record's version changes,
    and the rebuild of a producer's state (E15) puts files in order by that version. The split must
    then keep that order: for example, the record keeps the log position of its commit and the
    rebuild sorts by it. A test rebuilds a producer across a file marked dead.
  - A level-0 file that cannot be read in three attempts, indexed where it lies (K93).
  - The closeout of a slow lane's window (K91).
  - The seal as a job with a reserved name, the index object, and the newest-first swap (K52,
    K89). The rows have their final type, with the lists of windows and of hours (K90, K92); E19
    writes window records only.
  - Retention by window and the lane step (K92), which replace E18's rule over file records and
    its trim point (K65, K66), and GC of lane files and index objects from a second queue, with
    the read grace and the reservation TTL (K51). E18's loop, queue, sweep and cleanup stay.
  - The read path through entries and window records, with a cache of its own for old data (K94).
  - The counters of GETs and bytes by what served a fetch, and the gauges of bytes and dead bytes
    for each retention class (K95).
  - The compaction cap of 25% of the NIC in each direction, and the copy throttle.
- Out:
  - The hour and day merges of index objects (E22). Until then a partition has one row a window,
    which passes 2 million rows at about 22 days of retention at the benchmark.
  - Any rewrite of a sealed lane-window (issue 72). A topic that changes its retention class can
    hold dead bytes (K86).
  - Log compaction (K81, K97, K98). A topic that is only compacted keeps every record (K72).
  - Read-ahead in Fetch (K95).
  - Failure-free assumptions: every job is run in the simulation with its faults. Any cross-zone
    byte, and any S3 LIST.

**What decides it is right:**
- What a client sees is judged by Kafka 3.9.1: every name on the suites' allow-lists still passes,
  and no list changes, because compaction does not show to a client.
- A fetch of any offset returns the same batches before the split, after it, after the closeout
  and after the seal. A test compares the four on random offsets.
- The examples of design.md (C1 to C4, R1 to R5) and the example tables of the design session are
  unit tests. The rest is the simulation's checkers below, and the two measured runs of C19e.

**Planner and jobs:** the planner is one job on the live broker with the highest hash("planner",
node_id) (K30's rendezvous). Two planners during a membership change are harmless, because every
job write is version-checked and starts with a check of the job's lease epoch. A job reserves its
output names and upload ids in `jb/` before it writes any object, so a crash leaves names GC can
delete. The seal is such a job too (K89).

**Tables and keys (new keys are marked, K20's short style):**
- `cluster`: `i` and `i/{seq}` (new in E15 by the commit; read here); `pl/wm` (new), the
  complete-sequence watermark; `la/{t}/{p}` (new), a partition's retention class, rate class and
  lane; `jb/{job}` (new), a job with its lease epoch, inputs, reserved output names and upload ids;
  `lw/{lane}/{window}` (new), a lane-window record; entries and window records at
  `d/{t}/{p}/l/{end}`; `gc/{due}/{object}` (new), the queue of lane files and index objects, beside
  E18's `gc/{run}/{due}/{seq}` for level-0 files; `cp/` removed. `lh/` and `ld/` come with E22.
- S3: `ln/{lane}/{window}/{job}/{k}` (new), a lane file; `ix/{lane}/{window}/{job}` (new), an
  index object; `wal/{run}/{seq}` as before.
- Settled at C19-0 on 2027-01-01 (K103 to K107): the counter `jobs`, names by job, the three
  states of a job, the planner finishing done splits in order, windows that never go back, the
  lease and the NIC setting, and an entry's optional base.

**Simulation:** E18's simulation gains the planner, workers, lane files and retention classes, with
short settings (K47) and a fake S3 that records every request. Faults: a worker crash mid-split; a
crash mid-swap between `Submit`s; a planner that dies before and after an index object is marked
written; a lease that expires and a late commit of the old epoch; two planners during a membership
change; a topic that changes its class; a level-0 file that cannot be read; GC racing a reader; a
restarted broker's cache miss.

**Rules that must hold:** each is shown by a planted bug that its checker catches.

| # | invariant | planted bug |
|---|---|---|
| C1 | After every `Submit`, each partition's entries, window records and `i/` records tile [log start, high watermark) with no gap and no overlap. | a swap that deletes the oldest entry first |
| C2 | A closeout takes the files of one slow lane and one closed window whose data is all split, and no file mixes windows or lanes. | a closeout across a window |
| C3 | A byte of a fast partition is copied once and a byte of a slow partition at most twice. | a second closeout of one window |
| C4 | An index object is written once, under the name its job reserved, and a sealed lane-window never changes. | an index object written again |
| C5 | A lane file holds partitions of one retention class, as `la/` said when the split read it. | a split that ignores the class |
| C6 | A batch in a lane file is the producer's bytes but for the base offset, and that offset is the one the commit assigned. | a split that writes the slice's first offset into every batch |
| F6 | A fetch of any offset returns the same batches before the split, after it, after the closeout and after the seal. | an entry that points one range too far |
| G5 | An object is deleted only after the commit that replaced it and the read grace, and a lane file only once every partition in it has let go of its window. | a delete before the grace; a lane step that frees a window one partition still needs |
| G6 | S3 is never listed, and uncommitted outputs and multipart uploads are removed by recorded name and upload id. | a LIST in GC |
| G8 | No byte crosses zones, except the data of a client that names no zone (K58). | a split read from another zone |
| R5 | Compaction stays under 25% of each broker's NIC in each direction. | a copy throttle that ignores the cap |
| R6 | A level-0 file that cannot be read stops the watermark for at most three attempts, and the offsets stay gapless. | a split that retries for ever |

**Ask-first limits (kill or pivot signals):**
- Rows in pulicat at 7 days above 2 million at the benchmark.
- Copies per byte above 1.2 at the benchmark.
- Compaction above the 25% cap.
- Any LIST needed.
- Any cross-zone byte.
- The `kafka` system reaches its budget (K100): a question. It passes 14,950 lines (K78): stop.
  Amended on 2027-01-01 by K108: a question at 15,750 lines, and a stop at 16,350.
  Answered on 2027-01-02 at 15,597 lines, before C19c: go on; the budget is 16,350, the stop.
- A name would have to leave an allow-list, or a test would have to be loosened.
- Any K- or D-decision other than those amended on 2027-01-01 would have to change.
- A measurement contradicts a number that K80, K83 or K91 calculated.

**Checkpoints:** each ends with `make check` and `make check-all` on the Air.
- **Docs.** The decisions K80 to K100, design.md and this section.
- **C19-0: types.** Done (5f49cc7): 515 lines where 120 were planned. The new keys and their prost values, the function that gives a topic's class,
  the planner's and a job's state types, the signatures of the split, the closeout, the seal, the
  retention step and the lane step, the formats of a lane file's footer and of an index object,
  the cache of old data, the counters, and the simulation's additions. With a table of real calls,
  what is stored after each and what comes back. Proposed, then wait for approval.
- **C19a: the planner and the split.** Leases and epochs, classes and rates, the watermark, the
  split with its offsets, ranges, entries and the `gc/` queue, and the file that cannot be read.
  Red, then green: C1 and R2 of design.md, a change of class, a file left in place.
- **Settled for C19b on 2027-01-01**, after a read of its design before any code (amendments of
  K91, K93, K103, K104 and K105): the entry of a file left in place stays a row; the lane-windows
  that are not sealed have a key each, `lo/`; the planner raises `pl/w` by its clock on a quiet
  cluster; a closeout takes every file of its lane-window and reads in spans. After the code was
  read: the raise writes `pl/wm` and checks `jobs`; a closeout reads ahead in each input; a
  closeout or seal that fails is marked failing and no longer holds up the others.
- **C19b: the closeout, the seal, the index object and the swap.** Red, then green: C2 and C4 of
  design.md, the newest-first swap under a concurrent Scan, and a planner that takes a seal over
  before and after it is marked written.
- **C19c: the read path.** Entries and window records, the cache of old data, the counters. Red,
  then green: F3 of design.md and the comparison of the four states.
- **C19d: retention by window, the lane step and GC.** The read grace, the reservation TTL,
  aborting multipart uploads, and the removal of E18's retention over file records and its trim
  point. Red, then green: R1, R2 and R5, and a held window that does not stop the step.
- **Left for C19e by the review of C19a (2027-01-01):** a split reads one file and puts one part
  at a time, which is calculated to be too slow for the benchmark; a failed S3 write call is not
  tried again, so its split is copied again; a split holds its level-0 files in memory, up to
  `split_bytes`, with no cap from the broker's memory (K46); and choosing the next split costs
  much with very many partitions. Each is measured at C19e before it is changed.
- **Left by the read of C19b's code (2027-01-01).** For C19c: a window record points at its
  partition's whole block, so a read takes only the ranges between the record's base and its
  key; and the reader must take a row's base from the row, not from its end less its records.
  For C19d: retention and DeleteRecords delete a partition's rows oldest first and only below
  the log start, or a row can be left that points at an input a closeout has queued; and the
  loop that runs a broker's jobs must not leave a closeout or a seal waiting behind splits for
  ever. For C19e, each measured before it is changed: one seal at a time reads about 75 footers
  one after another, which is calculated to keep up with about 45 to 100 lane-windows a window;
  a failed S3 call of a closeout is not tried again in place, so the closeout is copied again
  after its lease; and a planner whose clock is far ahead raises `pl/w` with no file at all
  (the gauge `kafka_window_ahead_ms` shows it).
- **Left by the read of C19c's design (2027-01-02).** For C19d, with the deletion of `i/`
  records: a broker drops a file record from memory once its split is finished, or a fetch
  reads a level-0 object that is gone; it looks the rows up again at the newest state when a
  replica shows none; and retention moves a log start before it deletes rows. For C19e,
  measured first: a fetch reads all its partitions at once and a row leads to a whole range, so
  a replay over more cold partitions than the cache of old data holds ranges is calculated to
  download about 13 bytes for each byte served (48 partitions, 14 MB ranges, a cache of 32
  MiB), and each answer pins the ranges it slices outside the fetch memory gate; the benchmark
  gets such a consumer. Known since E16 and not changed: ListOffsets for the largest timestamp
  reads the partition's whole data.
- **Left by the read of C19c's code (2027-01-02), for C19d:** a failed GET of an object below a
  log start that has moved answers OFFSET_OUT_OF_RANGE in Fetch and starts a search by time
  again; the grace time before an object is deleted is longer than the longest search, which
  holds the rows it scanned; two runs of a partition share one block of an index object, so
  deleting one run's window record frees no lane file the other reads; only rows whose key is
  at or below the start are deleted, because the row that holds the start is still read; the
  `wal/` object of a file left in place outlives the deletion of level-0 files; and the
  outputs of a replaced closeout or seal are not deleted while a row of its half-done swap
  points at them.
- **Settled for C19d on 2027-01-02** (amendments of K73, K92, K104 and K105). C19d runs in two
  halves with a stop between them: first retention over windows, the lane step, the deletion
  of objects and of file records, the read fallbacks and the loops, started by no broker; then
  the switch, with only what the whole-cluster simulation needs to stay green (its 12 new
  checkers and planted bugs stay in C19e). E18's tests of retention over file records and of
  the trim go with that code, and each behaviour that stays gets a new test over windows. E19
  starts on an empty cluster: a cluster with E18 data is not switched in place. The window
  length is not a setting.
- **Left by the read of C19d's design (2027-01-02), for C19e, measured first:** a new planner
  reads every sealed lane-window's index object (about 32,000 GETs at the benchmark at 7 days,
  11 to 27 minutes by calculation) and keeps about 3 KB for each; lanes of topics with no time
  limit or with compaction only get a lane record a window for ever (about 207,000 after 30
  days with 24 such lanes), which the scan of every pass reads, until E22; after the switch no
  log start moves while the watermark stands still, and a plan reads every file record after
  the watermark each second, so C19e bounds that read and adds an alarm on the watermark's
  age; a `la/` record can come back after its topic is cleared.
- **Left by the read of C19d's code (2027-01-02).** For the switch: a run deletes its own
  level-0 files, so it checks that no file record up to the watermark is left before it
  deletes any; the pass and the plan run as tasks that do not take each other down; an
  interval of the pass near or above the GC delay puts reads of newly split data on the
  fallback. For C19e, measured first: a split that waits on a file S3 does not answer never
  ends its round, so the planner's seals wait behind it; a failing closeout or seal never runs
  while its broker gets a split every round; every broker makes three Linearizable calls a
  second to look for work; the directories a planner keeps grow with the partitions of a lane
  (about 200 KB a lane-window at 5,000 partitions, calculated); uploads started just before a
  broker stops are named by nothing.
- **C19e: simulation, benchmark and gates.** The simulation with the rules above and their planted
  bugs; a benchmark-load measurement on SeaweedFS on the Air; with E18's compose setup, a sustained
  OpenMessaging Benchmark run with compaction on, reporting rows in pulicat, copies per byte and
  compaction bandwidth; the external suites; the docs updated.

**Size budget:** `kafka` may grow by about 1,460 lines (K100): C19-0 120, C19a 700 (planner 300,
classes 50, split 280, the file left in place 70), C19b 300 (closeout 120, seal, index object and
swap 180), C19c 170 (read path 100, cache 30, counters 40), C19d 100 (200 added, about 100 of E18's
retention removed), C19e 70. The first plan had 1,200. E18 was estimated at 1,500 lines and took
1,014, or 68%; at that ratio E19 takes about 1,000. From today's `main` (12,755 lines) the budget is
14,250, and 14,550 if TLS (13,057 lines on `exp/E20-tls`) lands first.

**Size, planned again on 2027-01-01 (K108):** the types took 515 lines and the first two pieces
of C19a 438. What is left, piece by piece:

| Checkpoint | Piece | Lines |
|---|---|---|
| C19a | The lane file: its layout, ranges, tail and footer reader | 90 |
| C19a | Multipart uploads in `Files`, with its second handle | 50 |
| C19a | The three `Submit`s cut so that they stay under 100 ops | 30 |
| C19a | The planner's loop: windows, rates, `la/`, the next split, leases, finishing in order | 300 |
| C19a | The split worker: reading once, three attempts, lane files, entries, the copy throttle | 335 |
| C19b | The closeout | 200 |
| C19b | The table calls of the closeout and the seal | 170 |
| C19b | The index object's format, and the seal with its swap | 200 |
| C19c | Reads through entries and index records, the cache, the counters, ListOffsets | 300 |
| C19d | Retention over windows, the lane step and GC of objects, less E18's retention and trim | 230 |
| C19e | Settings, gauges and what the simulation needs from the broker | 120 |

That is 2,025 lines, so E19 adds about 2,980 and `kafka` ends near 15,730.

**Open questions:**
- Settled on 2027-01-01 (K101): a partition's rate is its bytes in the last closed window, counted
  by the planner. It changes only at a window's start, becomes slow again only under half the
  bound, and a new partition is placed by its first split.
- Settled on 2027-01-01 (K102): the split does not write a file's `w/` record again, so the
  rebuild of a producer's state keeps its order.
- Settled on 2027-01-01: the simulator behind K50's numbers is not in the repository. C19-0's
  types are written without it, and K80, K83 and K91 are run in it before C19a. No logic starts
  until it reports.
- From the brief of 2027-01-01, not written yet: the monthly cost at 10 MiB/s, 100 MiB/s and 1
  GiB/s, and the list of alarms. Recommended: with C19e's measured numbers, in the outcome.

**Who builds it:** Sonnet for new code, Opus for refactors, Haiku for mechanical work. Builds and
tests run on the Air.

## Open questions

Not blocking E12; each is asked at the checkpoint that needs it.

- Settled on 2026-12-09: the controller crates go (K18), and pulicat runs as its own role (K19).
- Settled on 2026-12-09: index growth is bounded by file compaction (K28).
- Line budgets for the test-harness crates. (C12-0.)
- Amended on 2026-12-14 by E19: index growth is bounded by the split and the windows, not by file
  compaction (K50 to K52, replacing K28).
- Settled on 2026-12-14: a group's coordinator stays placed by rendezvous and may be in another
  zone; group traffic is small metadata and may cross zones, data never does (K30).
- Settled on 2026-12-14: a cluster has at least 3 brokers, one per zone. If a client's zone has no
  live broker, the broker it is connected to logs an error and answers itself for every partition
  (K53).
- Settled on 2026-12-17: a client that names no zone is answered a live broker of any zone, the
  same from every broker, and its data may cross zones; Metadata logs a warning for it when the
  live brokers are in more than one zone. Zero cross-zone data stays the rule for every client
  that names its zone (K58).
- **Duplicates after the split.** Settled by K59: a duplicate of a batch that this broker did not
  store itself is answered DUPLICATE_SEQUENCE_NUMBER with no offset, and no `i/` record is read for
  it. The trim of `i/` records (K65) and the split do not change that answer.
- **Producer state size.** Settled on 2026-12-17: the state is no longer in pulicat (K59).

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
