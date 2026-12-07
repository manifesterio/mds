# Kafka on pulicat: plan

The order of work for the Kafka broker. Decisions are in [decisions.md](decisions.md), the layout in
[design.md](design.md), code conventions in [conventions.md](conventions.md). Experiments run as in
[experiments.md](../pulicat/experiments.md#how-we-work): checkpoints, red then green, evidence for
every claim, and a stop at every checkpoint and every deviation.

## Where things stand (2026-12-06)

- Pulicat is done through E11, E7a, E8 and E9, all on `main` (03196e2): the replicated KV store on
  DynamoDB, Postgres and S3, snapshots and trim, and whole-server simulation.
- The Kafka crates are a skeleton: `mds-kafka-*` placeholders, a controller with a `RegisterBroker`
  stub, and `manifester serve --roles=...`.
- Decided: K1–K10. Kafka 3.9.1 only (K1); no broker code until the gates of E12 exist (K10).

## Roadmap

| Exp | What | Gate it leaves behind |
|---|---|---|
| **E12** | Compatibility gates and the vendored protocol code | Every check that broker code must pass, proven against Apache Kafka 3.9.1 |
| **E13** | Pulicat Append and prefix Scan (D84, D85) | The two operations with contract checks and simulation, free of Kafka |
| E14+ | The broker, in slices: topics and metadata; the produce path; fetch and ListOffsets; consumer groups; background jobs | Each slice grows the allow-lists; sized after E12 |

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

## Open questions

Not blocking E12; each is asked at the checkpoint that needs it.

- The controller crates (`mds-kafka-controller-*`): with brokers calling pulicat directly (K5),
  remove them, or keep the name for the library brokers use to talk to pulicat? (Before E14.)
- Where pulicat's servers run: inside each broker process, or as their own processes? It decides
  whether brokers read from a local replica. (Before E14.)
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
