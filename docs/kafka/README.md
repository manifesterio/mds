# Kafka on pulicat

The Kafka-compatible system lives beside pulicat in this repository and builds into one binary,
`manifester`, whose process runs the roles it is told to.

Documents: [decisions.md](decisions.md) (K1, K2, …), [design.md](design.md) (how the broker keeps
its state in pulicat), [plan.md](plan.md) (the order of work, starting with the E12 gates) and
[conventions.md](conventions.md).

## Layout

| folder | package | what it is |
|---|---|---|
| `kafka/proto` | `mds-kafka-proto` | the controller's gRPC API (`.proto` inside) |
| `kafka/protocol` | `mds-kafka-protocol` | the Kafka wire protocol, vendored from nisshi (see `kafka/protocol/VENDORED.md`) |
| `kafka/protocol-model` | `mds-kafka-protocol-model` | vendored with the protocol: its test model |
| `kafka/controller/core` | `mds-kafka-controller-core` | the controller as a sans-IO state machine (placeholder) |
| `kafka/controller/server` | `mds-kafka-controller-server` | the controller's gRPC service |
| `kafka/broker/core` | `mds-kafka-broker-core` | the broker as a sans-IO state machine (placeholder) |
| `kafka/broker/storage` | `mds-kafka-broker-storage` | the broker's partition storage (placeholder) |
| `kafka/broker/server` | `mds-kafka-broker-server` | the broker process side: registers with the controller |
| `kafka/sim` | `mds-kafka-sim` | deterministic simulation of the segment commit path, with planted-bug checks |
| `tests/kafka-conformance` | `mds-kafka-conformance` | the conformance suite: wire-level cases, run against `manifester` or the reference broker |
| `bin/manifester` | `manifester` | the process: roles, configuration, the `manifester` command |
| `tests/e2e` | `manifester-e2e` | end-to-end tests of the process on real pulicat backends |

## Roles

`manifester serve [--roles=controller,broker]` runs the controller, a broker, or both
(`MANIFESTER_ROLES`, default both). The controller role also runs pulicat inside the process. A
broker always reaches the controller over gRPC on TCP, also when both run in one process; a broker
without a controller in its process needs `MDS_CONTROLLER_ADDR`. The variables are listed in
`bin/manifester/src/config.rs`. With the controller role the process serves pulicat's metrics; what they
show and the alarms on them are in [operations.md](../pulicat/operations.md).

## Boundary with pulicat

The controller reaches pulicat only through `pulicat-proto`, over an in-process gRPC channel
(`pulicat_proto::in_process`). `mds-kafka-controller-server` links no other pulicat crate, the
other kafka crates link none, and only `manifester` links `pulicat-server`. `tools/check-deps.sh`
enforces this. Conventions for the code are in [conventions.md](conventions.md).

## The E12 gates

No broker is built yet; these gates say what it must reach. The contract is
[compatibility.md](compatibility.md): the APIs, version ranges and configs of Apache Kafka 3.9.1
(the reference broker) and what v1 serves. A name is added to an allow-list when a broker slice
makes that test pass, and is never removed.

| gate | what it is | how to run it | ceiling |
|---|---|---|---|
| protocol tests | the vendored protocol crates, under nextest | `make check` | all pass |
| advertised versions | `kafka/broker/core/tests/it`: the broker advertises exactly the Serve rows of `APIS`, and `APIS` equals Table 1 of compatibility.md | `make check` | all pass; no API is advertised yet |
| conformance suite | `tests/kafka-conformance`: wire-level cases; on `manifester` it runs the cases in `manifester.allow` (none yet, so no broker is needed) | `make check`; against the reference: `tools/conformance-reference.sh` | 78 cases pass on Kafka 3.9.1 |
| simulation | `kafka/sim`: the commit path under faults, and the planted bugs each invariant must catch | `make check` (500 seeds, `KAFKA_SIM_SEEDS` in the Makefile) | all seeds clean, all planted bugs caught |
| allow-lists only grow | `tools/check-allow-lists.sh` fails a change that removes a name from any allow-list, compared with the merge base with `main` (or `BASE_REF`, or an argument); it skips when there is no `.git` | `make check` | none removed |
| franz-go v1.22.4 | `pkg/kgo` tests | `make compat-franz-go` | 147 of 158 pass on Kafka 3.9.1 |
| librdkafka v2.16.0 | its integration test runner; the reference runs with `KAFKA_NUM_PARTITIONS=4` | `make compat-librdkafka` | 77 of 98 candidates pass |
| Kafka command-line tools 3.9.1 | the tools against the broker, from the `apache/kafka` image in Podman | `make compat-kafka-cli` | 17 scenarios pass |
| Kafka's Java integration tests 3.9.1 | the classes under `core/src/test/scala/integration`, with the harness patch | `make compat-kafka-java` | 117 tests pass |
| all against the reference | the ceiling of every suite on a fresh Kafka 3.9.1 broker (Podman): only the tests named in each `reference.pass` run (kafka-java: their classes; librdkafka: their test numbers; franz-go: their names; kafka-cli and the conformance suite whole); fails only if a ceiling name does not pass | `make compat-reference` | every ceiling name passes |
| all candidates against the reference | every candidate of every suite, failing if a suite's passing names differ from its `reference.pass`; for a version bump or a big release | `FULL=1 make compat-reference` (45 to 60 minutes) | each suite equals its `reference.pass` |

The four `compat-*` targets run in allow mode against `BOOTSTRAP_SERVERS` (default
`localhost:19092`): only the tests in the suite's `tests.allow` run, and any failure fails. Start
a reference broker with `tools/kafka-reference.sh start` (`KAFKA_NUM_PARTITIONS=4` for
librdkafka). Each suite's findings are in `tools/compat/<suite>/FINDINGS.md`.

## Not built

- The broker: no API is served or advertised yet, so every allow-list is empty.
- The controller and the broker's storage are placeholders; `tools/not-built.sh` lists each
  `unimplemented!` and `not_built(` in the source.
- Transactions, ACLs, SASL and the other rows marked No in compatibility.md are never served.
