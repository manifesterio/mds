# Kafka on pulicat

The Kafka-compatible system lives beside pulicat in this repository and builds into one binary,
`manifester`, whose process runs the roles it is told to.

Documents: [decisions.md](decisions.md) (K1, K2, …), [design.md](design.md) (how the broker keeps
its state in pulicat), [plan.md](plan.md) (the order of work, starting with the E12 gates) and
[conventions.md](conventions.md).

## Layout

| folder | package | what it is |
|---|---|---|
| `kafka/protocol` | `mds-kafka-protocol` | the Kafka wire protocol, vendored from nisshi (see `kafka/protocol/VENDORED.md`) |
| `kafka/protocol-model` | `mds-kafka-protocol-model` | vendored with the protocol: its test model |
| `kafka/broker/core` | `mds-kafka-broker-core` | the broker's decisions, free of I/O: the advertised APIs, the live brokers, the group owner and the broker each client is told to use |
| `kafka/broker/storage` | `mds-kafka-broker-storage` | the broker's tables in pulicat: the `Kv` client, keys, values, catalog and registry |
| `kafka/broker/server` | `mds-kafka-broker-server` | the broker process side: serves the Kafka protocol to clients, keeps its state in pulicat |
| `kafka/sim` | `mds-kafka-sim` | deterministic simulation of the segment commit path, with planted-bug checks |
| `tests/kafka-conformance` | `mds-kafka-conformance` | the conformance suite: wire-level cases, run against `manifester` or the reference broker |
| `tests/cluster-sim` | `manifester-cluster-sim` | simulation of a whole cluster: real brokers on real pulicat replicas in `turmoil`, under faults, checked by seven invariant checkers |
| `bin/manifester` | `manifester` | the process: roles, configuration, the `manifester` command |
| `tests/e2e` | `manifester-e2e` | end-to-end tests of the process on real pulicat backends |

## Roles

`manifester serve [--roles=broker,pulicat]` runs the broker, the pulicat role, or both
(`MANIFESTER_ROLES`, default both). The pulicat role runs one pulicat server per virtual table,
each on its own port; there are two tables, `cluster` (ports 50051 and 50052) and `groups` (ports
50053 and 50054). `PULICAT_*` variables apply to every table, and `PULICAT_CLUSTER_*` and
`PULICAT_GROUPS_*` ones override them for one table; the listen addresses of `groups` come only
from `PULICAT_GROUPS_LISTEN` and `PULICAT_GROUPS_ADMIN_LISTEN`, else the ports above. A broker
always reaches pulicat over gRPC on TCP, also when both run in one process; without the pulicat
role it needs `MDS_CLUSTER_ADDR` and `MDS_GROUPS_ADDR`. The broker also needs a bucket,
`MDS_S3_BUCKET`, where it puts the files of produced batches under the cluster's id, so clusters
can share a bucket; `MDS_S3_ENDPOINT` points it at an S3-compatible server such as SeaweedFS. The
process starts pulicat first and stops the broker first. The variables are listed in
`bin/manifester/src/config.rs`. The process serves the metrics of its roles; what they show and
the alarms on them are in
[operations.md](../pulicat/operations.md).

A broker and a pulicat server in one process, on a local SeaweedFS with the bucket `pulicat`
(nothing else to create beforehand; the tables are key prefixes in the bucket):

```
PULICAT_BACKEND=s3 PULICAT_S3_ENDPOINT=http://localhost:8333 PULICAT_S3_BUCKET=pulicat \
PULICAT_STATIC_ACCESS_KEY=dummy PULICAT_STATIC_SECRET_KEY=dummysecret \
PULICAT_META_TABLE=demo-meta PULICAT_LOGLET_TABLE=demo-log \
PULICAT_GROUPS_META_TABLE=demo-groups-meta PULICAT_GROUPS_LOGLET_TABLE=demo-groups-log \
MDS_S3_BUCKET=pulicat MDS_S3_ENDPOINT=http://localhost:8333 \
MDS_STATIC_ACCESS_KEY=dummy MDS_STATIC_SECRET_KEY=dummysecret \
manifester serve
```

**Keep the clocks of all brokers within 1 s of each other**, for example with NTP. A heartbeat holds
the wall-clock time of the broker that wrote it, and every other broker judges its age by its own
clock:
- A broker whose clock is about 9 s ahead finds every healthy broker dead and fences it, again and
  again. Slow commits make heartbeats older, so less is then enough.
- A broker whose clock is about 9 s behind is itself fenced again and again.
- A dead broker stays listed for longer by as much as its clock was ahead.

Nothing checks the clocks yet. The whole-cluster simulation runs with clocks up to 500 ms apart.

## Boundary with pulicat

A broker reaches pulicat only over gRPC. `mds-kafka-broker-storage` and `mds-kafka-broker-server`
may use `pulicat-proto` and no other pulicat crate; the other kafka crates link no pulicat crate.
Only `manifester` and the cluster simulation (`manifester-cluster-sim`) link `pulicat-server`, and
the conformance suite as a dev-dependency (with `pulicat-server-sim`'s in-memory stores), to run
a broker with no database.
`tools/check-deps.sh` enforces this. Conventions for the code are in [conventions.md](conventions.md).

## The E12 gates

The broker serves Produce, Fetch, ListOffsets, ApiVersions, Metadata, FindCoordinator,
DescribeCluster, CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs,
IncrementalAlterConfigs and InitProducerId so far; these gates say what it must reach. The contract is
[compatibility.md](compatibility.md): the APIs, version ranges and configs of Apache Kafka 3.9.1
(the reference broker) and what v1 serves. A name is added to an allow-list when a broker slice
makes that test pass, and is never removed.

| gate | what it is | how to run it | ceiling |
|---|---|---|---|
| protocol tests | the vendored protocol crates, under nextest | `make check` | all pass |
| advertised versions | `kafka/broker/core/tests/it`: the broker advertises exactly the Serve rows of `APIS`, each a Serve row of Table 1 of compatibility.md with the same versions, and `APIS` equals Table 1 | `make check` | all pass; Produce (listed from 0, served from 3), Fetch (from 4), ListOffsets, ApiVersions, Metadata, FindCoordinator, DescribeCluster, CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs, IncrementalAlterConfigs and InitProducerId are advertised so far |
| conformance suite | `tests/kafka-conformance`: wire-level cases; on `manifester` it runs the cases in `manifester.allow` against the broker at `KAFKA_BOOTSTRAP`, or without it on a broker and a pulicat server it starts itself on in-memory stores | `make check`; against the reference: `tools/conformance-reference.sh` | 90 cases pass on Kafka 3.9.1; 59 on `manifester` (allow-list) |
| simulation | `kafka/sim`: the commit path under faults, and the planted bugs each invariant must catch | `make check` (500 seeds, `KAFKA_SIM_SEEDS` in the Makefile) | all seeds clean, all planted bugs caught |
| whole-cluster simulation | `tests/cluster-sim`: real brokers and three pulicat replicas, over real gRPC and the Kafka wire, in `turmoil`; scripted clients in three zones and producers, most of them idempotent, that send a batch again through another broker; consumers that fetch by topic name and by topic ID and list offsets; an S3 in memory that refuses, fails, holds and stores puts, and whose GETs are slow, fail, hang or are refused; a pulicat replica that answers 0.3 to 3 s behind; a 64 KiB file cache; broker crashes, restarts, bounces and clean stops, a crash right after a commit, brokers cut off from pulicat, held, delayed and lost messages, calls refused as a busy pulicat refuses them, replica crashes, a second process with a running node's id, a broker that crashes or stops while its registration's outcome is unknown, lost heartbeats with late commits, and commits slower than the heartbeat interval; 32 checkers (T1–T5, B1–B3, O1–O6, P1–P3, R1–R3, F1–F5 and more), each with a bug planted in the proxy between a broker and pulicat, in S3 or in a broker's limit, that it must catch; five named scenarios with fixed seeds; a replay check in one process and in another, and coverage counters | `make check` (16 seeds, `CLUSTER_SIM_SEEDS` in the Makefile); `make sim-kafka` (1,000 seeds in release, with the coverage table); one seed: `CLUSTER_SIM_SEED=n cargo test --release -p manifester-cluster-sim --test it -- one_seed --nocapture` | all seeds clean, every planted bug caught, every counted path reached |
| allow-lists only grow | `tools/check-allow-lists.sh` fails a change that removes a name from any allow-list, compared with the merge base with `main` (or `BASE_REF`, or an argument); it skips when there is no `.git` | `make check` | none removed |
| franz-go v1.22.4 | `pkg/kgo` tests | `make compat-franz-go` | 147 of 158 pass on Kafka 3.9.1; 142 on `manifester` (allow-list) |
| librdkafka v2.16.0 | its integration test runner; the reference runs with `KAFKA_NUM_PARTITIONS=4` | `make compat-librdkafka` | 77 of 98 candidates pass; 37 on `manifester` (allow-list) |
| Kafka command-line tools 3.9.1 | the tools against the broker, from the `apache/kafka` image in Podman | `make compat-kafka-cli` | 17 scenarios pass; 8 on `manifester` (allow-list) |
| Kafka's Java integration tests 3.9.1 | the classes under `core/src/test/scala/integration`, with the harness patch | `make compat-kafka-java` | 117 tests pass; 43 on `manifester` (allow-list) |
| all against the reference | the ceiling of every suite on a fresh Kafka 3.9.1 broker (Podman): only the tests named in each `reference.pass` run (kafka-java: their classes; librdkafka: their test numbers; franz-go: their names; kafka-cli and the conformance suite whole); fails only if a ceiling name does not pass | `make compat-reference` | every ceiling name passes |
| all candidates against the reference | every candidate of every suite, failing if a suite's passing names differ from its `reference.pass`; for a version bump or a big release | `FULL=1 make compat-reference` (45 to 60 minutes) | each suite equals its `reference.pass` |

The four `compat-*` targets run in allow mode against `BOOTSTRAP_SERVERS` (default
`localhost:19092`): only the tests in the suite's `tests.allow` run, and any failure fails. Start
a reference broker with `tools/kafka-reference.sh start` (`KAFKA_NUM_PARTITIONS=4` for
librdkafka). Each suite's findings are in `tools/compat/<suite>/FINDINGS.md`.

## Not built

- The broker serves and advertises Produce (served from version 3, listed from 0), Fetch (4 to
  17), ListOffsets (0 to 9), ApiVersions, Metadata, FindCoordinator, DescribeCluster,
  CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs,
  IncrementalAlterConfigs and InitProducerId. Metadata lists the
  live brokers and the topics of the catalog, creates a missing topic when the request and the
  cluster allow it, and names one broker of the client's zone for every partition, or one of any
  zone when the client names none.
  `manifester.allow` holds the 59 cases it passes: alter_configs (3), api_versions (2),
  create_partitions (4), create_topics (6), delete_topics (3), describe_cluster (1),
  describe_configs (2), fetch (6), find_coordinator (2), incremental_alter_configs (3),
  init_producer_id (2), list_offsets (13), metadata (4) and produce (8). The kafka-cli allow-list
  holds its 8 topics and configs scenarios. franz-go's holds 142 names, of which 122 need no
  broker at all; librdkafka's holds 37 and kafka-java's 43 (each suite's FINDINGS.md says what
  each one shows). The rest of each suite needs groups, with a few exceptions that each
  FINDINGS.md names.
- Produce is built. A broker gathers the batches of all its connections into one file for up to
  250 ms or 8 MiB (at most 2,000 batches), puts it to S3, and commits it with one pulicat Submit
  that gives every partition its offsets; only then are the batches answered (acks 1 and all; acks
  0 gets no answer). Up to four files are put side by side and commit in order; a file S3 does not
  take for 10 s answers KAFKA_STORAGE_ERROR. The last five batches of each idempotent producer on
  each partition are kept in the memory of the broker that owns the producer; another broker that
  gets one of its batches takes the producer and rebuilds that state from the footers of the
  files of the last 5 minutes. A broker holds at most `MDS_REQUEST_MEMORY_BYTES` of requests, an
  eighth of its memory by default, and keeps at most `MDS_SEGMENT_CACHE_BYTES` of files in memory
  for reads, a quarter of its memory by default. Fetch reads the files back, and nothing deletes
  them yet.
- A produce request is copied three times before its batches are stored, so a held byte costs
  about 3.2 bytes of memory at the peak (https://github.com/manifesterio/mds-rs/issues/9). The
  default request-memory limit is an eighth of the memory for that reason.
- Fetch and ListOffsets are built. A fetch reads the file records of the partition that the
  broker follows from `i/` and keeps in memory, and the bytes from a cache of whole files in
  memory (`MDS_SEGMENT_CACHE_BYTES`) or by GET; a partition whose GET fails or takes 5 s answers
  KAFKA_STORAGE_ERROR. A waiting fetch is woken by a poll of the partitions' ends every 50 ms. A
  broker holds at most `MDS_FETCH_MEMORY_BYTES` of fetch answers, an eighth of its memory by
  default. ListOffsets reads the newest state; a lookup by time reads the partition from its
  start. Until data is split into lane files, a broker keeps every file record in memory.
- Known difference: for up to 2 s after a topic is deleted and created again under the same
  name, a broker may answer a Produce UNKNOWN_TOPIC_OR_PARTITION; nothing is stored under the
  deleted topic, the client sends it again and it is stored, and a Java client with idempotence off
  and more than one request in flight may then store the batches it sends again in another order,
  as after any error it retries (`tools/compat/kafka-java/FINDINGS.md`).
- Known difference: a Produce whose records end inside an entry or begin with a format-2 entry
  shorter than 61 bytes closes the connection, where 3.9.1 keeps it and answers an error
  (`compatibility.md`).
- The broker registry is built: each run registers (waiting out a live run of its node id),
  heartbeats every 2 s, fences brokers whose heartbeat is 9 s old, stops answering and registers
  again when it is fenced or has not heartbeated for 9 s, and deregisters on a clean stop (Ctrl-C
  or SIGTERM). A `manifester` whose broker or pulicat server ends on its own exits with code 1.
- The catalog is built: topics are created, deleted and grown, and their configs changed, in one
  Submit each, and looked up by name, by id or all at once, every read linearizable and nothing
  cached. DescribeConfigs answers broker and broker-logger resources without a call, from Kafka
  3.9.1's broker defaults (`kafka/broker/core/src/broker_configs.tsv`), and changes to them are
  accepted and ignored. A deleted topic stays in `td/` until the job that clears it is built.
  `tools/not-built.sh` lists each `unimplemented!` and `not_built(` in the source.
- The whole-cluster simulation checks the registry, the catalog, Metadata routing, produce, fetch
  and ListOffsets. It
  does not simulate brokers without a zone, the config requests, the produce-time topic configs,
  or a pulicat replica cut off from its stores.
- Transactions, ACLs, SASL and the other rows marked No in compatibility.md are never served.
