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
| `tests/cluster-sim` | `manifester-cluster-sim` | simulation of a whole cluster: real brokers on real pulicat replicas in `turmoil`, under faults, checked by 62 invariant checkers |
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
process starts pulicat first and stops the broker first. Give it more open files than the 256
that macOS gives a process started over ssh: a broker held 335 while franz-go's `TestGroupETL`
ran. The variables are listed in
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

`deploy/compose.yaml` starts the whole system in containers (K77): DynamoDB Local 3.3.2, SeaweedFS
4.56, a step that creates the four DynamoDB tables, a pulicat role and one broker role.

```
podman compose -f deploy/compose.yaml up -d --build
```

It builds the image from `deploy/Containerfile`, and clients on the host then reach the broker at
`localhost:9092`. `docker compose` works the same. No service waits for another: pulicat and the
broker exit until what they need is there and are started again, so the logs show errors in the
first seconds. `down` stops the system and keeps its data; `down -v` deletes the data too.

For TLS, run `tools/make-tls-cert.sh`, which writes a self-signed certificate to `target/tls/`, and
add `-f deploy/compose.tls.yaml` after the first file: the broker then serves TLS only, and
`TLS=1 tools/benchmark-smoke.sh` runs the benchmark over TLS. `TLS=1 tools/kafka-playground.sh up`
starts the playground's broker the same way.

`tools/benchmark-smoke.sh` runs the OpenMessaging Benchmark against that broker, from a container
that shares the broker's network. One producer writes 2,000 records of 1 KiB a second to 4
partitions and one consumer reads them, for 1 minute of warm-up and 3 measured minutes. The script
needs Python 3, and uses Docker with `ENGINE=docker`. It fails when there is no result, when a write
failed, or when less than 90% of the rate was written or read. It shows that the system carries this
load, not how much it can carry. The numbers of three runs are in the outcome of E18 in
[plan.md](plan.md#e18-retention-deleterecords-and-the-background-jobs).

**Keep the clocks of all brokers synchronized**, for example with NTP. Whether a peer is alive does
not depend on it: a broker is dead when its record has not changed for 9 s of the reader's own
monotonic clock. A broker that has just started therefore lists a dead peer for about 10 s, unless
another broker fences it first. One case still compares wall clocks: a broker that starts with a
node ID that another process holds takes it at once if that process's heartbeat looks 9 s old.
Retention, the delays before an object or a deleted topic's keys are deleted, offset retention and
producer history also use wall-clock times that other brokers stored.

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
DescribeCluster, CreateTopics, DeleteTopics, CreatePartitions, DeleteRecords, DescribeConfigs,
AlterConfigs, IncrementalAlterConfigs, InitProducerId and the classic group APIs, which are all the
APIs of v1; these gates say what it must reach. The contract is
[compatibility.md](compatibility.md): the APIs, version ranges and configs of Apache Kafka 3.9.1
(the reference broker) and what v1 serves. A name is added to an allow-list when a broker slice
makes that test pass, and is never removed.

| gate | what it is | how to run it | ceiling |
|---|---|---|---|
| protocol tests | the vendored protocol crates, under nextest | `make check` | all pass |
| advertised versions | `kafka/broker/core/tests/it`: the broker advertises exactly the Serve rows of `APIS`, each a Serve row of Table 1 of compatibility.md with the same versions, and `APIS` equals Table 1 | `make check` | all pass; Produce (listed from 0, served from 3), Fetch (from 4), ListOffsets, ApiVersions, Metadata, FindCoordinator, DescribeCluster, CreateTopics, DeleteTopics, CreatePartitions, DeleteRecords, DescribeConfigs, AlterConfigs, IncrementalAlterConfigs, InitProducerId and the ten classic group APIs are advertised |
| conformance suite | `tests/kafka-conformance`: wire-level cases; on `manifester` it runs the cases in `manifester.allow` against the broker at `KAFKA_BOOTSTRAP`, or without it on a broker and a pulicat server it starts itself on in-memory stores | `make check`; against the reference: `tools/conformance-reference.sh` | 91 cases pass on Kafka 3.9.1; 90 on `manifester` (allow-list) |
| simulation | `kafka/sim`: the commit path under faults, and the planted bugs each invariant must catch | `make check` (500 seeds, `KAFKA_SIM_SEEDS` in the Makefile) | all seeds clean, all planted bugs caught |
| whole-cluster simulation | `tests/cluster-sim`: real brokers and real pulicat replicas, over real gRPC and the Kafka wire, in `turmoil`, with clients and faults drawn from one seed ([what a seed does](#what-the-whole-cluster-simulation-does)); 62 checkers, each shown on hand-made histories, and each with a planted bug that it must catch, except five; 31 named scenarios with fixed seeds, among them the walk-throughs of groups.md; a replay check in one process and in another, and coverage counters | `make check` (16 seeds, `CLUSTER_SIM_SEEDS` in the Makefile); `make sim-kafka` (1,000 seeds in release, with the coverage table); one seed: `CLUSTER_SIM_SEED=n cargo test --release -p manifester-cluster-sim --test it -- one_seed --nocapture` | all seeds clean, every planted bug caught, every counted path reached |
| allow-lists only grow | `tools/check-allow-lists.sh` fails a change that removes a name from any allow-list, compared with the merge base with `main` (or `BASE_REF`, or an argument); it skips when there is no `.git` | `make check` | none removed |
| franz-go v1.22.4 | `pkg/kgo` tests | `make compat-franz-go` | 147 of 158 pass on Kafka 3.9.1; 145 on `manifester` (allow-list) |
| librdkafka v2.16.0 | its integration test runner; the reference runs with `KAFKA_NUM_PARTITIONS=4` | `make compat-librdkafka` | 77 of 98 candidates pass; 75 on `manifester` (allow-list) |
| Kafka command-line tools 3.9.1 | the tools against the broker, from the `apache/kafka` image in Podman | `make compat-kafka-cli` | 17 scenarios pass; 16 on `manifester` (allow-list) |
| Kafka's Java integration tests 3.9.1 | the classes under `core/src/test/scala/integration`, with the harness patch | `make compat-kafka-java` | 117 tests pass; 113 on `manifester` (allow-list), with `MDS_GROUP_INITIAL_REBALANCE_DELAY_MS=0` as the reference runs |
| all against the reference | the ceiling of every suite, each on its own fresh Kafka 3.9.1 broker (Podman; librdkafka on three), side by side, kafka-java after the rest unless `ALL_AT_ONCE=1`: only the tests named in each `reference.pass` run (kafka-java: their classes; librdkafka: their test numbers; franz-go: their names; kafka-cli and the conformance suite whole); fails only if a ceiling name does not pass | `make compat-reference` | every ceiling name passes |
| all candidates against the reference | every candidate of every suite, failing if a suite's passing names differ from its `reference.pass`; for a version bump or a big release | `FULL=1 make compat-reference` | each suite equals its `reference.pass` |

The four `compat-*` targets run in allow mode against `BOOTSTRAP_SERVERS` (default
`localhost:19092`): only the tests in the suite's `tests.allow` run, and any failure fails. Start
a reference broker with `tools/kafka-reference.sh start` (`KAFKA_NUM_PARTITIONS=4` for
librdkafka). Each suite's findings are in `tools/compat/<suite>/FINDINGS.md`.

### What the whole-cluster simulation does

A seed lasts 425 simulated seconds. The clients work until 100 s, through faults that end at 40 s.
Then only one producer goes on, slowly, while the brokers remove what is dead. Their background jobs
make a pass every 5 s, and the GC delay, the orphan sweep delay and the producer history are 110 s.
The tables `cluster` and `groups` have three pulicat replicas each, and S3 is in memory.

- **Clients in three zones.** Scripted clients create, grow and delete topics and ask for Metadata.
  Producers, most of them idempotent, send a batch again through another broker. Consumers fetch by
  topic name and by topic ID and list offsets. From 40 s on, each topic has a consumer of its own
  too. One or two consumer groups of two to four members, static or not, with a range or a
  cooperative-sticky assignor, join, sync, heartbeat, fetch, commit, crash, hang, restart and leave.
- **A client that removes records.** It creates one topic that keeps its records for 3 to 10 s and
  one that keeps 4 to 16 KiB. Every 0.5 to 2 s it sends DeleteRecords, until 70 s for a topic of any
  client and then for one of its own. At 100 s and at 275 s it deletes every record, so that every
  file so far is dead.
- **Faults of brokers and pulicat.** Brokers crash, restart, bounce and stop, crash right after a
  commit, and crash or stop while the outcome of their registration is unknown. A second process
  starts with a running node's id. Brokers are cut off from pulicat, messages are held, delayed and
  lost, calls are refused as a busy pulicat refuses them, heartbeats are lost while commits arrive
  late, and commits are slower than the heartbeat interval. Replicas crash, and one answers 0.3 to
  3 s behind. A broker's link to the `groups` table is cut, held, slowed or lossy apart from its
  link to `cluster`, and group owners crash while a group is Stable or in the middle of a rebalance.
- **Faults of S3.** Puts are refused, held, late, or stored without an answer. GETs are slow, fail,
  hang or are refused. The file cache of a broker is 64 KiB, so that files are read again.
- **Faults of the background jobs, from 145 s on, each in some seeds.** S3 refuses, delays or never
  answers DELETEs of one broker, or does them without an answer. A broker crashes between a DELETE
  and the `Submit` that follows it. A broker is replaced in the middle of a pass, and its `Submit`
  arrives after another broker did that work. The faults are over before every record is deleted
  once more at 275 s, so that the runs they ended are cleaned up within the seed too.
- **Closed gates, in every seed.** Every 8 to 11 s, the first time between 101 and 106 s, one
  producer closes the produce gate or the fetch gate of every broker for 4 s, while objects fall
  due.

The checkers cover the invariants T1–T5, B1–B3, O1–O6, P1–P3, R1–R4, F1–F5, G1–G4 and G7 of
[plan.md](plan.md), I1–I19 of [groups.md](groups.md#5-invariants-for-the-simulation), and more. The
bugs are planted outside the broker: in the proxy between a broker and pulicat, in S3, or in a
broker's settings. The five checkers without a planted bug judge only what a group's owner answers
its members.

A seed also fails when it did too little for the checkers to judge. In each one, at least 2 joins of
a group succeed, and of the batches answered as stored a consumer must have read at least 10 in 100.
Log starts move, file records are trimmed, at least 100 objects are deleted, and deleted topics are
cleared. Every fenced run is cleaned up, and none is fenced, and no topic deleted, too near the end
to be judged. A closed gate holds a batch of the jobs back at least twice, and a log start is listed
after a DeleteRecords at least 20 times.

## Not built

- The broker serves and advertises Produce (served from version 3, listed from 0), Fetch (4 to
  17), ListOffsets (0 to 9), ApiVersions, Metadata, FindCoordinator, DescribeCluster,
  CreateTopics, DeleteTopics, CreatePartitions, DeleteRecords (0 to 2), DescribeConfigs,
  AlterConfigs, IncrementalAlterConfigs, InitProducerId and the classic group APIs (JoinGroup,
  SyncGroup, Heartbeat, LeaveGroup, DescribeGroups, ListGroups, DeleteGroups, OffsetCommit,
  OffsetFetch and OffsetDelete). Metadata lists the live brokers and the topics of the catalog,
  creates a missing topic when the request and the cluster allow it, and names one broker of the
  client's zone for every partition, or one of any zone when the client names none.
  `manifester.allow` holds the 90 cases it passes: alter_configs (3), api_versions (2),
  create_partitions (4), create_topics (6), delete_groups (3), delete_records (3),
  delete_topics (3), describe_cluster (1), describe_configs (2), describe_groups (3), fetch (6),
  find_coordinator (2), heartbeat (2), incremental_alter_configs (3), init_producer_id (2),
  join_group (4), leave_group (2), list_groups (1), list_offsets (13), metadata (4),
  offset_commit (3), offset_delete (2), offset_fetch (2), produce (8), rebalance (3) and
  sync_group (3). The
  kafka-cli allow-list holds 16 of its 17 scenarios, franz-go's 145 of 147 names, librdkafka's 75
  of 77 and kafka-java's 113 of 117 (each suite's FINDINGS.md says what each one shows and why
  each of the others fails: `__consumer_offsets` is never created, ACLs are never served,
  compaction is not built, Fetch is listed from version 4, a topic deleted and created again may
  refuse one Produce, and one test is too slow).
- Produce is built. A broker gathers the batches of all its connections into one file for up to
  250 ms or 8 MiB (at most 2,000 batches), puts it to S3, and commits it with one pulicat Submit
  that gives every partition its offsets; only then are the batches answered (acks 1 and all; acks
  0 gets no answer). Up to four files are put side by side and commit in order; a file S3 does not
  take for 10 s answers KAFKA_STORAGE_ERROR. The last five batches of each idempotent producer on
  each partition are kept in the memory of the broker that owns the producer; another broker that
  gets one of its batches takes the producer and rebuilds that state from the footers of the
  files of the last 5 minutes, `MDS_PRODUCER_HISTORY_MS`. A broker holds at most
  `MDS_REQUEST_MEMORY_BYTES` of requests, an eighth of its memory by default, and keeps at most
  `MDS_SEGMENT_CACHE_BYTES` of files in memory for reads, a quarter of its memory by default. Fetch
  reads the files back.
- A produce request is copied three times before its batches are stored, so a held byte costs
  about 3.2 bytes of memory at the peak (https://github.com/manifesterio/mds-rs/issues/9). The
  default request-memory limit is an eighth of the memory for that reason.
- Fetch and ListOffsets are built. A fetch reads the file records of the partition that the
  broker follows from `i/` and keeps in memory, and the bytes from a cache of whole files in
  memory (`MDS_SEGMENT_CACHE_BYTES`) or by GET; a partition whose GET fails or takes 5 s answers
  KAFKA_STORAGE_ERROR. A waiting fetch is woken by a poll of the partitions' ends every 50 ms. A
  broker holds at most `MDS_FETCH_MEMORY_BYTES` of fetch answers, an eighth of its memory by
  default. ListOffsets reads the newest state; a lookup by time reads the partition from its
  start. A broker keeps every file record in memory until the record is trimmed.
- Consumer groups are built: the classic protocol, as [groups.md](groups.md) describes it. One
  broker, the group's owner, runs a group in memory; every broker finds the owner by the same
  hash over the live brokers. The owner writes to the `groups` table when a rebalance completes,
  when the group turns Empty, when a static member is replaced and when offsets are committed,
  each write behind a fence that a new owner moves when it loads the group, so a group changes
  its owner without a rebalance. Offset commits that wait behind a write share the next one.
  Every 10 minutes, `MDS_GROUP_RETENTION_INTERVAL_MS`, an owner deletes the offsets that Kafka's
  rules let go, after 7 days, and the groups left Empty with none.
  `MDS_GROUP_INITIAL_REBALANCE_DELAY_MS` sets how long the first rebalance of a new group waits for
  more members, 3 s by default as in Kafka; the other group settings are Kafka's defaults and cannot
  be set yet. `__consumer_offsets` is never created.
- Retention, DeleteRecords and the cleanup of S3 are built (K64 to K75). Every 5 minutes,
  `MDS_RETENTION_INTERVAL_MS`, each broker makes a pass of its background jobs. One broker moves the
  start of each partition past the records that its topic's `retention.ms` and `retention.bytes` let
  go; `retention.ms` counts from the time of the commit. The same broker then trims the file records
  that no partition needs any more, oldest first, and queues their files. Each broker deletes the
  queued objects of its own files from S3 once 10 minutes, `MDS_GC_DELAY_MS`, have passed since the
  trim. For a broker run that was fenced, one live broker does that, and 1 hour after the fence,
  `MDS_ORPHAN_SWEEP_DELAY_MS`, it deletes the objects that the run put and never committed. Once no
  file of the run is left, it deletes the run's records, all but its fence. The jobs wait while the
  requests or the fetched records that the broker holds fill their limit.
  [design.md](design.md#background-jobs) lists the jobs and their known limits.
- Compaction is not built: neither the split of small files into lane files (K50 to K52) nor the
  compaction of a topic by key (`cleanup.policy=compact`, K13). Until files are split, one partition
  with long retention keeps the objects of all later files in S3 (K65).
- Known difference: for up to 2 s after a topic is deleted and created again under the same
  name, a broker may answer a Produce UNKNOWN_TOPIC_OR_PARTITION; nothing is stored under the
  deleted topic, the client sends it again and it is stored, and a Java client with idempotence off
  and more than one request in flight may then store the batches it sends again in another order,
  as after any error it retries (`tools/compat/kafka-java/FINDINGS.md`).
- Known difference: a Produce whose records end inside an entry or begin with a format-2 entry
  shorter than 61 bytes closes the connection, where 3.9.1 keeps it and answers an error
  (`compatibility.md`).
- The broker registry is built: each run registers (waiting out a live run of its node id),
  heartbeats every 2 s, fences brokers whose record has not changed for 9 s, stops answering and
  registers again when it is fenced or has not heartbeated for 9 s, and deregisters on a clean stop
  (Ctrl-C or SIGTERM). A `manifester` whose broker or pulicat server ends on its own exits with
  code 1.
- The catalog is built: topics are created, deleted and grown, and their configs changed, in one
  Submit each, and looked up by name, by id or all at once, every read linearizable and nothing
  cached. DescribeConfigs answers broker and broker-logger resources without a call, from Kafka
  3.9.1's broker defaults (`kafka/broker/core/src/broker_configs.tsv`), and changes to them are
  accepted and ignored. A deleted topic's keys under `d/{num}/` and its mark `td/{num}` are deleted
  one GC delay after the delete (K70).
  `tools/not-built.sh` lists each `unimplemented!` and `not_built(` in the source.
- The whole-cluster simulation checks the registry, the catalog, Metadata routing, produce, fetch,
  ListOffsets, consumer groups, DeleteRecords, retention and what the background jobs remove. It
  does not simulate brokers without a zone, the config requests, the produce-time topic configs, or
  a pulicat replica cut off from its stores. No seed lasts the 24 hours after which a run forgets an
  idle producer, and no checker judges the deletes of `w/`, `po/` and `pt/` records.
- Transactions, ACLs, SASL and the other rows marked No in compatibility.md are never served.
