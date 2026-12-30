# franz-go findings

## Version

`github.com/twmb/franz-go` **v1.22.4** (annotated tag, commit `6cce2748b5a8f385506a35248dc5225bf9d0d3e3`),
the latest release tag on 2026-12-07. Shallow-cloned into `target/compat/franz-go/src`; `run.sh`
refuses a clone at any other commit. Go 1.26 or later (`go.mod` says 1.26.0).

## How to run

```
tools/kafka-reference.sh start
tools/compat/franz-go/run.sh                  # MODE=allow: only the names in tests.allow
MODE=reference tools/compat/franz-go/run.sh   # every test; rewrites reference.pass
tools/kafka-reference.sh stop
```

- `BOOTSTRAP_SERVERS` (default `localhost:19092`) is passed as `KGO_SEEDS`. Also set: `KGO_TEST_RF=1`
  (one node), `KGO_TEST_RECORDS=10000`, `KGO_LOG_LEVEL=none`. `TEST_TIMEOUT` is per test (default 5m).
- `run.sh` compiles `pkg/kgo` once (`go test -c`) and runs each top-level test in its own process, so a
  hang or panic costs one test. The Go module cache, build cache and GOPATH are under
  `target/compat/franz-go/`. Per-test logs are in `target/compat/franz-go/logs/`.
- The run fails on any FAIL, on an allowed test with no result (missing, skipped, crashed), and on an
  allowed name that is not in `reference.pass`.

## Reference run (Kafka 3.9.1)

158 top-level tests in `pkg/kgo`: **147 passed, 1 failed, 10 skipped**. Run time about 6 min
(361-371 s; 300 s of it is `TestTxnEtl` waiting for its timeout). `reference.pass` has 147 names, identical
in two runs.

Many of the 147 are unit tests that need no broker (encoders, balancers, rings, formatters); they pass
on any broker, including none. They are in the candidate set because the brief says every test.

## Excluded from the candidate set

- `pkg/kadm`: its tests (`acls_test.go`, `audit_test.go`, `errors_test.go`, `kadm_test.go`) never
  create a client or read `KGO_SEEDS`; they are unit tests. It has no integration tests.
- Nothing in `pkg/kgo` is excluded by name. `go test -list '^Test'` is the candidate set; benchmarks,
  examples and fuzz targets are not run.

## Failed on the reference

- `TestTxnEtl`: a transactional producer. The reference's ACL denies every transactional id, so
  `InitProducerID` answers `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` ("unable to begin transaction: producer
  ID has a fatal, unrecoverable error"). The test does not stop on it: its consumers keep polling for
  records that never come, so it runs until the per-test timeout (5 min). This is how it will fail on v1
  (K11), and it is the one expensive test in a run.

## Skipped on the reference (reported as no result)

- `Test848RegexBrokerResolves`: needs KIP-848 (`ConsumerGroupHeartbeat` v1, Kafka 4+).
- `TestConsumeRegexShareSkipsInternal`, `TestShareGroup`, `TestShareGroupAckOnClose`, `TestShareGroupETL`,
  `TestShareGroupOffsetsAdmin`: need share groups (`ShareFetch` v2, Kafka 4.2+).
- `TestIssueProduceBrokerTooOldFailsRecords`: needs a broker that no longer takes Produce v2.
- `TestOAuthAuth`, `TestSCRAMAuth`, `TestSCRAMAuthBadCredentials`: need SASL brokers
  (`KGO_TEST_OAUTH_SEEDS`, `KGO_TEST_SCRAM_SEEDS`); v1 has no SASL.

## Flakiness

Five full reference runs on 2026-12-08 on the build machine, each against a fresh Kafka 3.9.1, `MODE=reference`.
Durations 360 to 373 s (367, 360, 360, 365 and 373 s). Every run passed the same 147 tests, all of them in
`reference.pass`, and had the same failure (`TestTxnEtl`) and the same 10 skips. No test passed in some runs only.

## Against manifester (2026-12-16)

The broker serves ApiVersions, Metadata, FindCoordinator, DescribeCluster, CreateTopics,
DeleteTopics, CreatePartitions and the three config APIs; no Produce, Fetch, ListOffsets,
InitProducerId or group APIs yet.

How it was started, on the build machine, with pulicat's `cluster` table in the local Postgres
container (tables created beforehand, dropped afterwards; no AWS variable set):

```
PULICAT_BACKEND=postgres PULICAT_POSTGRES_URL=postgres://postgres:pulicat@localhost:5432/postgres \
PULICAT_META_TABLE=c14e-<run>-meta PULICAT_LOGLET_TABLE=c14e-<run>-log \
PULICAT_LISTEN=127.0.0.1:29051 PULICAT_ADMIN_LISTEN=127.0.0.1:29052 \
MDS_KAFKA_LISTEN=127.0.0.1:29092 MDS_KAFKA_ADVERTISED=localhost:29092 MDS_NUM_PARTITIONS=1 \
target/release/manifester serve --roles=broker,pulicat
```

Runs (`BOOTSTRAP_SERVERS=localhost:29092`):

1. `MODE=ceiling TEST_TIMEOUT=45s` on a fresh broker: all 147 names of `reference.pass`;
   passed 127, failed 20 (850 s).
2. The 127 in allow mode, same broker state: passed 127.
3. The 127 in allow mode, on a fresh broker: passed 127.
4. The 127 in allow mode against `127.0.0.1:1`, where nothing listens: passed 122.

`tests.allow` holds the 127. **122 of them never reach the broker**: they pass with no broker at
all (unit tests of encoders, balancers, rings, formatters, configs). One of the 122,
`TestUnknownGroupOffsetFetchPinned`, does connect, but only checks that an OffsetFetch does not
panic, which holds whatever the broker answers. Five need the broker and pass on it:

- `TestPing`: ApiVersions and Metadata.
- `TestIssue1034`: FindCoordinator v4 with three keys in one request.
- `TestIssue648`: a consumer of a missing topic sees UNKNOWN_TOPIC_OR_PARTITION from Metadata.
- `TestIssue810`: CreateTopics, regex topic discovery through Metadata, DeleteTopics.
- `TestIssue831`: CreateTopics and Metadata, then 500 records whose context is already canceled
  (no Produce is sent).

Why the other 20 fail, by missing API:

- Produce and InitProducerId (E15), 16 tests that time out at 45 s: `TestAddRemovePartitions`,
  `TestClient_Produce`, `TestClient_ProduceLargeMessages`, `TestConsumeMaxDecompressBatchBytes`,
  `TestDirectPartitionPurge`, `TestGroupSimple`, `TestHookPollStart`, `TestIssue325`,
  `TestIssue337`, `TestIssue434`, `TestIssue523`, `TestIssue769`, `TestIssue865`,
  `TestIssueFetchLargerThanBrokerMaxReadBytes`,
  `TestIssueProduceSyncManualPartitionNegativeDoesNotPanic`, `TestPooling`. They wait on
  InitProducerID.
- Produce and Fetch (E15, E16): `TestPauseIssue489`, `TestPauseIssueOct2023` (no records reach the consumer).
- Groups (E17): `TestGroupETL` (JoinGroup), `TestConsumeRegex` (expects `__consumer_offsets` in
  Metadata).

How franz-go treats the broker: it takes an ApiVersions answer without Produce (key 0) as "no
versions known" (`reqVersion` in `broker.go` tests `maxVersion(0) >= 0`), so it sends
unadvertised requests (InitProducerID, JoinGroup, OffsetFetch) anyway, at its own highest
version. The broker closes the connection for an unadvertised API, as Kafka does, and franz-go
reports "broker closed the connection immediately after a request was issued ... is SASL
missing?". This goes away once Produce is advertised.

## Against manifester with Produce (2026-12-18)

The broker now serves Produce (versions 3 to 11, listed from 0) and InitProducerId as well; Fetch,
ListOffsets and the group APIs are still not served. This section replaces the reasons above.

How it was started, on the build machine: pulicat on its `s3` backend in the local SeaweedFS, under
key prefixes of its own, and the broker's files in the same bucket under the new cluster's id. A
fresh cluster for every run; nothing to create beforehand:

```
PULICAT_BACKEND=s3 PULICAT_S3_ENDPOINT=http://localhost:8333 PULICAT_S3_BUCKET=pulicat \
PULICAT_STATIC_ACCESS_KEY=dummy PULICAT_STATIC_SECRET_KEY=dummysecret \
PULICAT_META_TABLE=compat-<run>-meta PULICAT_LOGLET_TABLE=compat-<run>-log \
PULICAT_LISTEN=127.0.0.1:39051 PULICAT_ADMIN_LISTEN=127.0.0.1:39052 \
MANIFESTER_METRICS_LISTEN=127.0.0.1:39093 \
MDS_KAFKA_LISTEN=[::]:39092 MDS_KAFKA_ADVERTISED=localhost:39092 MDS_NUM_PARTITIONS=1 \
MDS_S3_BUCKET=pulicat MDS_S3_ENDPOINT=http://localhost:8333 \
MDS_STATIC_ACCESS_KEY=dummy MDS_STATIC_SECRET_KEY=dummysecret \
target/release/manifester serve
```

Runs (`BOOTSTRAP_SERVERS=localhost:39092`), each on a fresh cluster:

1. `MODE=ceiling TEST_TIMEOUT=120s`: all 147 names of `reference.pass`; passed 131, failed 16.
2. The 131 in allow mode: passed 131.
3. The 131 in allow mode: passed 131.

`tests.allow` holds the 131: the 127 of before and four that produce:

- `TestClient_ProduceLargeMessages`: a record over the client's batch limit fails in the client, and
  a 10 MB record to a topic with `max.message.bytes` of 50 KB is answered MESSAGE_TOO_LARGE.
- `TestIssue769`: a record whose context is already canceled fails at once; a record is produced;
  after the client forgets its producer id, it asks InitProducerId again and the next record is
  produced.
- `TestIssueProduceSyncManualPartitionNegativeDoesNotPanic`: one record is produced, then a record
  for partition -1 fails without a panic.
- `TestIssue434`: records are produced to two topics and one topic is deleted; the test then
  checks that the deleted topic is missing from fetch answers. **It passes because Fetch is not
  served**, so no answer has the topic; the pass says nothing about Fetch.

Why the other 16 fail. Each produced what it needed without an error; none fails in Produce or
InitProducerId.

- Fetch and ListOffsets, 11 tests that wait for the records they produced:
  `TestAddRemovePartitions`, `TestConsumeMaxDecompressBatchBytes`, `TestDirectPartitionPurge`,
  `TestHookPollStart`, `TestIssue325`, `TestIssue337`, `TestIssue865`,
  `TestIssueFetchLargerThanBrokerMaxReadBytes`, `TestPauseIssue489`, `TestPauseIssueOct2023`,
  `TestPooling`.
- Groups, 4: `TestGroupETL`, `TestGroupSimple` and `TestIssue523` (JoinGroup: "broker is too
  old"), and `TestConsumeRegex` (expects `__consumer_offsets` in Metadata).
- Time, 1: `TestClient_Produce`. Fifty goroutines produce 20,000 records one at a time to one
  partition, with at most 5,000 bytes buffered in the client. Each answer waits for its file: 0.27 s
  on average from a file's first batch to its commit, 250 ms of it the wait for more batches. So the
  broker stored 18 batches a second: 1,662 in 90 s, at a steady rate. It did not finish within 120 s, nor within 5 minutes
  (run.sh's default), and it reported no error. On Kafka 3.9.1 it passes.

## Against manifester with Fetch and ListOffsets (2026-12-22)

The broker now serves Fetch (versions 4 to 17) and ListOffsets (0 to 9) as well; the group APIs
are still not served. This section replaces the reasons above.

Started as in the section above (pulicat on its `s3` backend in the local SeaweedFS, a fresh
cluster for every run, `MDS_NUM_PARTITIONS=1`). Runs (`BOOTSTRAP_SERVERS=localhost:39092`), each
on a fresh cluster:

1. `MODE=ceiling TEST_TIMEOUT=120s`: all 147 names of `reference.pass`; passed 142, failed 5
   (344 s).
2. The 142 in allow mode: passed 142 (168 s).
3. The 142 in allow mode: passed 142 (exit 0).

`tests.allow` holds the 142: the 131 of before and the 11 that waited for the records they
produced. Each consumes its partitions directly, with no group (`ConsumePartitions`,
`ConsumeTopics` or `AddConsumeTopics`), and checks what it reads:

- `TestAddRemovePartitions`, `TestDirectPartitionPurge`, `TestIssue325` (a topic added to a client
  that started with nothing to consume) and `TestIssue337` (only the partition asked is read).
- `TestConsumeMaxDecompressBatchBytes`: a batch that decompresses past the client's limit stops
  the partition until the client skips it.
- `TestIssueFetchLargerThanBrokerMaxReadBytes`: a fetch whose answer is larger than the client's
  `BrokerMaxReadBytes`.
- `TestHookPollStart`, `TestIssue865`, `TestPauseIssue489`, `TestPauseIssueOct2023` (pausing and
  resuming partitions) and `TestPooling`.

`TestIssue434` now passes with Fetch served: once its topic is deleted, no fetch answer has it.

Why the other 5 fail:

- Groups, 4: `TestGroupETL`, `TestGroupSimple` and `TestIssue523` (JoinGroup: "broker is too
  old"), and `TestConsumeRegex` (expects `__consumer_offsets` in Metadata).
- Too slow, 1: `TestClient_Produce`, as before. It timed out at 120 s.

## Against manifester with consumer groups (2026-12-23)

The broker now serves the classic group protocol as well: JoinGroup, SyncGroup, Heartbeat,
LeaveGroup, DescribeGroups, ListGroups, DeleteGroups, OffsetCommit, OffsetFetch and OffsetDelete,
with the groups in a second pulicat table. This section replaces the reasons above.

Started as in the section on Produce, with the `groups` table on its own key prefixes and ports,
and with more open files than the 256 that macOS gives a process started over ssh:

```
ulimit -n 65536
PULICAT_BACKEND=s3 PULICAT_S3_ENDPOINT=http://localhost:8333 PULICAT_S3_BUCKET=pulicat \
PULICAT_STATIC_ACCESS_KEY=dummy PULICAT_STATIC_SECRET_KEY=dummysecret \
PULICAT_META_TABLE=compat-<run>-meta PULICAT_LOGLET_TABLE=compat-<run>-log \
PULICAT_LISTEN=127.0.0.1:39051 PULICAT_ADMIN_LISTEN=127.0.0.1:39052 \
PULICAT_GROUPS_META_TABLE=compat-<run>-groups-meta PULICAT_GROUPS_LOGLET_TABLE=compat-<run>-groups-log \
PULICAT_GROUPS_LISTEN=127.0.0.1:39053 PULICAT_GROUPS_ADMIN_LISTEN=127.0.0.1:39054 \
MANIFESTER_METRICS_LISTEN=127.0.0.1:39093 \
MDS_KAFKA_LISTEN=[::]:39092 MDS_KAFKA_ADVERTISED=localhost:39092 MDS_NUM_PARTITIONS=1 \
MDS_S3_BUCKET=pulicat MDS_S3_ENDPOINT=http://localhost:8333 \
MDS_STATIC_ACCESS_KEY=dummy MDS_STATIC_SECRET_KEY=dummysecret \
target/release/manifester serve
```

Runs (`BOOTSTRAP_SERVERS=localhost:39092`), each on a fresh cluster:

1. `MODE=ceiling TEST_TIMEOUT=120s`, with the limit of 256 open files: all 147 names of
   `reference.pass`; passed 144, failed 3 (404 s).
2. to 4. The 145 in allow mode, with 65,536 open files: passed 145 each time (209, 208 and 211 s).

`tests.allow` holds the 145: the 142 of before and three group tests:

- `TestGroupSimple`: consumers in one group read every record of a topic once.
- `TestIssue523`: a group consumer that starts before its topic has records reads them.
- `TestGroupETL`: groups of consumers, with the range, cooperative-sticky and static-member
  assignors, read a topic and produce each record to the next topic, joining and leaving while they
  run, and every record arrives once. In run 1 it failed: the broker ran out of open files
  ("could not accept a connection error=Too many open files", 258 times in the 26 s the test ran)
  and its consumers stopped with "unable to join group session: UNKNOWN_MEMBER_ID". The broker
  held up to 335 files during the test in runs 2 to 4, so it needs a limit above 256. Its three
  KIP-848 subtests skip: the broker does not list ConsumerGroupHeartbeat.

Why the other 2 fail:

- A broker difference, 1: `TestConsumeRegex` expects `__consumer_offsets` in Metadata ("topic
  __consumer_offsets is not in metadata"); the broker never creates it (K14).
- Too slow, 1: `TestClient_Produce`, as before. It timed out at 120 s.

## Against manifester with retention and DeleteRecords (2026-12-30)

The broker now serves DeleteRecords (versions 0 to 2) as well, applies `retention.ms` and
`retention.bytes`, and deletes the files that no partition needs from S3 in background jobs. Nothing
changes for this suite: `tests.allow` keeps its 145 names, and the other 2 fail for the reasons in the
section above.

The broker of 8bf9a54 ran on the build VM (Linux, x86_64, 10 CPUs, 4.4 GB of memory), started as in
the section above with the listener on `[::]:39092`. Runs, each on a fresh cluster:

1. `MODE=ceiling`, with the default timeout of 5 minutes: all 147 names of `reference.pass`; passed
   145, failed 2 (574 s, with the clone and the first build).
2. The 145 in allow mode: passed 145 (201 s).
3. The 145 in allow mode with short job settings: passed 145 (202 s). SeaweedFS counted 182 deletes.
   The settings were `MDS_RETENTION_INTERVAL_MS=5000`, `MDS_PRODUCER_HISTORY_MS=30000`,
   `MDS_GC_DELAY_MS=30000` and `MDS_ORPHAN_SWEEP_DELAY_MS=60000`. With the default settings a file is
   deleted 10 minutes or more after it is no longer needed, which is longer than run 2.

- `TestConsumeRegex` fails with "topic __consumer_offsets is not in metadata" (K14).
- `TestClient_Produce` reaches the 5 minute timeout, as before.

No test of `pkg/kgo` sends DeleteRecords.
