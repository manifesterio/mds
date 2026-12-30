# librdkafka findings

## Version

librdkafka v2.16.0, commit c6c9973cf1b25394c58e0cade13a36f386856f77 (the newest non-RC tag; a lightweight tag).
Shallow clone in `target/compat/librdkafka/src`; `run.sh` refuses any other commit. Built with
`./configure --disable-ssl --disable-gssapi --disable-curl` (no SSL, no SASL, no OAuth OIDC), then
`make -j2 libs` and `make -j2 -C tests build`: 30 s, 72 MB. zstd was not picked up (no pkg-config) and
RapidJSON is not installed, so the C++ tests that need it skip. Nothing was installed.

## How to run

```
KAFKA_NUM_PARTITIONS=4 tools/kafka-reference.sh start   # the reference runs with 4 partitions, as librdkafka's CI does
tools/compat/librdkafka/run.sh                  # MODE=allow: only the names in tests.allow
MODE=reference tools/compat/librdkafka/run.sh   # every candidate; rewrites reference.pass
tools/kafka-reference.sh stop
```

- `BOOTSTRAP_SERVERS` (default `localhost:19092`) goes to `test.conf`; `TEST_TIMEOUT` is a hang guard per test
  number (default 900 s); `TEST_TIMEOUT_MULTIPLIER` is the runner's own per-test timeout multiplier.
- The runner picks tests by their four-digit number, so `run.sh` runs one number at a time with `-p1` and
  judges the names in that number's summary table. Logs: `target/compat/librdkafka/logs/<number>.log`.
- Quick mode (`-Q`) is not used: it skips every non-quick sub-test, so most tests pass vacuously
  (0045 passes in 0.4 s with `-Q` and takes 70 s without). An allow-list built with `-Q` proves little.
- The run fails on a failed test, an allowed name with no result (missing, skipped, crashed), and an
  allowed name that is not in `reference.pass`.

## Candidate set

201 registered tests: 76 local-only (`TEST_F_LOCAL`, no broker needed), 3 manual (`TEST_F_MANUAL`: 0190,
8000, 8001), 22 in `excluded.txt` (reasons there): 0097 SSL, 0126 OAuth, 0135 and 0142 SASL, 0101 needs a
multi-broker cluster, 0139 and 0150 mock cluster only, 13 share-group tests (0170 to 0185) that need Kafka
4.2, and 0102, which is flaky on the reference. 98 candidates remain (77 + 12 + 9: passed, failed, no result).

## Reference run (Kafka 3.9.1, num.partitions=4, DENY ACL on transactional ids)

Three full runs on 2026-12-07:

- Run 1, developer laptop: passed 77 (1226 s).
- Run 2, same laptop while under heavy load: passed 71 (3654 s).
- Run 3, otherwise idle build machine: passed 77 (1271 s), with exactly the same list as run 1.

The six tests that failed only in the loaded run (run 2) are timing-sensitive: 0038_performance,
0040_io_event, 0045_subscribe_many_updates, 0050_subscribe_adds, 0051_assign_adds, 0081_admin. Run the suite
on an idle machine. They stay in `reference.pass`.

Run 3 is the reference: passed 77, failed 12, no result 9. `reference.pass` is the 77.

With 1 partition, 10 extra tests failed with `Local: Unknown partition` (0012, 0015, 0018, 0022, 0029, 0054,
0056, 0057, 0082, 0122), which is why the reference uses 4 partitions.

Failures in run 3, by cause (12):

- **Transactions denied by the DENY ACL**: `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` ("Failed to find
  transaction coordinator"): 0055, 0061, 0103, 0129, 0137.
- **Needs `KAFKA_PATH` and `BROKERS`** (the tests run Kafka's own scripts): 0052 and 0077 fail with
  `KAFKA_PATH and BROKERS must be set`; 0109, 0115 and 0119 fail with `KAFKA_PATH must be set`.
- **Build without SSL**: 0064 sets `security.protocol=ssl`: `OpenSSL not available at build time`.
- **0113_cooperative_rebalance**: `Expecting consumer 1's assign_call_cnt to be 1 not: 3` against Kafka 3.9.1.

No result in run 3 (9, skipped):

- **No RapidJSON** (RapidJSON is deliberately not installed): 0053, 0098, 0110.
- **Scenario `noautocreate`** (needs a broker with auto-create off): 0045 topic_remove and
  non_exist_and_partchange, 0107, 0111.
- **Known issue flags** (skipped by the runner): 0028, 0047.

## Flakiness

Five full reference runs on 2026-12-08 on the build machine, each against a fresh Kafka 3.9.1 with
`num.partitions=4`, `MODE=reference`. Durations 1212 to 1234 s (1223, 1212, 1234, 1213 and 1234 s). Every run
passed the same 77 tests, all of them in `reference.pass`, and had the same 12 failures and 9 tests with no result.
No test passed in some runs only. `0049_consume_conn_close` timed out once in an earlier ceiling run on the same
machine and passed in all five of these runs, so it stays in the ceiling.

## Against manifester (2026-12-16)

The broker serves ApiVersions, Metadata, FindCoordinator, DescribeCluster, CreateTopics,
DeleteTopics, CreatePartitions and the three config APIs; no Produce, Fetch, ListOffsets,
InitProducerId or group APIs yet.

Started on the build machine with both roles, pulicat's `cluster` table in the local Postgres
container, and `MDS_NUM_PARTITIONS=4` on a fresh cluster (see franz-go's FINDINGS.md for the full
command; tables created beforehand and dropped afterwards):

```
PULICAT_BACKEND=postgres PULICAT_POSTGRES_URL=postgres://postgres:pulicat@localhost:5432/postgres \
PULICAT_META_TABLE=c14e-<run>-meta PULICAT_LOGLET_TABLE=c14e-<run>-log \
PULICAT_LISTEN=127.0.0.1:29051 PULICAT_ADMIN_LISTEN=127.0.0.1:29052 \
MDS_KAFKA_LISTEN=[::]:29092 MDS_KAFKA_ADVERTISED=localhost:29092 MDS_NUM_PARTITIONS=4 \
target/release/manifester serve --roles=broker,pulicat
```

Every name of `reference.pass` was run once (`BOOTSTRAP_SERVERS=localhost:29092`). The 18 whose
sources do little or no producing ran with `TEST_TIMEOUT=240`; the other 59 with `TEST_TIMEOUT=30`
(the hang guard per test number; the runner's own timeouts apply inside it); the broker listened
on 127.0.0.1 then. Six passed. The six then passed three times in a row with the listener on `[::]`
(IPv4 and IPv6), twice on one cluster and once on a fresh one; the last run was `run.sh` in
MODE=allow, exit 0. `tests.allow` holds the six:

- `0002_unkpart`: Metadata gives 4 partitions, so producing to partition 9 fails in the client
  with "unknown partition", as the test expects.
- `0016_client_swname`: Metadata with three client software names (the JMX check is skipped: no
  `KAFKA_PATH`).
- `0035_api_version`: ApiVersions and Metadata.
- `0063_clusterid`: cluster id and controller id from Metadata, and none for a client that skips
  ApiVersions.
- `0068_produce_timeout`: auto-creates its topic through Metadata, then expects 10 messages to
  time out. **They time out here because the broker does not serve Produce**, not because of the
  delay the test sets up; the pass says nothing about Produce.
- `0123_connections_max_idle`: the client closes an idle connection after 5 s.

Why the other 71 fail, by missing API (first cause in each log):

- Produce (E15), most of them: the client logs "No viable ProduceRequest ApiVersions (v0..10)
  supported by broker" and its messages time out or the test fails waiting for delivery reports.
  This includes 0021, 0044 and 0057, which pass their Metadata and invalid-topic checks first.
- Fetch and ListOffsets (E16): 0067_empty_topic and the consume-only steps after producing.
- Groups (E17): the 0045 tests ("JoinGroup failed: Required feature not supported by broker"),
  0069, 0099, 0140 and every subscribe or commit test.
- `0081_admin` passes its CreateTopics (four variants), DeleteTopics and CreatePartitions
  subtests on manifester, then fails at CreateAcls with `_UNSUPPORTED_FEATURE`; ACLs are never
  served, so this test cannot pass on manifester.
- `0075_retry` (no result at 240 s): it creates its topic and then produces.

Listen on IPv6 too when the clients are told `localhost`. With the listener on 127.0.0.1 only,
librdkafka's first attempt goes to `::1`, is refused, and it logs "Connect to ipv6#[::1]:29092
failed" and "1/1 brokers are down" before it connects over IPv4. Tests that fail on any client
error then fail at random: in two repeat runs `0002_unkpart` failed both times on that error,
`0063_clusterid` once (no cluster id within 2 s) and `0123_connections_max_idle` twice (no idle
disconnect seen). That is the test setup, not the broker.

## Against manifester with Produce (2026-12-18)

The broker now serves Produce (versions 3 to 11, listed from 0) and InitProducerId as well; Fetch,
ListOffsets and the group APIs are still not served. This section replaces the reasons above.

Started as in franz-go's FINDINGS.md (pulicat on its `s3` backend in the local SeaweedFS, a fresh
cluster for every run), with `MDS_NUM_PARTITIONS=4` and the listener on `[::]:39092`.

Runs (`BOOTSTRAP_SERVERS=localhost:39092`), each on a fresh cluster:

1. `MODE=ceiling TEST_TIMEOUT=240`: all 77 names of `reference.pass`; passed 8, failed 65, no
   result 4 (about 8 minutes).
2. The 8 in allow mode: passed 8.
3. The 8 in allow mode: passed 8.

`tests.allow` holds the 8: the 6 of before and two more.

- `0001_multiobj`: creates and destroys five producers, each of which produces one message. It
  checks no delivery, so the pass says nothing about Produce.
- `0075_retry`: Metadata sent again after a socket delayed by 3 s times out. It produces nothing.
  It had no result at 240 s on 2026-12-16 and passes in 16 s now; why it hung then is not known.
- `0068_produce_timeout` still passes: its 10 messages time out behind the delay the test puts on
  the socket, which is what it checks.

**librdkafka cannot produce to this broker until Fetch is served.** It writes record batches
(message format v2) only when the broker lists Produce from 3 and Fetch from 4
(`RD_KAFKA_FEATURE_MSGVER2` in `src/rdkafka_feature.c`, alike in 2.11.0 and 2.16.0). Fetch is not
listed yet, so it sends Produce v10 with a message set of format v0. Kafka 3.9.1 refuses such a
request with INVALID_RECORD for each partition (read from its `ProduceRequest`, not run); it never
gets one from librdkafka, because it lists Fetch. The broker refuses it too, but how depends on the bytes, because it reads them as v2 batch
headers:

- INVALID_RECORD (87), as 3.9.1 answers: 7 tests (0003, 0008, 0011, 0012, 0054, 0059, 0092).
- TRANSACTIONAL_ID_AUTHORIZATION_FAILED (53), which librdkafka treats as fatal: 38 tests (0013,
  0014, 0015, 0017, 0018, 0019, 0020, 0021, 0022, 0026, 0029, 0030, 0031, 0033, 0034, 0036, 0038,
  0041, 0042, 0044, 0049, 0050, 0051, 0056, 0060, 0076, 0082, 0088, 0089, 0090, 0091, 0093, 0112,
  0118, 0122, 0125, 0130, 0132). **A bug.** The request has no transactional id, but the broker
  takes the transactional bit from bytes 21 and 22 of each message, where a v0 message holds the
  end of its key length and the first byte of its key (`t`, 0x74, has the bit). 3.9.1 never counts
  a v0 message as transactional.
- The connection closed: 10 tests (0005, 0007, 0039, 0048, 0057, 0065, 0070, 0073, 0085, 0086).
  **A bug.** A v0 message shorter than a v2 batch header (61 bytes) cannot be decoded, and the
  broker closes the connection on a request it cannot decode; 3.9.1 answers INVALID_RECORD.
- `0127_fetch_queue_backoff` waits 60 s in its first flush and logs no error.

The smallest reproduction, with librdkafka 2.11.0's `examples/rdkafka_performance` (built with the
same `configure` flags) against a fresh broker:

```
rdkafka_performance -P -t T -b localhost:39092 -c 1 -z none -X enable.idempotence=false -k t -s 40
    # TRANSACTIONAL_ID_AUTHORIZATION_FAILED
... -k a -s 40   # INVALID_RECORD
... -k t -s 10   # "Disconnected": the broker closed the connection
```

Each v0 set that the broker reads as a batch also logs `batch.crc=... computed=...` at ERROR from
the protocol decoder: 82,963 lines in the ceiling run.

**Both bugs and the ERROR lines are fixed since these runs.** The protocol decoder now reads an
entry of a message set by its magic byte, as 3.9.1's `ByteBufferLogInputStream` does: an entry of
format 0 or 1 is a batch with no producer and no attributes, whatever its length, so it is never
transactional and the request decodes; the produce handler, like 3.9.1's
`RequestUtils.hasTransactionalRecords`, looks only at the first batch of each partition for the
transactional bit; and the partition answers INVALID_RECORD. A bad CRC and a snappy block that does
not decompress log at DEBUG. The three commands above, and `-c 10 -k t -s 10` (a set of 10
messages), against a fresh broker built from the fix: each answered "Broker failed to validate
record" (INVALID_RECORD), no connection closed, and the broker logged nothing at WARN or ERROR. The
suite was not run again, so the counts above are those of the runs with the bugs.

Why the rest fail, apart from producing:

- Groups, 10: the 0045 tests (no assignment), 0040, 0069, 0083, 0084 and 0094 (JoinGroup:
  "Required feature not supported by broker"), 0099 and 0140 (committed offsets).
- ListOffsets and Fetch, 2: 0067_empty_topic and 0114_sticky_partitioning.
- `0081_admin` fails at CreateAcls, as before; ACLs are never served.

### Compression with librdkafka 2.11

librdkafka 2.11.0 (commit c56a3e68483ae33622901988ab9c4085f0785c3c, cloned under `target/` and
built with the same `configure` flags) compresses a batch only when the broker lists Produce from
version 0 (`rd_kafka_msgset_writer_select_MsgVersion` in `src/rdkafka_msgset_writer.c`). Its ApiVersions log
against the broker shows `ApiKey Produce (0) Versions 0..11`, and `rdkafka_performance -z gzip`,
`-z snappy` and `-z lz4` each sent its message set compressed ("Produce MessageSet with 20
message(s) ... gzip"). No compressed batch was stored, because the sets are of format v0 (see
above), so the codec of a stored batch could not be read. That check waits for Fetch.

## Against manifester with Fetch and ListOffsets (2026-12-22)

The broker now serves Fetch (versions 4 to 17) and ListOffsets (0 to 9) as well; the group APIs
are still not served. This section replaces the reasons above.

**librdkafka now writes record batches.** The broker lists Fetch from version 4, so librdkafka
turns on message format v2 and produces record batches, compressed when it is told to: the tests
that failed on INVALID_RECORD, TRANSACTIONAL_ID_AUTHORIZATION_FAILED or a closed connection in the
section above now produce without an error, and `0017_compression` writes compressed batches and
reads them back.

Started as in franz-go's FINDINGS.md (pulicat on its `s3` backend in the local SeaweedFS, a fresh
cluster for every run), with `MDS_NUM_PARTITIONS=4` and the listener on `[::]:39092`. Runs
(`BOOTSTRAP_SERVERS=localhost:39092`), each on a fresh cluster:

1. `MODE=ceiling TEST_TIMEOUT=240`: all 77 names of `reference.pass`; passed 37, failed 33, no
   result 7 (849 s).
2. The 37 in allow mode: passed 37 (240 s).
3. The 37 in allow mode: passed 37 (exit 0).

`tests.allow` holds the 37: the 8 of before and 29 more. None of them uses a group.

- Produce: `0003_msgmaxsize`, `0005_order`, `0007_autotopic`, `0008_reqacks`, `0021_rkt_destroy`,
  `0039_event_dr`, `0044_partition_cnt`, `0048_partitioner`, `0057_invalid_topic`, `0065_yield`,
  `0086_purge_remote`, `0088_produce_metadata_timeout` and `0114_sticky_partitioning`.
- Produce, then read back with the simple consumer or an assigned partition:
  `0012_produce_consume`, `0013_null_msgs`, `0017_compression`, `0022_consume_batch`,
  `0036_partial_fetch`, `0038_performance`, `0041_fetch_max_bytes`, `0070_null_empty`,
  `0073_headers` and `0085_headers`.
- ListOffsets, seeks and offset resets: `0015_offsets_seek`, `0031_get_offsets` (the watermarks
  and offsets for times), `0034_offset_reset`, `0054_offset_time`, `0059_bsearch` (a binary
  search by timestamp) and `0112_assign_unknown_part`.

Why the other 40 fail:

- Groups, 38. A consumer with a `group.id` asks the group coordinator for its committed offsets
  (OffsetFetch) even when it assigns its partitions itself, and a subscribing one sends JoinGroup;
  both answer "Required feature not supported by broker", or the test times out waiting for an
  assignment: 0014, 0018, 0019, 0020, 0026, 0029, 0030, 0033, 0040, 0042, the three 0045 tests,
  0049, 0050, 0051, 0056, 0060, 0067, 0069, 0076, 0082, 0083, 0084, 0089, 0090, 0091, 0092,
  0093, 0094, 0099, 0118, 0122, 0125, 0127, 0130, 0132 and 0140. 0076, 0090 and 0094 produce
  without an error first; only their check of the messages needs a group.
- A broker difference, 1: `0011_produce_batch` produces to a topic with `cleanup.policy=compact`
  without keys and expects 10 messages refused with INVALID_RECORD, as 3.9.1 refuses a record with
  no key on a compacted topic. The broker stores them: compaction is not built (K13), and nothing
  checks keys until it is. Its other sub-tests pass.
- ACLs, 1: `0081_admin` fails at CreateAcls, as before.

## Against manifester with consumer groups (2026-12-23)

The broker now serves the classic group protocol as well: JoinGroup, SyncGroup, Heartbeat,
LeaveGroup, DescribeGroups, ListGroups, DeleteGroups, OffsetCommit, OffsetFetch and OffsetDelete.
This section replaces the reasons above.

Started as in franz-go's FINDINGS.md (its section on consumer groups: pulicat on its `s3` backend
in the local SeaweedFS with the `cluster` and `groups` tables, a fresh cluster for every run, 65,536
open files), with `MDS_NUM_PARTITIONS=4` and the listener on `[::]:39092`. Runs
(`BOOTSTRAP_SERVERS=localhost:39092`), each on a fresh cluster:

1. `MODE=ceiling TEST_TIMEOUT=240`: all 77 names of `reference.pass`; passed 75, failed 2
   (1,281 s).
2. The 75 in allow mode: passed 75 (1,257 s).
3. The 75 in allow mode: passed 75 (1,258 s).

`tests.allow` holds the 75: the 37 of before and the 38 that needed a group.

- Group membership and rebalances (JoinGroup, SyncGroup, Heartbeat, LeaveGroup), 23:
  `0018_cgrp_term`, `0020_destroy_hang`, `0026_consume_pause`, `0033_regex_subscribe`,
  `0040_io_event`, `0042_many_topics`, `0045_resubscribe_with_regex`,
  `0045_subscribe_many_updates`, `0045_subscribe_update`, `0049_consume_conn_close`,
  `0050_subscribe_adds`, `0051_assign_adds`, `0056_balanced_group_mt`, `0060_op_prio`,
  `0069_consumer_add_parts`, `0083_cb_event`, `0084_destroy_flags`, `0089_max_poll_interval`,
  `0091_max_poll_interval_timeout`, `0093_holb_consumer`, `0118_commit_rebalance`,
  `0122_buffer_cleaning_after_rebalance` and `0132_strategy_ordering`.
- Committed offsets and their metadata (OffsetCommit, OffsetFetch), 6: `0014_reconsume_191`,
  `0029_assign_offset`, `0030_offset_commit`, `0099_commit_metadata`, `0130_store_offsets` and
  `0140_commit_metadata`.
- Listing and describing groups, 1: `0019_list_groups`.
- Produce, then read back with a consumer that has a `group.id`, 8: `0067_empty_topic`,
  `0076_produce_retry`, `0082_fetch_max_bytes`, `0090_idempotence`, `0092_mixed_msgver`,
  `0094_idempotence_msg_timeout`, `0125_immediate_flush` and `0127_fetch_queue_backoff`.

Why the other 2 fail:

- A broker difference, 1: `0011_produce_batch` expects records with no key on a compacted topic
  to be refused with INVALID_RECORD; compaction is not built (K13), as before.
- A broker difference, 1: `0081_admin` fails at CreateAcls; ACLs are never served.

## Against manifester with retention and DeleteRecords (2026-12-30)

The broker now serves DeleteRecords (versions 0 to 2) as well, applies `retention.ms` and
`retention.bytes`, and deletes the files that no partition needs from S3 in background jobs. Nothing
changes for this suite: `tests.allow` keeps its 75 names, and the other 2 fail for the reasons in the
section above.

The broker of 8bf9a54 ran on the build VM (Linux, x86_64, 10 CPUs, 4.4 GB of memory), started as in
the section above with `MDS_NUM_PARTITIONS=4`. Runs, each on a fresh cluster:

1. `MODE=ceiling`: all 77 names of `reference.pass`; passed 75, no result 2 (1,329 s, with the clone
   and the build).
2. The 75 in allow mode: passed 75 (1,232 s).

SeaweedFS counted no deletes in either run, so this suite says nothing about the deletes from S3. The
runs of franz-go and kafka-java with short job settings do.

`0011_produce_batch` ("invalid_record_fail_cnt == 10", compaction, K13) and `0081_admin` (CreateAcls,
`_UNSUPPORTED_FEATURE`) count as "no result" and not as failed. After the failed assertion the runner
finds 3 threads of the library still active and aborts, before it prints the table that `run.sh`
reads.

**DeleteRecords works with librdkafka.** `0081_admin` has a DeleteRecords part, but the test stops at
CreateAcls before it. That part was run on its own, on the broker of run 1:

```
TESTS=0081 SUBTESTS=do_test_DeleteRecords ./test-runner -p1 -L    # in target/compat/librdkafka/src/tests
```

It passed all 4 times that the test calls it. It deletes to the end and to offset 50 of 100, and asks
for two offsets out of range, which are answered OFFSET_OUT_OF_RANGE. It then reads the low and the
high watermark of each partition. The name `0081_admin` stays off the list, because the whole test
cannot pass without ACLs.
