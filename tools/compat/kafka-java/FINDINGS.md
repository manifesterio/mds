# kafka-java findings

## Version

Apache Kafka **3.9.1** source (tag `3.9.1`, commit `f745dfdcee2b9851204ddbbcd423626ab87294bc`),
shallow-cloned into `target/compat/kafka-java/src`; `run.sh` refuses a clone at any other commit.
`harness.patch` is applied to that clone once. JDK 17 (Homebrew `openjdk@17`, 17.0.21); Gradle 8.10.2
through the repository's wrapper; Scala 2.13.15.

## How to run

```
tools/kafka-reference.sh start
JAVA_HOME=/opt/homebrew/opt/openjdk@17 tools/compat/kafka-java/run.sh                 # MODE=allow
MODE=ceiling JAVA_HOME=... tools/compat/kafka-java/run.sh     # only the classes of reference.pass; every name in it must pass
MODE=reference JAVA_HOME=... tools/compat/kafka-java/run.sh   # every candidate class; rewrites reference.pass
tools/kafka-reference.sh stop
```

- `BOOTSTRAP_SERVERS` (default `localhost:19092`) reaches the tests as the environment variable
  `EXTERNAL_BOOTSTRAP`. `CLASS_TIMEOUT` is the time allowed for one class (default 900 s).
  `GRADLE_HEAP` is the Gradle daemon's heap (default 1g); the test JVM keeps Kafka's own 2g.
- `run.sh` builds the test classes once, then runs each class in its own Gradle invocation
  (`--max-workers=2`, one test fork), so a hang costs one class. Gradle's home and caches are under
  `target/compat/kafka-java/`; per-class logs and JUnit XML are in `target/compat/kafka-java/logs/`.
- Names are `Class.method`. A method passes when every variant that ran passed; skipped variants are
  ignored. The run fails on any failure, on an allowed test with no result, on an allowed name that is
  not in `reference.pass`, and on an allowed name that is in `excluded.txt`.
  With an empty `tests.allow`, MODE=allow runs nothing and exits 0.
- A class that runs out of time leaves no result at all (Gradle writes a class's XML when it ends).

## What harness.patch does

It makes Kafka's integration-test harness use the running broker instead of embedded ones, when
`EXTERNAL_BOOTSTRAP` is set:

- `bootstrapServers()` returns the external address; no embedded brokers, controller or quorum start.
- Topics are created and deleted through the admin client, in both helpers the tests use
  (`KafkaServerTestHarness.createTopic` and `TestUtils.createTopicWithAdmin`). Every topic is created
  with one replica, because the reference is one node, and a manual replica assignment is mapped to
  that node. Creation waits until every partition has a leader. Every test deletes all topics before it
  starts, because the broker outlives the test.
- Topic creation waits for visibility. Right after a create, the broker can answer the describe call with
  UnknownTopicOrPartition, which failed some tests before they began. Both creation helpers now poll
  describeTopics, treat that error as "not visible yet", and wait up to 30 s until every partition has a
  leader.
- Topic creation then waits until every leader answers ListOffsets. The broker names a leader in its
  metadata before that leader takes requests. A producer that sent in between had its first batch refused
  with NOT_LEADER_OR_FOLLOWER and a later batch stored, then got OUT_OF_ORDER_SEQUENCE_NUMBER until the
  test timed out.
- Each test gets its own default consumer group id, and consumers close with a 5 s timeout so they
  leave their group.
- A JUnit extension skips the variants that cannot run: ZooKeeper quorums and the KIP-848 consumer
  group protocol. A 90 s default timeout stops a hung test.
- Nothing is changed in what the tests assert.

## Candidate set

82 classes: every non-abstract class under `core/src/test/scala/integration` (95 files; 13 are
abstract bases or traits). `excluded.txt` leaves out 39 classes, so 43 are run:

- 11 start their own cluster or use no broker (`KRaftClusterTest`, `DelayedFetchTest`,
  `DelayedRemoteFetchTest`, `RaftClusterSnapshotTest`, `MetadataVersionIntegrationTest`,
  `ProducerIdsIntegrationTest`, `KafkaServerKRaftRegistrationTest`, `ZkMigration*`,
  `ProducerCompressionTest`, `DynamicBrokerReconfigurationTest`).
- 3 have no tests (`AbstractAuthorizerIntegrationTest`, `FixedPortTestUtils`, `IntegrationTestUtils`).
- 25 need TLS or SASL, delegation tokens, Kerberos or OAuth: "needs TLS or SASL, not served for now".
  11 of them hit `CLASS_TIMEOUT` before they were excluded.

Three methods are excluded as well, because they are flaky on Kafka 3.9.1 (see Flakiness). The class still runs; a
method in `excluded.txt` is never counted as a pass. `PlaintextConsumerTest.testConsumeMessagesWithLogAppendTime`: it compares the broker's LogAppendTime with the test JVM clock in a window of about 11 ms,
and the broker runs in the Podman VM. The two `PlaintextProducerSendTest` `...WithLogAppendTime` methods time out
after 90 s in some runs.

`MirrorMakerIntegrationTest` stays in: its tests use the external broker. A few classes mix a handful
of passes with failures that need embedded brokers (`ConsumerBounceTest`,
`ConsumerWithLegacyMessageFormatIntegrationTest`, `ListOffsetsIntegrationTest`, `RemoteTopicCrudTest`).

## Reference runs (Kafka 3.9.1, default broker settings)

First build of the test classes: 176 s (includes the Gradle download); 6 to 43 s later.
`target/compat/kafka-java` is 1.1 GB. Machine: MacBook Air, arm64, 8 GiB, Podman VM running.

| Run | Passed | Failed | Skipped | Excluded | Classes with no result | Duration |
| --- | --: | --: | --: | --: | --: | --: |
| 1 | 116 | 276 | 16 | 1 | 0 | 805 s (13 min) |
| 2 | 116 | 277 | 16 | 0 | 0 | 1040 s (17 min) |

Counts are methods. `reference.pass` had 116 names, identical in the two runs; it has 117 now (see Flakiness). (Run 2 failed the excluded method, so
it shows as a failure there; `run.sh` now reports it as excluded whatever its outcome. The pass lists do
not depend on this.) Before the replica fix and the exclusions, the full 82-class
suite passed 159 methods in 109 minutes; 64 of those were classes that never use the broker.

The 117 passes are the `PlaintextConsumer*` classes (84 methods), `PlaintextProducerSendTest` (14),
`ProducerFailureHandlingTest` (7), `RemoteTopicCrudTest` (5), `MirrorMakerIntegrationTest` (3),
`ConsumerWithLegacyMessageFormatIntegrationTest` (2), `ConsumerBounceTest` (1) and
`ListOffsetsIntegrationTest` (1).

`PlaintextConsumerSubscriptionTest` and `PlaintextConsumerAssignorsTest` take between 10 and 270 s from
run to run (session timeouts), so a slower machine could lose them to `CLASS_TIMEOUT`.

## Failures, by cause

Failed test runs (a method has several variants), from run 2.

| Cause | Runs | Note |
| --- | --: | --- |
| The test needs the embedded brokers (`brokers.head`, `killBroker`, `zkClient`, `controllerServer`, rebootstrap, JMX) | about 200 | Not applicable to an external broker. 174 are `head of empty ArrayBuffer` in 9 classes; the rest are null pointers on the quorum and `None.get`. |
| Transactional ids are denied by the reference's ACL | 24 | By design: the reference answers `TRANSACTIONAL_ID_AUTHORIZATION_FAILED`, as the manifester broker does. |
| The test sets up an ACL authorizer on the embedded brokers | 20 | `TopicAuthorizationException` (16, `PlaintextEndToEndAuthorizationTest`) and `GroupAuthorizationException` (4). |
| Tiered storage is off | 17 | `RemoteTopicCrudTest`. |
| The session timeout is below the broker's `group.min.session.timeout.ms` (6 s) | 6 | `PlaintextConsumerPollTest`, `PlaintextConsumerSubscriptionTest`, `PlaintextConsumerTest`. The Kafka test broker lowers the setting; the reference does not. |
| The test builds a topic with a manual assignment itself | 1 | `ProducerSendWhileDeletionTest`; it does not go through the patched helpers. |
| Other single assertions | about 15 | For example `LogAppendTimeTest`, `BrokerApiVersionsCommandTest`, `ProducerFailureHandlingTest` (needs auto-create off), `EndToEndClusterIdTest`. |

## Stability check after the visibility wait

Two reference runs in a row, each against a fresh Kafka 3.9.1, with the old `CLASS_TIMEOUT` of 360 s:

- Run 1: 1342 s, exit 1. `PlaintextConsumerAssignorsTest` ran out of `CLASS_TIMEOUT` (361 s, no result), so its
  6 names were missing.
- Run 2: 1059 s, exit 1.

## Flakiness

Five full reference runs on 2026-12-08, each against a fresh Kafka 3.9.1, `MODE=reference`, `CLASS_TIMEOUT=900`.
Durations 821 to 1174 s (873, 1088, 821, 1174 and 876 s); every run exited 0.

- 117 methods passed in all 5 runs: the 116 that were in `reference.pass` and
  `PlaintextConsumerFetchTest.testLowMaxFetchSizeForRequestAndPartition`. All 117 are in `reference.pass`.
- 2 methods passed in some runs only, each failing with `java.util.concurrent.TimeoutException: ... timed out
  after 90 seconds`: `PlaintextProducerSendTest.testSendCompressedMessageWithLogAppendTime` passed 3 of 5 and
  `PlaintextProducerSendTest.testSendNonCompressedMessageWithLogAppendTime` passed 2 of 5. They are in
  `excluded.txt` and in no allow-list.
- No class timed out at 900 s, so that is the default `CLASS_TIMEOUT`.

A test enters `reference.pass` only if it passed every measured run.

## Against manifester (2026-12-16)

The broker serves ApiVersions, Metadata, FindCoordinator, DescribeCluster, CreateTopics,
DeleteTopics, CreatePartitions and the three config APIs; no Produce, Fetch, ListOffsets,
InitProducerId or group APIs yet. It was started as for librdkafka (see its FINDINGS.md), with
`MDS_NUM_PARTITIONS=1`, pulicat's `cluster` table in the local Postgres container, and the Podman
VM running (Gradle heap 1g).

Runs (`BOOTSTRAP_SERVERS=localhost:29092`):

1. 23 names whose source neither produces nor consumes before its assertion, method by method
   (Gradle `--tests Class.method`), three times: on a fresh broker, again on another fresh one,
   and once more on that one. 11 passed every time.
2. `run.sh` in MODE=allow with those 11: it runs their 6 classes whole (93 methods, 722 s, exit 0)
   and three more names of `reference.pass` passed.
3. `run.sh` in MODE=ceiling on a fresh broker: every name of `reference.pass` (15 classes, 795 s).
   14 passed: the 11 and the three new ones, which then passed a third time on their own.
4. After `remote.storage.enable=true` came to answer INVALID_CONFIG as 3.9.1 does (same day), the
   other four `RemoteTopicCrudTest` methods, method by method, three times (twice on one fresh
   broker, once on another): all four passed every time.

`tests.allow` holds the 18:

- Metadata and CreateTopics: `PlaintextConsumerTest.testPartitionsFor`,
  `testPartitionsForAutoCreate` (Metadata auto-creates the topic), `testPartitionsForInvalidTopic`
  (INVALID_TOPIC_EXCEPTION), `ProducerFailureHandlingTest.testInvalidPartition` (the producer times
  out waiting for partition 1 of a one-partition topic),
  `PlaintextConsumerSubscriptionTest.testSubscribeInvalidTopic`, and
  `RemoteTopicCrudTest.testClusterWithoutTieredStorageStartsSuccessfullyIfTopicWithTieringDisabled`
  (creates a topic with `remote.storage.enable=false` and describes its configs).
- CreateTopics refusing remote storage with 3.9.1's INVALID_CONFIG and message:
  `RemoteTopicCrudTest.testCreateCompactedRemoteStorage`,
  `testCreateRemoteTopicWithInvalidRetentionSize`, `testCreateRemoteTopicWithInvalidRetentionTime`
  and `testEnableRemoteLogWhenSystemRemoteStorageIsDisabled`. They expect an
  InvalidConfigurationException and do not check which rule refused it; on 3.9.1 with tiered
  storage off, and on manifester, the answer is the tiering message.
- **Talk to the broker only to create and delete the test's topics**; the assertion is about the
  client: `PlaintextConsumerTest.testNullGroupIdNotSupportedIfCommitting`,
  `testPositionWithErrorConnectionRespectsWakeup` (its consumer uses `localhost:12345`),
  `PlaintextProducerSendTest.testWrongSerializer`, `ProducerFailureHandlingTest.testWrongBrokerList`
  and `MirrorMakerIntegrationTest.testCommitOffsetsThrowTimeoutException` (a 1 ms API timeout).
- **Pass without Produce, for a reason other than the one they test**:
  `PlaintextProducerSendTest.testFlush` (it checks that every send is done after `flush()`; here
  each one completes at once with UnsupportedVersionException), and
  `testValidBeforeAndAfterTimestampsAtThreshold` and `testValidBeforeAndAfterTimestampsWithinThreshold`
  (they create a topic with `message.timestamp.before.max.ms` or `after.max.ms` and check only that
  `send()` does not throw).

Two methods outside `reference.pass` also passed (`ProducerFailureHandlingTest.testNonExistentTopic`,
`testTooLargeRecordWithAckOne`); they are not allowed.

Why the other 99 of `reference.pass` fail, by missing API (first error of each):

- Produce (E15): the `PlaintextProducerSendTest` and `ProducerFailureHandlingTest` methods that
  wait for an acknowledgement, and every consumer test that produces its records first
  ("The node does not support PRODUCE").
- ListOffsets and Fetch (E16):
  `ConsumerWithLegacyMessageFormatIntegrationTest`, `ListOffsetsIntegrationTest`
  ("The node does not support LIST_OFFSETS"), `PlaintextConsumerTest.testPositionRespectsTimeout`
  and `testPositionRespectsWakeup`.
- Groups (E17): subscribe and commit tests (JoinGroup, OFFSET_COMMIT, OffsetFetch),
  `PlaintextConsumerTest.testListTopics` (expects 5 topics, one of them `__consumer_offsets`; gets 4)
  and `ProducerFailureHandlingTest.testCannotSendToInternalTopic` (`__consumer_offsets` is not in
  Metadata).

A failing class fails fast here (most in 4 to 20 s); `PlaintextProducerSendTest` (456 s) and
`RemoteTopicCrudTest` (65 s) wait out the 90 s test timeout in some methods, so MODE=allow, which
runs whole classes, stays well inside `CLASS_TIMEOUT`. The last MODE=allow run, with the 18 names on
a fresh broker, took 586 s and exited 0.

## Against manifester with Produce (2026-12-18)

The broker now serves Produce (versions 3 to 11, listed from 0) and InitProducerId as well; Fetch,
ListOffsets and the group APIs are still not served. This section replaces the reasons above.

Started as in franz-go's FINDINGS.md (pulicat on its `s3` backend in the local SeaweedFS, a fresh
cluster for every run), with `MDS_NUM_PARTITIONS=1`, the Podman VM running and the Gradle heap at
1g.

Runs (`BOOTSTRAP_SERVERS=localhost:39092`), each on a fresh cluster:

1. `MODE=ceiling`: the 15 classes of `reference.pass` (1,255 s). 30 of its 117 names passed: the
   18 of before and 12 more. No name outside `reference.pass` passed.
2. `run.sh` in allow mode with the 30 names (it runs their 6 classes whole, 92 methods): exit 0.
   One name outside the list passed as well: `testClose` (see below).
3. The same: exit 0.

`tests.allow` holds the 30. The 12 new ones produce and check the answer:

- `PlaintextProducerSendTest`: `testAutoCreateTopic` (the first record of an auto-created topic is
  at offset 0), `testSendOffset` (offsets 0, 1, 2, ... in the callbacks),
  `testSendCompressedMessageWithCreateTime` (gzip) and `testSendNonCompressedMessageWithCreateTime`
  (offsets and CreateTime timestamps), `testBatchSizeZeroNoPartitionNoRecordKey`,
  `testNonBlockingProducer`, `testSendRecordBatchWithMaxRequestSizeAndHigher` (a batch of exactly
  the default `max.message.bytes` is stored; a record one byte larger fails with
  RecordTooLargeException) and `testSendWithInvalidBeforeAndAfterTimestamp` (INVALID_TIMESTAMP
  outside `message.timestamp.before.max.ms` or `after.max.ms`).
- `ProducerFailureHandlingTest`: `testPartitionTooLargeForReplicationWithAckAll` and
  `testResponseTooLargeForReplicationWithAckAll` (a record just within the topic's
  `max.message.bytes` is stored with acks all), `testSendAfterClosed`
  (a record is stored, then a closed producer refuses to send) and `testTooLargeRecordWithAckZero`
  (with acks 0 the send completes without an offset).

`testFlush`, `testValidBeforeAndAfterTimestampsAtThreshold` and
`testValidBeforeAndAfterTimestampsWithinThreshold` now pass with their records stored, not because
each send fails at once.

Why the other 87 of `reference.pass` fail:

- Groups, 63: JoinGroup (31), OffsetFetch (20) and OffsetCommit (3) are not served; 7
  `PlaintextConsumerAssignorsTest` and `PlaintextConsumerPollTest` methods get no assignment;
  `PlaintextConsumerTest.testListTopics` and `ProducerFailureHandlingTest.testCannotSendToInternalTopic`
  expect `__consumer_offsets` in Metadata.
- ListOffsets and Fetch, 22: 11 consume tests time out waiting for the records they produced, and
  11 get "The node does not support LIST_OFFSETS" or an UnsupportedVersionException where they
  expect another exception (`testPositionRespectsTimeout`, `testPositionRespectsWakeup`,
  `testFetchInvalidOffset`, `testNoOffsetForPartitionExceptionOnPollZero` among them).
- **A known difference in Produce, 2**: `PlaintextProducerSendTest.testBatchSizeZero` ("expected: <0> but was:
  <7>": the first record's offset) and `testClose` (the last of 101 records at offset 0, not 100).
  Each test deletes the topic `topic`, creates it again through the same broker, waits until
  Metadata shows it, and sends at once with a producer that is not idempotent
  (`enable.idempotence = false`, 5 requests in flight). The broker keeps a topic it looked up for a
  produce 2 s (`kafka/broker/server/src/topics.rs`), so the first requests go to the deleted topic,
  whose commit finds it gone, and are answered UNKNOWN_TOPIC_OR_PARTITION. The Java client puts
  each refused batch back at the front of its queue (`RecordAccumulator.reenqueue`, `addFirst` for
  a producer without idempotence), so it sends them again in reverse order, and they are stored in
  that order in the new topic: the batch of records 1 and 2 lands at offset 7. Kafka 3.9.1 passes
  both in all five reference runs; from its code, a broker's Produce and Metadata read one metadata
  cache, so it produces to the topic its Metadata showed.
  Here `testBatchSizeZero` failed in all three runs and `testClose` in runs 1 and 3; whether a test
  meets the kept topic depends on how soon it starts after the test before it. The chain was traced
  on the broker and the client for `testBatchSizeZero`; that `testClose` fails the same way is not
  traced. This is a known difference, not a bug: for up to 2 s after a topic is deleted and
  created again under the same name, a broker may answer a Produce UNKNOWN_TOPIC_OR_PARTITION,
  nothing is stored under the deleted topic, and the client's retry is stored; a Java client with
  idempotence off and more than one request in flight may store its retries in another order, as
  after any error. So `testBatchSizeZero` and `testClose` stay off the allow-list.

  The smallest reproduction, on a fresh broker:

  ```
  gradlew :core:test --tests '*.PlaintextProducerSendTest.testBatchSizeZeroNoPartitionNoRecordKey' \
      --tests '*.PlaintextProducerSendTest.testBatchSizeZero' --tests '*.PlaintextProducerSendTest.testClose'
  ```

  `testBatchSizeZero` fails with "expected: <0> but was: <7>" when it runs after another test
  produced to `topic`; alone it passes.

## Against manifester with Fetch and ListOffsets (2026-12-22)

The broker now serves Fetch (versions 4 to 17) and ListOffsets (0 to 9) as well; the group APIs
are still not served. This section replaces the reasons above.

Started as in franz-go's FINDINGS.md (pulicat on its `s3` backend in the local SeaweedFS, a fresh
cluster for every run), with `MDS_NUM_PARTITIONS=1`, the Podman VM running and the Gradle heap at
1g. Runs (`BOOTSTRAP_SERVERS=localhost:39092`), each on a fresh cluster:

1. `MODE=ceiling`: the 15 classes of `reference.pass` (707 s). 43 of its 117 names passed: the 30
   of before and 13 more.
2. `run.sh` in allow mode with the 43 names (their classes whole, 346 s): exit 0.
3. The same: exit 0.

`tests.allow` holds the 43. The 13 new ones read what they produced, or list offsets, with a
consumer that commits nothing and asks the coordinator for nothing:

- ListOffsets: `ConsumerWithLegacyMessageFormatIntegrationTest.testEarliestOrLatestOffsets` and
  `testOffsetsForTimes`, `ListOffsetsIntegrationTest.testListMaxTimestampWithEmptyLog` and
  `PlaintextConsumerTest.testFetchOffsetsForTime`.
- Fetch: `PlaintextConsumerAssignTest.testAssignAndConsume` and
  `testAssignAndConsumeSkippingPosition`, `PlaintextConsumerFetchTest.testFetchOutOfRangeOffsetResetConfigLatest`,
  and `PlaintextConsumerTest`'s `testConsumingWithNullGroupId`, `testHeaders`,
  `testHeadersSerializerDeserializer`, `testInterceptorsWithWrongKeyValue`,
  `testQuotaMetricsNotCreatedIfNoQuotasConfigured` and `testSeek`.

Why the other 74 of `reference.pass` fail:

- Groups, 72. The Java consumer with a `group.id` asks the coordinator for its committed offsets
  (OffsetFetch) before it fetches, even for partitions it assigns itself. First errors: "The node
  does not support JOIN_GROUP" (31), OFFSET_FETCH (24, among them `testFetchInvalidOffset`,
  `testNoOffsetForPartitionExceptionOnPollZero`, `testPositionRespectsTimeout` and
  `testPositionRespectsWakeup`, which get it where they expect another exception) and
  OFFSET_COMMIT (8); 7 `PlaintextConsumerAssignorsTest` and `PlaintextConsumerPollTest` methods
  get no assignment; `PlaintextConsumerTest.testListTopics` and
  `ProducerFailureHandlingTest.testCannotSendToInternalTopic` expect `__consumer_offsets` in
  Metadata.
- The known difference in Produce, 2: `PlaintextProducerSendTest.testBatchSizeZero` ("expected:
  <0> but was: <7>") and `testClose` ("Should have offset 100 ... but was: <9>"), as in the section
  above.

## Against manifester with consumer groups (2026-12-23)

The broker now serves the classic group protocol as well: JoinGroup, SyncGroup, Heartbeat,
LeaveGroup, DescribeGroups, ListGroups, DeleteGroups, OffsetCommit, OffsetFetch and OffsetDelete.
This section replaces the reasons above.

Started as in franz-go's FINDINGS.md (its section on consumer groups: pulicat on its `s3` backend
in the local SeaweedFS with the `cluster` and `groups` tables, a fresh cluster for every run, 65,536
open files), with `MDS_NUM_PARTITIONS=1`, the Podman VM running and the Gradle heap at 1g. Runs
(`BOOTSTRAP_SERVERS=localhost:39092`), each on a fresh cluster:

1. `MODE=ceiling`: the 15 classes of `reference.pass` (1,253 s). 112 of its 117 names passed: the
   43 of before and 69 more. Two names outside `reference.pass` passed as well
   (`PlaintextProducerSendTest.testCloseWithZeroTimeoutFromCallerThread` and
   `testCloseWithZeroTimeoutFromSenderThread`); they cannot join the list.
2. `run.sh` in allow mode with the 112 names and `ConsumerBounceTest.testCloseDuringRebalance`
   (their classes whole, 924 s): the 112 passed, `testCloseDuringRebalance` failed.
3. The same (915 s): the same.
4. `testCloseDuringRebalance` alone (its class, 254 s): failed.
5. `run.sh` in allow mode with the 112 names alone (836 s): all passed.
6. `testCloseDuringRebalance` alone, the broker started with
   `MDS_GROUP_INITIAL_REBALANCE_DELAY_MS=0`, three times (243, 246 and 245 s): passed each time.
7. `run.sh` in allow mode with the 113 names, the broker started with that variable at 0
   (831 s): all passed.

`tests.allow` holds the 113. Start the broker with `MDS_GROUP_INITIAL_REBALANCE_DELAY_MS=0` for
this suite, as the reference runs with `group.initial.rebalance.delay.ms=0`
(`tools/kafka-reference.sh`): Kafka's own test brokers are set so, and
`ConsumerBounceTest.testCloseDuringRebalance` gives the first rebalance of a new group 2 s
(`ConsumerBounceTest.scala:423`). With the default of 3 s, as in runs 2 to 4, that test fails
("Rebalance did not complete in time") and the other 112 pass.

The 69 other new ones use a group, or commit and fetch offsets:

- `PlaintextConsumerTest`, 17: `testAutoOffsetReset`, `testClusterResourceListener`,
  `testConsumeMessagesWithCreateTime`, `testConsumingWithEmptyGroupId`, `testEndOffsets`,
  `testGroupConsumption`, `testInterceptors`, `testPartitionPauseAndResume`, the five
  `testPerPartitionLag...` and `testPerPartitionLead...` metrics tests, `testPositionRespectsTimeout`,
  `testPositionRespectsWakeup`, `testSimpleConsumption` and
  `testStaticConsumerDetectsNewPartitionCreatedAfterRestart`.
- `PlaintextConsumerCommitTest`, 9: synchronous, asynchronous and automatic commits, commits on
  close and on a rebalance, and commit metadata.
- `PlaintextConsumerPollTest`, 9: polls that wait for an assignment, `max.poll.records`,
  `max.poll.interval.ms`, and members whose sessions end when they stop polling or close.
- `PlaintextConsumerCallbackTest`, 8: what a rebalance listener may do when partitions are
  assigned and revoked.
- `PlaintextConsumerFetchTest`, 7: fetch sizes with large records, `testFetchInvalidOffset` and
  `testFetchOutOfRangeOffsetResetConfigEarliest`.
- `PlaintextConsumerAssignTest`, 6: assigned partitions whose offsets are committed, fetched and
  consumed from.
- `PlaintextConsumerAssignorsTest`, 6: the range, round-robin and sticky assignors with several
  consumers, and a member that rejoins.
- `PlaintextConsumerSubscriptionTest`, 5: subscriptions by pattern, and subscriptions that grow
  and shrink.
- `MirrorMakerIntegrationTest`, 2: `testCommaSeparatedRegex` and
  `testCommitOffsetsRemoveNonExistentTopics`.

Why the other 4 of `reference.pass` fail:

- A broker difference, 2: `PlaintextConsumerTest.testListTopics` ("expected: <5> but was: <4>")
  and `ProducerFailureHandlingTest.testCannotSendToInternalTopic` ("Topic __consumer_offsets not
  present in metadata") expect `__consumer_offsets`; the broker never creates it (K14).
- The known difference in Produce, 2: `PlaintextProducerSendTest.testBatchSizeZero` ("expected:
  <0> but was: <7>") and `testClose` ("Should have offset 100 ... but was: <11>"), as in the
  section on Produce.

## Against manifester with retention and DeleteRecords (2026-12-30)

The broker now serves DeleteRecords (versions 0 to 2) as well, applies `retention.ms` and
`retention.bytes`, and deletes the files that no partition needs from S3 in background jobs. Nothing
changes for this suite: `tests.allow` keeps its 113 names.

The broker of 8bf9a54 ran on the build VM (Linux, x86_64, 10 CPUs, 4.4 GB of memory), started as in
the section above with `MDS_GROUP_INITIAL_REBALANCE_DELAY_MS=0`. The Gradle heap was 1g. Runs, each on
a fresh cluster:

1. `MODE=ceiling`: the 15 classes of `reference.pass` (975 s, 197 s of it the first build). 114 of its
   117 names passed: the 113 and `PlaintextProducerSendTest.testClose`. The two names outside
   `reference.pass` that passed on 2026-12-23 passed again.
2. The 113 in allow mode: all passed (750 s). `testClose` passed too.
3. The 113 in allow mode with short job settings (see franz-go's FINDINGS.md): all passed (810 s).
   `testClose` failed. SeaweedFS counted 641 deletes. In run 1, with the default settings, it counted
   1: the jobs run every 5 minutes and delete a file 10 minutes or more after they find it dead, so
   nearly none was due before the run ended.

Why the other 4 of `reference.pass` are not on the list:

- A broker difference, 2: `PlaintextConsumerTest.testListTopics` ("expected: <5> but was: <4>") and
  `ProducerFailureHandlingTest.testCannotSendToInternalTopic` expect `__consumer_offsets` (K14).
- The known difference in Produce, 2. `PlaintextProducerSendTest.testBatchSizeZero` failed in every
  run ("expected: <0> but was: <7>"). `testClose` passes in some runs only: it passed in runs 1 and 2
  and failed in run 3 ("Should have offset 100 ... but was: <10>"). It runs right after a test that
  produced to the same topic name, and the broker still keeps a topic it looked up for 2 s. So the
  cause is most likely the one in the section on Produce, but it was not traced for this test.

**DeleteRecords works with the Java client.** The Java tests of DeleteRecords are in
`PlaintextAdminIntegrationTest`. No method of that class is in `reference.pass`, because its set-up
asks the first embedded broker for its id. With that id replaced by `"0"` in the clone, these
four methods passed once on this broker and once on Kafka 3.9.1: `testSeekAfterDeleteRecords`,
`testOffsetsForTimesAfterDeleteRecords`, `testConsumeAfterDeleteRecords` and
`testDeleteRecordsWithException`. Its other DeleteRecords tests stop, restart or look inside the
embedded brokers, so they cannot run against an external one. The change is not in `harness.patch`,
so these names stay off both lists.
