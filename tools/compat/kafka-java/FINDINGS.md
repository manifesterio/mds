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
  `tests.allow` is empty, so MODE=allow runs nothing and exits 0.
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
