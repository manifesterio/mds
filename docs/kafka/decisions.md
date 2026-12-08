# Kafka decisions

Decisions for the Kafka broker on pulicat, numbered K1, K2, … in the order they were made. Pulicat's
own decisions stay in [design-principles.md](../pulicat/design-principles.md) (D-numbers), so that
pulicat's documents stay free of Kafka. The layout these decisions lead to is in
[design.md](design.md), and the order of work is in [plan.md](plan.md).

**K1. Kafka 3.9.1 only, for now.**
- The broker speaks the Kafka 3.9.1 protocol: it advertises 3.9.1's version ranges for the APIs it
  serves, and tests assert what Kafka 3.9.1 does.
- The reference broker for every test harness is Apache Kafka 3.9.1. Other Kafka versions come
  later.

**K2. The v1 scope.**
- In: the idempotent producer, classic consumer groups, retention and DeleteRecords.
- Out: transactions. Every other API is decided one at a time in `compatibility.md`, written in E12.
- The APIs served in v1 are those marked Serve in `compatibility.md`.

**K3. Brokers are stateless and write a shared write-ahead log, WarpStream-style.**
- A broker batches the produce requests it receives, from many partitions of many topics, for up
  to 250 ms, and writes them as one segment object to S3.
- So a broker makes at most 4 commits a second. A cluster has 3 to 20 brokers: 12 to 80 commits a
  second.

**K4. One segment, one commit.**
- A broker writes the segment to S3, then commits all of the segment's metadata in **one** pulicat
  `Submit`, then acknowledges the producers. It never splits a segment's metadata over two
  `Submit`s.
- Reason: a broker that dies between two `Submit`s leaves a segment half committed, and a client
  acknowledged between them sees partial results.
- Consequence: everything a segment commit touches lives in one virtual table, and a segment
  carries at most about 49 partitions (two ops per partition, 100 ops per `Submit`). 33 is enough.

**K5. Brokers call pulicat directly.**
- There is no separate control-plane service. Brokers are pulicat's only clients.
- This replaces the earlier shape, a stateless controller with a Kafka-domain gRPC API in front of
  pulicat.

**K6. One pulicat deployment per Kafka cluster, with two virtual tables.**
- `cluster` holds topics, brokers, segments, partition logs, producer state and job claims.
  `groups` holds consumer groups and committed offsets. A second cluster gets its own deployment.
- Each virtual table's loglet is on its own DynamoDB table, so the two never share a physical
  partition.
- Reason: a segment commit must be one `Submit` (K4), so the commit path cannot be split across
  tables. Group traffic never has to commit with a segment, so it gets its own table and stays
  off the commit path's log.

**K7. Partitions are spread across brokers, with no ownership.**
- Metadata lists the live brokers and spreads partitions across them by hash. Any broker may
  commit any partition.
- Reason: load spreading and cache locality, with no leases, ownership or reassignment. The
  idempotent producer's state lives in pulicat, so correctness does not depend on which broker
  a batch reaches.

**K8. Pulicat gains Append and prefix Scan, and nothing else.**
- Recorded for pulicat as D84 and D85. Pulicat does not gain expiring keys, range delete or watch.
- Consequence: deadlines are fields in values, judged by the reader's clock; deletes are paged;
  brokers poll.

**K9. The protocol code is nisshi-sans-io, vendored.**
- `nisshi-sans-io` and `nisshi-model` from solace-nisshi (Apache-2.0), generated from the Kafka
  3.9.1 message descriptors, are copied into `kafka/protocol` (`mds-kafka-protocol`) and
  `kafka/protocol-model`, with the upstream commit pinned and a NOTICE for attribution.
- They are trimmed of `rama` and `clap`: `rama` is used by `src/input.rs`, the benchmark binary and
  the matcher impls that `build.rs` generates; `clap` by the benchmark binary. `tracing-subscriber`
  is removed from the library (one error conversion) and kept only as a test dependency, for the
  tests that check what is logged.
- The vendored code does not count toward the kafka line budget.
- Reason: it is the only candidate built for both directions (decode requests, encode responses)
  with the full 3.9.1 version ranges, record-batch fuzzing and a broker already running on it.
- Rejected: Confluent's `confluent-kafka` 1.1.0 Rust client (it has both directions, but it is one
  client crate with tokio required and is not sans-IO, about two months old, with no fuzzing),
  and the `kafka-protocol` crate (not verified).

**K10. Compatibility gates come before broker code.**
- Before any broker code: `compatibility.md` (written in E12) checked against what the broker
  advertises; a conformance suite proven green on Apache Kafka 3.9.1; the franz-go, librdkafka,
  Kafka command-line and Kafka 3.9.1 Java suites, each with an allow-list that only grows; a
  simulation with its invariant checkers. The protocol code's fuzzing comes from upstream nisshi; we
  fuzz it again only when we change the decoders.
- The broker's code is done when these gates pass, not when it looks done.

**K11. Transactions are out of v1, and answer TRANSACTIONAL_ID_AUTHORIZATION_FAILED.**
- FindCoordinator with key_type 1 (transaction) and InitProducerId with a non-null
  `transactional_id` answer TRANSACTIONAL_ID_AUTHORIZATION_FAILED (53). The transaction APIs are
  never advertised.
- Reason: 53 is what Kafka 3.9.1 answers when ACLs deny the ID, and the Java client, librdkafka and
  franz-go all treat it as fatal. COORDINATOR_NOT_AVAILABLE (15) would make them retry for 20 to 60
  seconds.

**K12. CreatePartitions is in v1.**
- Versions 0 to 3. It is one version-checked Put of the topic's partition count, growing only
  (otherwise INVALID_PARTITIONS). `validate_only` is supported. Explicit assignments are accepted
  and ignored.
- Reason: clients and tests use it to grow a topic, and with no replicas or owners (K7) it is a
  single write.

**K13. Topic configs fall into three classes.**
- Applied: `cleanup.policy=delete`, `retention.ms`, `retention.bytes`, `max.message.bytes`,
  `message.timestamp.type`, `message.timestamp.before.max.ms`, `message.timestamp.after.max.ms`,
  `message.timestamp.difference.max.ms`.
- Accepted now and applied when compaction is built: `cleanup.policy=compact`,
  `min.compaction.lag.ms`, `max.compaction.lag.ms`, `delete.retention.ms`,
  `min.cleanable.dirty.ratio`.
- Accepted, stored and described, no effect: the other 24, including the `compression.*` settings
  (batches are stored as the producer sent them).
- A config name that is not one of Kafka 3.9.1's 36 answers INVALID_CONFIG, as 3.9.1 does.
- Reason: clients set many configs by habit and fail if they are refused; applying only what the
  design can honour keeps the broker honest, and the document says which is which.

**K14. Topics are auto-created as in Kafka 3.9.1, except internal names.**
- A Metadata request with `allow_auto_topic_creation` creates an unknown topic with `num.partitions`
  (1), as the 3.9.1 defaults do.
- The internal names `__consumer_offsets`, `__transaction_state` and `__cluster_metadata` are never
  auto-created.
- A cluster-wide setting turns auto-creation off.
- The reference broker for the conformance suite runs with Kafka's defaults.
- Reason: clients and tests rely on auto-creation by habit, and the broker has no group or
  transaction state held in topics, so creating those names would make topics nothing reads.
- Known difference: v1 never auto-creates `__consumer_offsets` or `__transaction_state`. Kafka 3.9.1
  creates both, with 50 partitions each, when a Metadata request names them. The difference is
  deliberate and has no conformance case, because a case on it could never join the `manifester`
  allow-list.

**K15. Replication factor is accepted and ignored.**
- CreateTopics accepts any replication factor ≥ 1, or -1, and keeps it so that it is described
  back. It has no effect: the data lives on S3.
- Reason: frameworks such as Kafka Connect ask for 3 even on a one-broker dev cluster. Kafka 3.9.1
  refuses a factor above the live brokers with INVALID_REPLICATION_FACTOR, so this is a listed
  difference.

**K16. Kafka 3.9.1's default broker settings.**
- Wherever a client can observe a broker setting, v1 uses Kafka 3.9.1's default. Examples:
  `group.min.session.timeout.ms` 6000, `group.max.session.timeout.ms`, `message.max.bytes`
  1048588, `num.partitions` 1.
- Reason: the conformance suite runs on a reference with defaults, and clients are tuned for them.
- `num.partitions` and `auto.create.topics.enable` are cluster settings, with Kafka 3.9.1's defaults (1 and
  true). A test suite may set them, as librdkafka's runs with 4 partitions.

**K17. Broker-resource configs are described with Kafka 3.9.1's defaults, and changes to them are ignored.**
- DescribeConfigs for a broker or broker-logger resource answers Kafka 3.9.1's default broker
  configs (K16). AlterConfigs and IncrementalAlterConfigs on a broker resource are accepted and
  ignored.
- Reason: brokers are stateless and have almost nothing worth changing at runtime; tools such as
  `kafka-configs --entity-type brokers` keep working. nisshi does the same. Kafka 3.9.1 applies
  dynamic broker configs and refuses the others, so this is a listed difference.
