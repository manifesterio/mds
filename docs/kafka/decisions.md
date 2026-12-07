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
