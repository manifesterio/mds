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

**K3. Brokers are stateless and write a shared write-ahead log.**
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
- Consequence: everything a segment commit touches lives in one virtual table.
- Amended on 2026-12-14 by K48: the commit is one multi-counter Append (D91), so its op count no
  longer grows with the partitions in a file. The earlier limit of about 49 partitions per segment
  is gone.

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
- Reconsidered on 2026-12-09 against splitting `cluster` into a catalog and n data tables, and kept.
  Splitting would cost either one S3 object per data table per flush, or a segment committed by
  several `Submit`s.

**K7. Partitions are spread across brokers, with no ownership.**
- Metadata lists the live brokers and spreads partitions across them by hash. Any broker may
  commit any partition.
- Reason: load spreading and cache locality, with no leases, ownership or reassignment. The
  idempotent producer's state lives in pulicat, so correctness does not depend on which broker
  a batch reaches.
- Amended on 2026-12-14 by K53: Metadata no longer spreads partitions by hash. It answers, for
  every partition, one live broker in the client's own zone, so every broker receives every
  partition.

**K8. Pulicat gains Append and prefix Scan, and nothing else.**
- Recorded for pulicat as D84 and D85. Pulicat does not gain expiring keys, range delete or watch.
- Consequence: deadlines are fields in values, judged by the reader's clock; deletes are paged;
  brokers poll.
- Amended on 2026-12-26: a peer's death is judged by how long its record has been unchanged on the
  reader's monotonic clock, not by the time in its heartbeat.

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
- `remote.storage.enable=true` answers INVALID_CONFIG, as in Kafka 3.9.1 with tiered storage
  off, because accepting it would suggest tiering is on. Decided on 2026-12-16.
- Reason: clients set many configs by habit and fail if they are refused; applying only what the
  design can honour keeps the broker honest, and the document says which is which.
- Amended on 2026-12-29 by K72: a topic whose `cleanup.policy` is `compact` alone gets no retention
  and refuses DeleteRecords, before compaction is built.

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
- DescribeConfigs for a broker resource answers Kafka 3.9.1's default broker configs (K16), with the
  real values of the settings that this broker and the cluster have. For a broker-logger resource it
  answers the root logger at INFO (changed at C14d: 3.9.1 lists loggers there, not broker configs).
  AlterConfigs and IncrementalAlterConfigs on a broker resource are accepted and ignored.
- Reason: brokers are stateless and have almost nothing worth changing at runtime; tools such as
  `kafka-configs --entity-type brokers` keep working. nisshi does the same. Kafka 3.9.1 applies
  dynamic broker configs and refuses the others, so this is a listed difference.

**K18. The controller crates go, and brokers link `pulicat-proto`.**
- `mds-kafka-controller-core`, `mds-kafka-controller-server`, `mds-kafka-proto`, the `controller`
  role and its `RegisterBroker` stub are removed in E14.
- The broker's table layer (keys, value encodings and the `Submit`s it builds) lives in
  `mds-kafka-broker-storage`. Broker crates may depend on `pulicat-proto` and on no other pulicat
  crate (`tools/check-deps.sh`).
- A broker registers by writing its own key in `cluster`.
- Reason: after K5 there is no controller to talk to, and to anyone who knows Kafka "controller"
  means the KRaft controller.

**K19. Pulicat runs as its own role in the `manifester` binary.**
- `manifester serve --roles=broker,pulicat`. The pulicat role runs one pulicat server for each
  virtual table it hosts, each on its own port, because one server serves one virtual table.
- Brokers always reach pulicat over gRPC on TCP, also when both roles run in one process, so there
  is one tested path.
- A small cluster runs both roles in every process; a large one runs about three pulicat replicas
  per virtual table on their own nodes.
- Reason: a replica holds its table's whole state in memory and tails its log, and every replica
  contends for the loglet's tail. Embedded in every broker, those costs would grow with the number
  of brokers.

**K20. Keys are short, partition first, and name topics by number.**
- A key is a short tag and components separated by `/`. Numbers are plain decimal; only the
  entries that Append creates carry 20 digits. Every prefix a Scan uses ends with `/`, so `d/1/`
  never matches `d/10/`.
- Topic data is keyed partition first: everything about partition p of topic t lies under
  `d/{t}/{p}/`, and everything about the topic under `d/{t}/`.
- Data keys name a topic by a number from the `topics` counter, assigned at creation and never
  reused. The Kafka topic ID stays in the topic's record and in an index, for the wire.
- Reason: a segment commit writes two keys per partition, so key bytes are the largest cost in the
  log and in replica memory (about 8 bytes for `d/17/3/l`, against 39 with a hex topic ID); and
  one prefix per topic makes deleting a topic one paged Scan.

**K21. Values are protobuf, written with `prost` derives.**
- Every value is a Rust struct with `#[derive(prost::Message)]`; there is no `.proto` file for
  them.
- Reason: compact varints, and unknown fields are skipped, so old and new brokers read each
  other's values during a rolling upgrade. postcard would need a new format number for every field
  change; JSON costs 3 to 5 times the bytes.

**K22. Deleting a topic moves its record, and every segment commit checks that its topics exist.**
- DeleteTopics deletes the topic's record and both indexes and puts `td/{num}`, in one `Submit`. A
  job then clears the topic's data, and deletes `td/{num}` last.
- Each segment commit carries `Check t/{num} exists` for each distinct topic in it.
- Reason: a broker with a stale cache must not write data for a deleted topic, because nothing
  would ever clean it up. The cost is one op per topic per segment.
- Amended on 2026-12-14 by K48: the check costs one op per topic, and the number of partitions in a
  file is no longer bounded by it.
- Amended on 2026-12-29 by K70: the job starts on a `td/{num}` only once it is older than the GC
  delay.

**K23. Brokers heartbeat every 2 s and are dead after 9 s.**
- Kafka 3.9.1's defaults (`broker.heartbeat.interval.ms` 2000, `broker.session.timeout.ms` 9000).
  A broker whose heartbeat is 9 s old is left out of Metadata, and any broker may fence its run.
- Reason: failover in about 9 s, as in Kafka. At 20 brokers this is about 10 `Submit`s a second. A
  pause longer than 9 s fences the run, which then starts again as a new run.
- Amended on 2026-12-26: a peer's death is judged by how long its record has been unchanged on the
  reader's monotonic clock, not by the time in its heartbeat. So a broker whose wall clock is wrong
  is not fenced, and a dead one drops out 10 to 12 s after its last heartbeat committed. A broker
  that has just started lists a dead peer for about 10 s, unless another broker fences it first.

**K24. A broker does not take over a node ID that is still alive.**
- A broker that finds its node ID registered by another run with a fresh heartbeat waits until that
  heartbeat is 9 s old, then fences the run and registers. A clean shutdown removes the
  registration, so a normal restart does not wait.
- Reason: Kafka 3.9.1 refuses a live duplicate registration (DUPLICATE_BROKER_REGISTRATION).
  Fencing at once would let two processes configured with one ID fence each other forever.
- The heartbeat's age is still found by comparing wall clocks, so that a restart after a crash does
  not wait 9 s from its first read.

**K25. Producer IDs come from one cluster counter, in blocks of 1,000.**
- A broker takes 1,000 IDs with a version-checked write of `pid` and hands them out from memory.
  A restart abandons the rest of the block.
- Reason: a producer writes through many brokers, and its ID names its dedup state on every
  partition, so IDs must be unique in the cluster; they need not be dense. Kafka 3.9.1 hands out
  blocks of 1,000 the same way, and also abandons a block on restart.

**K26. A duplicate batch is found through a locator in producer state.** (Replaced by K59.)
- For each of its last 5 batches to a partition, producer state keeps the segment (run, seq), the
  records before the batch in its range, and the high watermark the broker knew before the
  commit. A duplicate is answered by scanning entries from that high watermark to the segment's
  entry, and gets its original offset, as in Kafka 3.9.1.
- Reason: the Append assigns offsets only when the commit applies, so the producer state written
  in the same `Submit` cannot hold them. Answering DUPLICATE_SEQUENCE_NUMBER would differ from
  3.9.1, and a version-checked counter would make concurrent commits of one partition abort.
- The locator holds while the segment is not yet compacted, so a segment waits 5 minutes before
  compaction (K28): longer than librdkafka's `message.timeout.ms` and Java's
  `delivery.timeout.ms`, the windows in which a producer retries.
- Amended on 2026-12-14 by K48: the locator points at the ingest sequence of the file record
  (`i/{seq}`), not at an entry. The producer state is written by the file's Append as a `put_if`.
  The 5-minute wait before compaction goes: a level-0 file is split after about 4 s, and its
  records and files stay for the 10-minute read grace (K50), longer than the retry windows above.

**K27. Fetch reads are Stale, cached and polled.**
- A broker caches each partition's high watermark and recent entries, and refreshes them with one
  poll per partition, shared by every fetch waiting on it. ListOffsets and DeleteRecords read
  Linearizable.
- Reason: a Linearizable read costs a read of the store's tail: about 2,000 DynamoDB reads a
  second for 1,000 consumers fetching twice a second. A consumer may see an acknowledged record
  one poll later.
- Amended on 2026-12-14 by K49: for data not yet split, the broker also follows `i/` and keeps the
  file records of the last few seconds in memory.
- Amended on 2026-12-21 by K63: the poll reads `i` with each partition's counters.
- Amended on 2026-12-21: a fetch at an offset past the cached high watermark reads the partition's
  counters again, Linearizable, before it answers OFFSET_OUT_OF_RANGE. A consumer that is told so
  resets its position, and the cache may be one poll old. The file records are read Linearizable
  too when a Stale read does not reach the record the counters were read at.

**K28. Replaced on 2026-12-14 by K50 to K52.**
- It said: segments are compacted like an LSM tree, 2048-style per run, into multi-partition files,
  until a range reaches 64 MiB, with graduation to one file per topic.
- Why it went: with every broker receiving every partition (K53), every level-0 file holds every
  partition, and per-run merging copies every byte about 3 times (measured 3.0 in the simulator for
  the closest tiered design) and leaves 5 to 10 million rows. K50 to K52 copy each byte once.

**K29. A file is found dead by its owner's lookups, and deleted after a delay.**
- Every 5 minutes, a file's owner looks up its compacted files' parts by their exact entry keys
  (reads only). A part is live while its entry exists and points at the file; a file with no live
  part is dead. Compaction marks its inputs dead directly.
- A dead file is queued as `gc/{run}/{due}/{seq}` and deleted from S3 10 minutes later, after
  every cached entry and running fetch that may still use it. A fenced run's uploads that never
  committed are deleted 1 hour after the fence, longer than S3 accepts a signed request. S3 is
  never listed.
- Reason: liveness is a question to the metadata, so retention, topic delete and
  compaction only delete or repoint entries, with no reference counts to keep. An owner keeps no
  state, so a dead owner only delays the next check. The queue is in pulicat because we never
  LIST: a lost in-memory queue would leak files.
- Amended on 2026-12-14 by K51: the 5-minute liveness lookups are gone. Every object is deleted by
  recorded name, 10 minutes (the read grace) after the commit that replaced it; a reserved output
  that never committed is deleted after a 15-minute reservation TTL, and a multipart upload is
  aborted by its recorded upload id. The orphan sweep for fenced runs stays.
- Amended on 2026-12-29 by K65 and K67: a level-0 file is found dead by the trim of the file
  records, and the queue `gc/{run}/{due}/{seq}` and the run as its owner stay as written here.

**K30. Every job and leader is placed by rendezvous hashing over the live brokers.**
- A live run owns its own files. Everything else goes to the live broker with the highest
  hash(id, node_id): partitions (Metadata leaders and retention), groups (FindCoordinator), topics
  being deleted, and fenced runs. There are no claim keys.
- Reason: a broker joining or leaving moves only what it owned or now wins, so caches and
  producer-state locality survive membership changes. Two brokers acting at once during a change is
  harmless, because every write is version-checked or put if absent. This refines K7's "by hash".
- Amended on 2026-12-14 by K51 and K53: Metadata no longer names a broker by hash, so the rendezvous
  stays only for the central planner (one job, K51), a fenced run's sweep, topic delete and groups
  (FindCoordinator). Retention moves to the planner. Decided on 2026-12-14: a group's coordinator
  may be in another zone. Group traffic (heartbeats, joins, offset commits) is small metadata and
  may cross zones; data never does.
- Amended on 2026-12-29 by K67: the rendezvous of a fenced run's sweep also names the broker that
  deletes the run's dead files. A live run still deletes its own.

**K31. Retention runs every 5 minutes per partition and removes whole ranges.**
- The partition's owner moves `s` past the longest prefix of whole ranges whose newest timestamp
  is older than `retention.ms`, or while the bytes left are at least `retention.bytes` (summed by
  scanning the partition's entries each pass), then deletes the entries below `s`. Producer state
  not written for a day (`producer.id.expiration.ms`) is deleted in the same pass.
- Reason: Kafka 3.9.1's defaults (`log.retention.check.interval.ms`) and its rule of stopping at
  the first segment not yet expired. A full scan keeps the job stateless; compaction keeps a
  partition's entries few.
- Amended on 2026-12-14 by K52: retention removes whole windows. The central planner moves each
  partition's log start past expired window records and queues the window's files and index object
  for GC. Slow lanes can hold data up to 1 hour past retention.
- Amended on 2027-01-01 by K91: slow lanes have 5-minute windows too, so they hold data no longer
  than fast lanes do.
- Amended on 2026-12-29 by K64, K66 and K69: until E19 writes windows, retention works on the slices
  of the file records. Age counts from the commit time, not from the newest timestamp. The pass no
  longer deletes producer state.

**K32. A group lives in its owner's memory; each completed generation is written.**
- The owner (K30) runs JoinGroup, SyncGroup, Heartbeat and LeaveGroup in memory, as Kafka 3.9.1's
  coordinator does, and writes the group when a rebalance completes, when it turns Empty and when
  a static member is replaced. Heartbeats and session deadlines are never written: a new owner
  loads the last generation and gives every member a fresh session.
- Loading a group writes `ge/{num}` (the owner's node and run) with a version check, and every
  write of the group starts with `Check ge/{num}`, so a replaced owner's late writes abort at that
  op, and the owner's own writes never abort each other. OffsetFetch reads pulicat (Linearizable),
  never a cache.
- Reason: a coordinator move causes no rebalance, joins wait in memory instead of polling, and
  heartbeats cost no writes. KIP-848 groups, if ever served, would need the same owner.
- Decided on 2026-12-23: an owner makes the writes of one group one at a time, in the order they
  were asked for, and offset commits that wait behind a write share the next `Submit` (up to 98
  partitions; of two commits of one partition the later stays). A write that is sent again for a
  long time can then never land after a newer one, and a group whose members all commit at once
  does not pay one round trip for each.

**K33. Groups are keyed by number, like topics.**
- `gn/{name}` maps a group name to a number from the `groups` counter, given on the group's first
  write. DeleteGroups removes the name and moves the group to `gd/{num}`; a job clears its keys.
- Reason: group names may hold any character, `/` included, and a group recreated under an old
  name never meets the old group's keys. Same reasoning as K20 and K22.

**K34. Group limits.**
- A group name is at most 1,000 bytes (INVALID_GROUP_ID); offset metadata at most 4,096 characters
  (Kafka's `String.length`; OFFSET_METADATA_TOO_LARGE, Kafka's `offset.metadata.max.bytes`); a member's subscription and
  assignment at most 64 KiB together (the leader's SyncGroup answers UNKNOWN_SERVER_ERROR).
- Reason: pulicat's 1 KiB key and 64 KiB value limits. Kafka 3.9.1 has no name limit and answers
  UNKNOWN_SERVER_ERROR when a group's record is too large for its log.
- Added on 2026-12-23: a member id holds at most the first 200 bytes of the client id (or of the
  instance id), cut at a character, then `-` and the UUID, because the id is part of the member's
  key. Clients read a member id as it is and never take it apart, and the whole client id is still
  stored and shown by DescribeGroups.

**K35. Group retention follows Kafka 3.9.1, every 10 minutes by the group's owner.**
- It deletes offsets of a group Empty for `offsets.retention.minutes` (7 days); offsets of a group
  that never joined, 7 days after each commit; offsets of topics a Stable group no longer
  subscribes to, 7 days after their commit (KIP-496); and offsets of deleted topics. An offset
  committed with `retention_time_ms` (OffsetCommit v2–4) expires at its own time. An Empty
  group with no offsets left is then deleted.
- Reason: `offsets.retention.check.interval.ms` (10 minutes) and Kafka 3.9.1's expiry rules.
- Decided on 2026-12-23: the pass has one path. It asks each group it owns through the group's
  task, loading the group when the broker does not hold it, and drops a group at rest from
  memory afterwards. A group's deletes then queue with its other writes, and a Stable group
  whose members are gone is found and turns Empty.

**K36. OffsetCommit v0 and OffsetFetch v0 answer as a Kafka 3.9.1 KRaft broker does.**
- Both answer UNSUPPORTED_VERSION: OffsetCommit for every partition of the request, OffsetFetch
  for every requested partition.
- Reason: v0 is ZooKeeper-only in 3.9.1, and no supported client sends it.

**K37. Produce v3–11 and Fetch v4–17: record batches of magic 2 only.**
- Produce v0–2 and Fetch v0–3 carry message sets of magic 0 and 1, which Kafka 3.9.1 converts to
  and from magic 2. They are not served, as in Kafka 4.0 (KIP-896), and compatibility.md lists this
  as a difference.
- ApiVersions still says Produce 0–11, as Kafka 4.0 does (KAFKA-18659): librdkafka (2.11 and older,
  at least) sends gzip, snappy and lz4 batches uncompressed to a broker that does not advertise
  Produce v0. A Produce of v0–2 closes the connection.
- Reason: every client since Kafka 0.11 (Java, librdkafka, franz-go) uses Produce v3+ and Fetch
  v4+. Converters would cost several hundred lines and the compression codecs.

**K38. A produced batch is checked by its header and CRC; records are read only when a topic needs them.**
- Always checked: magic 2, the CRC, the batch length and record count, the producer fields and
  base sequence, and `max.message.bytes`. Records are read, and decompressed if needed, only when
  the topic sets a `message.timestamp.*` bound. `LogAppendTime` rewrites the header's timestamps
  and CRC without reading records.
- Reason: Kafka 3.9.1 reads every record of every batch, and that CPU would be the broker's main
  cost. The CRC already catches corruption in transit. Only a faulty producer can send bad inner
  records with a valid CRC, and those are stored as sent (a difference in compatibility.md).

**K39. A segment object holds each partition's batches as sent, then a prost footer.**
- Layout: the batches of each partition, contiguous and exactly as the producers sent them; a
  footer (prost) that lists each part (topic number, partition, byte start, byte length, record
  count, max timestamp) and its producer batches (producer ID, epoch, first and last sequence);
  the footer's length (u32, big-endian); and one magic-and-version byte.
- Reason: rule 6, the object describes itself, so compaction and recovery read the footer, not
  pulicat. Prost matches the values (K21). The version byte lets the format change while old
  objects live out their retention.

**K40. A broker flushes its segment at 250 ms or 8 MiB.**
- Whichever comes first. It flushes earlier when the next batch would take the commit past 100
  ops (2 + topics + partitions + idempotent producer-partitions) or its log entry past 350 KiB.
- Reason: K3's 250 ms; 8 MiB keeps PUTs efficient and memory bounded.
- Amended on 2026-12-14 by K48: the ops are 3 + topics (the Put, the fence check, the Append and one
  check per topic), so the 100-op bound rarely applies. The bounds that matter are the file record's
  64 KiB value (about 3,200 partitions) and the 350 KiB entry, which also holds the producer states;
  past them the broker writes more than one file in a flush.
- Amended and confirmed on 2026-12-18: a file holds at most 96 topics (the ops are 4 + topics since
  K59) and 2,000 batches. Every part of the commit grows with the batches: the slices of the record, the
  refused batches, the claims of new producers and the counters. At 2,000 the commit stays well under
  both bounds. A file of 8 MiB has about 500 batches of 16 KB.
- Amended on 2026-12-22: a file is also closed before one partition's records in it would pass
  2^32 - 1. A slice and a footer part count records in 32 bits, and a batch may claim up to
  2^31 - 1 records, since its records are not read (K38); three such batches of a broken producer
  wrapped the count, and the offsets answered to other producers then lay past the end. Only such
  a producer reaches the bound.

**K41. Backpressure stops reading from sockets.**
- The broker measures its unflushed bytes and unflushed segments, with limits derived from its
  memory. Over a limit, every connection waits before reading its next request header, and accept
  pauses for new connections. Requests already read are served. Rejecting a produce for overload
  is the last resort, and nothing is throttled while resources are under-used. Background jobs
  get their own limits (E18).
- Each connection reads requests ahead and answers them in order, as the protocol requires, so a
  producer that pipelines (up to 5 in flight) is not held to one request per segment.
- Reason: rejecting a request after reading it has already spent the memory the rejection means
  to save. TCP carries the pressure to clients with no Kafka error. Limits from memory adapt to the
  machine and need no tuning.

**K42. Each broker keeps an LRU of whole level-0 segments for Fetch.**
- A level-0 segment is read whole, once per broker, and kept in an LRU sized from the broker's
  memory. The broker that wrote a segment puts it in its own LRU. Files above level 0 are read by
  range GET of the partition's byte range. Objects never change, so a cached object is never stale.
- Reason: a segment holds many partitions, and every broker that leads some of them reads it,
  which is at most about brokers × segments GETs a second (1,600 at 20 brokers). A cluster-wide
  cache would cut that to one GET per segment, but it needs an inter-broker protocol. It can come
  later without a format change.
- Amended on 2026-12-14 by K49: a fetch of data not yet split finds its file and byte range in the
  `i/` records, and reads the byte range from the cached file or by range GET. After the split, a
  fetch reads a lane file range of about 14 MB at the benchmark; ranges are range GETs.
- Amended on 2026-12-21: when the GET of a partition's file fails or takes 5 s, that partition is
  answered KAFKA_STORAGE_ERROR, as Kafka 3.9.1 answers a failed read of a local log. The broker
  makes one attempt; the other partitions of the request are answered as usual.
- Amended on 2026-12-22: the partitions of a fetch are read at once, each as if it came first, and
  then cut in order to the room the ones before it left, so files that hang cost a fetch one GET
  timeout in all and not one per partition. A partition that can take nothing more of the answer
  is read too, and answered without records.
- Amended on 2027-01-02, at C19c: a partition whose fetch has read batches and then meets a
  stretch that cannot be read is answered with those batches, and only a first stretch that
  fails answers KAFKA_STORAGE_ERROR. The next fetch gets the error at the offset that cannot be
  read. Before, a file left in place whose object is gone (K93) kept a consumer from the
  records before it too. Kafka 3.9.1 reads one segment a partition a fetch, so a failed read
  there never takes readable records with it. It holds for level-0 files and for rows.
- Amended on 2026-12-21: the cache is the `foyer-memory` crate, in memory only, with no disk tier.
  Its limit is `MDS_SEGMENT_CACHE_BYTES`, by default a quarter of the memory the process may use.
- Amended on 2027-01-01 by K94: the ranges of lane files and the parts of index objects are kept in
  a second cache, with its own limit.

**K43. Waiting fetches poll high watermarks every 50 ms.**
- One poller per broker reads the counters `d/{t}/{p}/l` of the partitions that waiting fetches
  need, Stale, in `TransactGet`s of up to 100 keys, every 50 ms, and wakes the fetches whose
  partitions moved. The interval is fixed; there is no adaptive polling.
- Reason: consumer latency is the flush (up to 250 ms) plus up to 50 ms, and the reads are served
  from a replica's memory.
- Amended on 2026-12-21: the poller reads the partitions that a fetch reached the end of since the
  last poll, whether the fetch waits or not, and reads nothing when there are none. A partition
  not held is read at once. Bounds held are replaced only by ones read at a later file record, so an
  end held never goes back. Bounds read more than 1 s ago are read again by the next poll when a
  fetch asks about the partition.
- Amended on 2026-12-22: bounds read more than 1 s ago are read before the fetch that asks about
  the partition is answered, in the same read as the partitions not held, as Kafka 3.9.1 answers
  every fetch from the current end. The poll reads only the partitions fetches reached the end of.

**K44. Fetch has its own backpressure, gated like produce.**
- The broker counts in-flight fetch bytes (responses being built and sent), with a limit derived
  from its memory. Over it, connections wait before reading their next request, as in K41.
  Responses already being built finish.
- Amended on 2026-12-21: what is counted is the bytes of the record batches in a fetch answer, from
  the moment the answer takes room until it is written to its connection or the connection is gone.
  A fetch gathers its batches first, shared with the file cache, and then takes room for them in a
  gate of its own, of the same type as the request gate, waiting in order; one answer larger than
  the limit waits until nothing else is held. An answer with no records takes none. While the gate
  has no room, a connection that has sent a fetch reads no further request. The limit is
  `MDS_FETCH_MEMORY_BYTES`, by default an eighth of the memory the process may use.
- Amended on 2026-12-22: the limit is shared. When clients that do not read their answers fill it,
  the clients that do read wait too, until the broker closes the stalled connections after 10 s. In
  a load test with a 16 MiB limit and half the consumers stalled, the others waited up to 9.7 s at
  the 99th percentile and 39 ms at the median. Kept as it is: one limit, no rule per connection.
- Reason: fetch holds memory apart from produce, so it gets its own limits, and the same read
  gate keeps one mechanism.

**K45. The group state machine is sans-io, in `mds-kafka-broker-core`.**
- It takes events (a request, a timer that fired, the result of a write) and returns actions
  (answers, the `Submit` to make, timers to set or cancel). The server drives it with tokio and
  pulicat's client; the machine holds no clock and does no I/O.
- Reason: the transitions T1–T31 of groups.md become table-driven tests, red then green, and the
  simulation drives the same code. Pulicat's state machines are built the same way.

**K46. Background jobs give way to produce and fetch.**
- No new merge, GC batch, retention page or sweep batch starts while the produce gate (K41) or
  the fetch gate (K44) is closed, and compaction's in-flight bytes are capped by a limit derived
  from the broker's memory. Work already running finishes.
- Amended on 2026-12-14 by K50: compaction also uses at most 25% of each broker's NIC in each
  direction, so produce and fetch always have the other 75%. The copy throttle is at least the
  ingest rate, so compaction keeps up.
- Reason: each kind of work gets its own backpressure, so background jobs cannot starve produce
  and fetch. Foreground traffic comes first, and the jobs catch up when load drops.

**K47. Job intervals and delays are broker settings.**
- The retention interval (5 min), the liveness interval (5 min), the group retention interval (10
  min), the GC delay (10 min), the orphan sweep delay (1 h after a fence) and the level-0 minimum
  age (5 min) are settings of `manifester serve`, with these defaults.
  (Amended on 2026-12-14 by K50 and K51: the liveness interval and the level-0 minimum age go; the
  split, window, lane and reservation settings of design.md's knobs table join them.) They are process settings,
  not Kafka broker-resource configs (K17). Operators may tune them, and the simulation sets them
  short.
- Reason: the conventions forbid a parameter that only tests use. These are real operating knobs,
  and they let the simulation reach days of behaviour in seconds.
- Amended on 2026-12-29 by K73 and K74: the retention interval drives every job of a broker except
  the group jobs, the settings have names, and the producer history joins them.

**K48. A level-0 file commits with one Append that moves every partition's counter.**
- A broker flushes a file `wal/{run}/{seq}` every 250 ms or 8 MiB (K40), holding a slice of every
  partition it received. Its one `Submit`: `Put w/{run}/{seq}` if absent, `Check f/{run}` absent,
  `Check t/{num}` per topic, and one Append (D91) on the counter `i`, the cluster's gapless ingest
  sequence. The Append's `also` lists every partition's offset counter `d/{t}/{p}/l` with its record
  count; its value is the file record (file name, and per partition: topic, partition, byte start,
  byte length, record count); its `put_if` lists each idempotent producer-partition state
  `d/{t}/{p}/p/{pid}` at the version the broker read.
- A partition's base offset is its new counter minus its count. Raft order makes a partition's
  offsets increase with the ingest sequence. Producers get their base offsets as before.
- No entry row per partition is written at commit. A file record is about 20 bytes per partition
  (about 6 KB at 288 partitions). The 64 KiB value cap allows about 3,200 partitions per file;
  beyond that the broker writes more than one file in a flush.
- A `put_if` mismatch aborts the Submit. The broker reads the producer states again, checks the
  sequences again, and commits again, as today.
- Reason: at the 1 GB/s benchmark (6 brokers, 288 partitions) the old commit needed 579 ops and 6
  `Submit`s per file, which breaks K4. One Append keeps K4 whatever the partition count (D91).
- K26's locators point at the ingest sequence of the file record instead of an entry.
- Amended on 2026-12-17 by K59 and K60: `put_if` no longer holds producer state, only the claim of a
  producer not seen before, and a partition may have several slices in a file record.
- Amended on 2026-12-29 by K66: the file record also holds the time of its commit.

**K49. Recent data is read from the `i/` records, kept in memory.**
- Brokers follow `i/` with a Scan from the last sequence they saw and keep the file records of data
  not yet split (the last few seconds) in memory. A fetch of fresh data finds its file and byte
  range there, with no pulicat read.
- On a cache miss (for example a restarted broker), the broker Scans `i/` from the planner's
  complete-sequence watermark (K51), which covers only data not yet split. There is no warm-up
  step: the fetch waits for that Scan.
- A fetch at offset X of partition p: Scan `d/{t}/{p}/l/` from X+1 as today. If the entry or
  window record found contains X (its base is at most X), read through it. Otherwise X lies in data
  not yet split, and the `i/` records give the file: splits of later sequences may commit first, so
  an entry found past X is not enough.
- Reason: with no entry row per partition at commit (K48), the file record is the only locator for
  the last few seconds. The split's entries take over after that.
- Amended on 2026-12-21: a fetch looks in the file records in memory first. It Scans
  `d/{t}/{p}/l/` only when they do not hold X; then an entry that contains X is read through, and
  otherwise the file records are read again from the watermark. A slice's offsets come from K63.
- Amended on 2026-12-21: the read of `pl/wm` comes with E19, which writes it. Until then a broker
  follows `i/` from the first record and keeps every record.
- Amended on 2026-12-29 by K65: from E18 on, a broker follows `i/` from the first record that still
  exists, and drops the records that were trimmed.

**K50. Compaction copies each byte once: split into lane files, in windows.**
- This replaces K28. It is file compaction; Kafka's log compaction (`cleanup.policy=compact`, K13)
  stays a different, later feature.
- **Split.** Every 4 s (maxDelay 4 s, or maxBytes 4 GiB, or maxFiles 1,024) the planner (K51) gives
  one worker the committed level-0 files of a consecutive range of the ingest sequence. The worker
  GETs each file once, regroups the bytes by partition, and writes one lane file per lane per window
  it touches (multipart, 64 MiB parts, out of order allowed). A lane is a fixed group of
  partitions: fast partitions are jump-hashed into 16 fast lanes, slow partitions into 8 slow lanes.
  A partition's bytes from one split sit together in its lane file (about 14 MB at the benchmark;
  S3's best GET size is 8 to 16 MiB). Fast partitions are never copied again.
- **Fast and slow.** A partition is fast when its rate times the split interval is at least the
  slice target S* = 8 MiB (a rate of 2.1 MB/s or more at 4 s). The planner measures the rate from
  the commits.
- **Windows.** Every lane file belongs to one commit-time window: 5 minutes for fast lanes and 1
  hour for slow lanes. Splits cut at window boundaries. No merge ever crosses a window.
- **Slow partitions.** A slow lane merges consecutive runs of one lane, level and window, below the
  complete-sequence watermark, on a K schedule that reaches S*: n = ceil(log2(S*/slice)), split
  into at most copyBudget - 1 parts of at most 6 each, K = 2^part. The copy budget is 3 (the split
  is copy 1) and the hard ceiling 4; maxJobInputs 64; maxFileBytes 2 GiB. When the window closes, a
  closeout merges the leftovers. Slow partitions carry under 1% of the bytes at the benchmark, so
  cluster write amplification stays about 1.0.
- **Split commit.** The worker puts one entry per partition, `d/{t}/{p}/l/{end}`, pointing at the
  lane file range. That is more than 100 ops, so it takes several `Submit`s: entries first, then
  the last `Submit` advances the complete-sequence watermark and marks the level-0 files dead into
  `gc/`. Readers stay correct throughout: a partition without its new entry yet still resolves
  through the `i/` records, and level-0 files are deleted only after the 10-minute grace.
- **Bandwidth.** Compaction uses at most 25% of each broker's NIC in each direction (K46). Its copy
  throttle is at least the ingest rate.
- Reason: every byte is copied once (measured 1.0 copies per byte, 23% of the 25% cap, 70 GETs per
  GB for data older than 16 s, in the simulator at the benchmark). The alternative, an adaptive
  tiered design (level-0 split every 0.26 s, lanes by share, K schedules [8,8], one-command job
  commits, all ranges in pulicat), was rejected: 3.0 copies per byte and about 10.8M rows, or with
  automatic K schedules 2.0 copies and about 351M rows; its 200 MiB/s copy throttle saturates at 1
  GB/s ingest; and its one-command commits exceed pulicat's 100-op limit.
- Reconsidered on 2027-01-01 against a tier pipeline, and kept. That pipeline merges level-0 files
  into level 1 at 32 to 64 files or after 5 to 15 minutes, merges further only on triggers, and
  keeps every pointer in pulicat. Calculated at the benchmark, it leaves about 4.6M to 65M rows at
  7 days, because nothing moves rows to S3.
- Amended on 2027-01-01 by K80: a lane is also chosen by the topic's retention class.
- Amended on 2027-01-01 by K81: log compaction is designed together with this, and built in its own
  experiment after E19.
- Amended on 2027-01-01 by K83: a partition is fast from 1 MiB a split, not from 8 MiB.
- Amended on 2027-01-01 by K91: a slow lane has 5-minute windows and one merge at the close of the
  window. The K schedule, the tier merges, the copy budget of 3 and the 1-hour window go.

**K51. One central planner places the jobs; objects are deleted by recorded name.**
- The planner is a single job on the live broker with the highest hash("planner", node_id) (K30's
  rendezvous, used for this one job). Two planners during a membership change are harmless, because
  every job write is version-checked.
- It plans splits, merges, sealing, retention and GC. Each job gets a lease with an epoch. The
  planner reassigns a job whose lease expires, and a late commit of the old epoch aborts. Workers
  are the brokers.
- **GC.** There are no liveness lookups. A job's commit marks its inputs dead and queues them in
  `gc/`; an object is deleted 10 minutes after it died (the read grace). A reserved output that
  never committed is deleted after a 15-minute reservation TTL, by its recorded name. A multipart
  upload is aborted by its recorded upload id. S3 is never listed. The orphan sweep for fenced runs
  stays.
- Reason: one planner sees the whole picture (rates, lanes, windows), which per-partition owners
  could not; the lease and the version checks keep it stateless.
- Amended on 2026-12-29 by K67: the planner does not delete level-0 files. Each file's own run does,
  from the queue `gc/{run}/{due}/{seq}`. The planner's queue is for lane files and index objects.

**K52. A lane-window is sealed and indexed once; retention removes whole windows.**
- A lane-window is sealed when its window has closed, all its level-0 data is split, and no merge
  is pending or running. Nothing in it can change any more.
- The planner writes one immutable index object to S3 per sealed lane-window: every partition's
  ranges in every file of that lane-window, about 40 bytes per range, about 54 KB at the benchmark.
  Then it swaps pulicat's rows: for each partition, it overwrites its last entry key in that window
  with a window record (index object and position), then deletes the window's other entries
  **newest first** (deleting oldest first would send a Scan from X to the wrong range). The
  window's file rows collapse into one lane-window record that names the index object, so GC can
  delete the files by name. Brokers GET an index object once and cache it forever.
- **Retention (amends K31).** Whole windows expire. The planner moves each partition's log start
  past expired window records and queues the window's files and index object for GC.
- **Rows at 7 days.** About (P + L) x T/W: about 0.61M window records at the benchmark plus about
  0.16M rows of splits in flight (measured about 0.77M), against about 10M for the tiered design
  and about 5M for the earlier per-run design.
- Reason: ranges are written once, to S3, after nothing can change them; pulicat keeps one row per
  partition per window.
- Amended on 2027-01-01 by K80: a window's files are queued for GC once every partition in them has
  let go of the window, not when one partition's window record expires. A lane holds the topics of
  one retention class, so that wait is short.
- Amended on 2027-01-01 by K82: the index objects of sealed windows are merged into one an hour and
  one a day, so the rows at rest no longer grow with T / W.
- Amended on 2027-01-01 by K89, K90, K92 and K94: an index object's name is reserved by its job;
  one kind of row points into it at every level; retention steps by window and by hour, and a lane
  step frees the files; and brokers keep parts of index objects in a bounded cache, not every
  object for ever.

**K53. Metadata answers a broker in the client's own zone, and every broker takes every partition.**
- Zero traffic between availability zones: producers and consumers talk only to a broker in their
  own zone. Metadata answers, for every partition, one live broker in the client's zone, and a
  client sticks to that broker. So every broker receives every partition. There is no partition
  ownership and no per-partition routing, not even hashing within a zone.
- A cluster has at least 3 brokers, one per zone. If the client's zone has no live broker, the
  broker the client is connected to logs an error and answers itself for every partition, so the
  client keeps working through it until a broker in its zone is back. Only then does data cross
  zones. Decided on 2026-12-14.
- Kafka's own names that contain the old word (NOT_LEADER_OR_FOLLOWER, the Metadata response's
  leader field) are used as Kafka defines them. The field names the broker the client should use.
- Reason: brokers are stateless like app servers (K3, K7), and a cross-zone byte costs money and
  breaks the rule.
- Amended on 2026-12-17 by K58: "the client's zone" is the zone the client names. A client that
  names no zone is answered any live broker, of any zone, so its data may cross zones. Zero
  cross-zone data stays the rule for every client that names its zone.

**K54. A client names its zone in its `client.id`.**
- The `client.id` is read as items separated by commas, and the item `mds_az=<zone>` is the client's
  zone, as in `my-app,mds_az=use1-az2`. The value is compared as it is with the zone each broker
  registers (`rack` in `b/{node_id}`).
- A client with no `mds_az` counts as in the zone of the broker it is connected to. If that broker
  has no zone either, the broker answers itself.
- Several live brokers in the zone: the one with the highest hash of the client (client ID and
  address) and the node ID. A client gets the same broker whichever broker it asks. Partitions are
  never hashed.
- Known gap: a client with no `mds_az` can ask a broker of another zone on a later Metadata request,
  and then moves there and sends data across zones. A map from subnets to zones in the broker's
  configuration, used when there is no `mds_az`, can close it later without changing clients.
- Reason: the Metadata request has no zone field, and every client can set its `client.id`
  without a code change. Similar systems name the zone the same way and also offer the subnet
  map. Decided on 2026-12-15.
- Amended on 2026-12-17 by K58: a client with no `mds_az`, or an empty one, no longer counts as in
  the zone of the broker it is connected to, and a broker without a zone no longer answers itself
  for it. It is answered any live broker, chosen by the same hash of the client over all live
  brokers. This settles the known gap: such a client gets the same broker whichever broker it
  asks, so it no longer moves when it asks another broker, but that broker may be in another
  zone. The subnet map stays a possible later addition.

**K55. Topic lookups are Linearizable, with no cache until Produce.**
- Metadata and the topic and config requests read the catalog from pulicat (Linearizable) each time.
- Reason: a cache that is read again only on a miss would keep answering a topic that another broker
  deleted or grew. Metadata requests are rare. Produce gets a cache in E15, where each commit checks
  that its topics exist (K22). Decided on 2026-12-15.
- Amended on 2026-12-21: Fetch uses the cache Produce uses, kept 2 s, by name and by topic ID. A
  deleted topic can be fetched for up to 2 s.
- Amended on 2026-12-22: Fetch by name (versions 4 to 12) reads its topics from the catalog,
  Linearizable, in one read per request, as ListOffsets does; a fetch that waits looks them up
  once, when it arrives. Reason: after a topic is deleted and created again under the same name,
  the cache could serve the deleted topic's records as the new one's, so a consumer skipped
  records of the new topic or was answered a false OFFSET_OUT_OF_RANGE. Fetch by topic ID keeps
  the cache: an ID names one topic only, so a deleted topic can still be fetched by its ID for up
  to 2 s, and is then answered UNKNOWN_TOPIC_ID.

**K56. A broker that cannot heartbeat for 9 s stops answering.**
- The time runs from the moment the last heartbeat that succeeded was started. At 9 s the broker
  closes its client connections, registers as a new run once pulicat answers, and serves again.
- Reason: at 9 s the other brokers may fence the run (K23), and a broker cut off from pulicat cannot
  know it. It would go on answering from an old list of brokers. If pulicat itself is down for more
  than 9 s, every broker drops its clients; topic requests fail by then anyway, because they read
  pulicat (K55). Decided on 2026-12-15.

**K57. Topic names that differ only in `.` and `_` can exist together.**
- Kafka 3.9.1 refuses to create `a_b` when `a.b` exists, with INVALID_TOPIC_EXCEPTION, because the two
  clash in its metric names. This broker creates both. It is a listed difference in
  [compatibility.md](compatibility.md).
- Reason: topics are stored by number (K20), so the two never meet. Refusing would need one more key
  per topic, written by every create and removed by every delete. Decided on 2026-12-16.

**K58. A client that names no zone is answered a live broker of any zone.**
- A client with no `mds_az` item in its `client.id`, or an empty one, is answered, for every
  partition and as the controller, the live broker with the highest hash of the client (client ID
  and address) and the node ID, among all live brokers of every zone. It gets the same broker
  whichever broker it asks, and such clients spread over all brokers. A client that names its zone
  is answered as before: a live broker of that zone, or, when the zone has none, the broker it is
  connected to, with an error logged. Zero cross-zone data stays the rule for every client that
  names its zone.
- When the live brokers are in more than one zone, Metadata logs a warning that names the client
  ID for each such client. DescribeCluster answers the same broker and logs nothing.
- Cost: with 3 equal zones, about two in three of these clients send their data across zones.
- Reason: a client whose zone is unknown has no zone to stay in, so the broker prefers a stable,
  even choice over guessing: the same broker from every broker, with such clients spread over all
  brokers. Counting the client as in the zone of the broker it asked made it move to another zone
  whenever it asked a broker of another zone (the gap of K54). Decided on 2026-12-17.

**K59. A broker keeps its producers' state in memory, and pulicat keeps only who owns each producer.**
- Decided on 2026-12-17. It replaces K26's producer state in pulicat, and K48's `put_if` of it.
- The working state, the last 5 batches of each producer on each partition with their offsets, is in
  the memory of the one broker that owns the producer. A producer is owned; partitions are not.
- `po/{pid}` names the run that owns the producer, and the runs that owned it before, from the first
  one replaced in the last 5 minutes on.
  A producer not seen before is claimed in the file's own commit, as a `put_if` absent. It is written
  again only when the producer moves.
- A producer moves when its batch reaches another broker. That broker takes it in one `Submit`:
  `Put po/{pid}` @v, and `Put pt/{old run}`. Every file commit checks `pt/{own run}` at the version it
  knows, so a commit the old run sends later aborts. The old run then reads `po/` of the producers in
  its file, answers NOT_LEADER_OR_FOLLOWER for those it lost, forgets them, and commits the rest. It
  reads `po/` of every other producer it remembers before it uses it again: `pt/` does not say which
  producer was taken.
- After the take, the new owner rebuilds the state from the footers of the files the earlier owners
  committed, from the first file of the last 5 minutes on: longer than the 2 minutes a Java producer
  retries, and equal to librdkafka's. Time only picks that first file. Every file after it in the log
  is read whatever its own time says, because each file's time comes from the clock of the broker that
  committed it, and clocks differ: a cut by time alone could keep a file and drop a later one. It finds them by name: `w/{run}/{seq}`, counted down from the run's `reserved`. That
  record lists the batches of the footer that were refused. Footers already read are kept for the next
  producer taken from the same run, since a broker's producers all move within seconds.
  Files are put in order by the log position at which their `w/` record was written, since a producer can
  move away from a run and back.
- A commit whose outcome is unknown is sent again until pulicat gives a definite answer. Its first op
  is `Put w/{run}/{seq}` if absent, so it applies at most once, and a late copy aborts. Going on without
  knowing would let that copy store a batch whose retry is already in another file. When the answer is
  that the file was committed, the run forgets the producers in it and rebuilds them from its own files.
- A batch is refused only while the run still owns its producer: the commit's check of `pt/{own run}`
  shows that, or a read of it when the file has nothing to commit. Otherwise the memory may be out of
  date, and a wrong OUT_OF_ORDER_SEQUENCE_NUMBER can end a producer.
- A duplicate of a batch this run stored is answered from memory, with its offset. A rebuilt state does
  not know offsets, so a duplicate found in it answers DUPLICATE_SEQUENCE_NUMBER. Kafka has this code for
  a broker that knows the batch is stored and no longer knows where: the Java client, librdkafka and
  franz-go report success without an offset. Looking the offset up would mean reading every file record
  since that file, at the moment a broker has died and all its producers retry.
- Limit: a producer that moves after 5 quiet minutes on a partition is unknown there, so any sequence
  is accepted, as Kafka 3.9.1 does for a producer it has forgotten.
- Reason: at 1 GB/s of 16 KB batches the state would add up to 12 MB a second to pulicat's log,
  against about 0.65 MB for the rest of the commits (calculated), and one DynamoDB partition key takes
  about 1 MB a second. Clients stay with one broker (K53, K58), so a producer moves only when a broker
  stops, is declared dead or joins. Memory alone is not enough: the retry after a broker's death
  reaches a broker that has never seen the batch, and a stalled broker can wake and commit a batch
  that was already stored through another one.
- Also found: the state could not have held its own file's ingest sequence, as K48 had it. That number
  is given when the commit applies, and a `put_if` value is stored exactly as sent.
- Amended on 2026-12-29 by K67 and K74: the 5 minutes are the default of a setting, and the count
  down from a run's `reserved` stops at the last number whose `w/` record was deleted.
- Amended on 2026-12-30: "it applies at most once, and a late copy aborts" holds only until the
  file is collected and its `w/` record deleted (K67 as amended, issue #61).

**K60. A file record lists slices, and sequences are checked just before the commit. Proposed on
2026-12-17, confirmed on 2026-12-18.**
- A file is put to S3 with every batch it received. Just before its commit the broker checks the
  idempotent batches, in order, against the producer state it holds in memory (K59). Refused and duplicate batches are left
  out of the file record: a partition may be listed more than once, and its offsets run on from one
  slice to the next. Bytes in no slice are never read.
- So the file record, not the footer, says which bytes count. A split reads the record.
- Reason: checking before the put would need a guess at the result of every file still on its way,
  and a producer can be taken by another broker until the commit.
  Writing the file again after a refusal would cost a second put inside the commit order, at the
  worst moment: when a broker dies and its producers retry elsewhere. A refused batch costs at most
  one more slice, about 20 bytes.

**K61. Files are put side by side and committed one at a time. Proposed on 2026-12-17,
confirmed on 2026-12-18.**
- A broker puts up to 4 files at once, and commits them in the order they were filled, one `Submit` at
  a time. A busy broker closes files at 8 MiB, so it commits more than the 4 times a second of K3.
- Reason: a producer's next batch is checked against the state its previous one left, so a later
  file cannot commit first. The put is the slow part, and it needs no order.
- A file S3 does not take for 10 s is given up: its batches answer KAFKA_STORAGE_ERROR, which clients
  retry, and nothing was stored.

**K62. The calls a broker makes for clients share 48 slots. Proposed on 2026-12-17,
confirmed on 2026-12-18.**
- Pulicat refuses more than 256 requests in progress on a connection, and 1,024 in all. Topic
  lookups, configs, producer IDs and producer moves wait in the broker for one of 48 slots. The
  commit, the heartbeat and the registry do not.
- Reason: 20 brokers with 48 slots and 3 calls of their own make 1,020, so neither limit is met, and
  a flood of Metadata requests cannot crowd out a commit or a heartbeat.
- Amended on 2026-12-29 by K75: the calls of the background jobs wait for these slots too.

**K63. A slice's base offset comes from `i` read together with the partition's counter. Decided on
2026-12-21.**
- A file record holds no offsets, and a Scan of `i/` returns only the record. A broker reads `i`,
  `d/{t}/{p}/l` and `d/{t}/{p}/s` in one TransactGet: just after record `i` the partition ended at
  `l`. Counting the partition's records back through the file records it holds gives each slice's
  end, and its base is its end minus its count.
- Example: `i` = 9001 and `d/17/3/l` = 1250, and record 9001 holds 50 records of `orders`-3: that
  slice holds offsets 1200 to 1249.
- The poller (K43) reads `i` in the same TransactGet as the counters, so it costs no extra call.
- Reason: counting forward from the first record works only while a broker holds every record since
  the first, which ends when the planner's watermark trims them (K51). Returning the counters from
  a Scan would change D91.

**K64. Retention and trim run on one broker, the one the planner's hash names. Decided on
2026-12-29.**
- In every pass (K73), the live broker with the highest hash("planner", node ID) moves the log
  starts of all partitions and finds the files that are dead. K30 and K31 already read this way
  after K51 and K52. The planner's other jobs come with E19.
- Until E19 writes entries and windows, retention works on the slices of the file records that the
  broker holds in memory. The broker reads `i` and each partition's `l` and `s`, Linearizable, and
  puts a new start at the version it read. A version mismatch means that DeleteRecords moved the
  start, and that partition waits for the next pass. The start never moves back and never passes the
  end.
- Rejected: one owner per partition, as the E18 text of plan.md had it.
- Reason: a level-0 file holds slices of many partitions. It is dead only when every slice is below
  its partition's log start or belongs to a deleted topic. One owner decides that from memory.
  Owners per partition would need a second step by another broker.
- Amended on 2026-12-30: the `Submit` that moves log starts also checks that the topic of each start
  still exists, so it moves at most 50 starts, not 100. Each put may bring a check of its own, and a
  `Submit` holds 100 ops. Without the check, a late put could bring back a key of a topic whose keys
  are already cleared (K70).

**K65. Trim removes the oldest file records, in order, up to the first live one. Decided on
2026-12-29.**
- The trim point is the smallest ingest sequence, over all partitions, of a partition's first live
  slice. A slice of a deleted topic counts as dead. Every file record below the point is dead.
- The owner goes from the oldest record up to the trim point, 50 files a `Submit`. For each file it
  puts `gc/{run}/{due}/{seq}` (K67) and deletes `i/{seq}` if it exists. The delete is the claim, so
  two owners during a membership change queue a file once.
- A broker starts at the first file record that exists. When a record it reads is past the next
  number, the records between were trimmed, and it drops what it holds below. In each pass it drops
  trimmed records from memory. A read that finds no record for its offset reads the bounds again,
  Linearizable. A fetch then answers OFFSET_OUT_OF_RANGE when the offset is below the start, and a
  ListOffsets search goes on from the new start.
- Cost: one partition with long or infinite retention keeps every later file in S3 until E19. A
  topic that is only compacted (K72) does this from its first record.
- Rejected: deleting the object of any dead file and marking its record dead, with the records still
  trimmed in order. It would free S3 earlier, but E19 replaces the trim point, so the simpler rule
  is enough until then.
- Rejected: deleting any dead record. A broker finds a slice's offsets by counting back over the
  records it holds (K63). A restarted broker would count across a hole and could serve wrong bytes,
  so it would need a floor per partition.
- Reason: in-order trim leaves no hole among the records, so K63's count stays right.

**K66. `retention.ms` counts from the commit time. Decided on 2026-12-29.**
- The file record gains `created_ms`, the committing broker's clock at the commit. Before this, only
  `w/{run}/{seq}` held that time.
- For a topic whose `cleanup.policy` holds `delete`, the new log start is the end of the longest run
  of slices, from the oldest, that are older than `retention.ms`. Then `retention.bytes` applies:
  the oldest slices go while the bytes left stay at or above the limit.
- A file record with no time was written before this change. It counts as expired.
- Rejected: the largest record timestamp of each slice, which is Kafka 3.9.1's rule. It adds about 6
  bytes per slice to every file record.
- Reason: one time per file is enough, and E19's windows are periods of commit time too (K50). It is
  a listed difference in [compatibility.md](compatibility.md).

**K67. The run that wrote a level-0 file deletes it from S3. Decided on 2026-12-29.**
- A dead file waits in `gc/{run}/{due}/{seq}`, the queue of K29. `due` has 20 digits and is the time
  of the trim plus the GC delay. The object is `wal/{run}/{seq}`.
- A live run collects its own queue. It collects a file only when its own commit of that file has a
  definite answer. The live broker with the highest hash of the run number collects the queue of a
  fenced run.
- To collect, the broker deletes the due objects by name, one object a call and 8 calls at once.
  Then one `Submit` deletes their `gc/` and `w/` keys and raises `collected` in `r/{run}`, the
  highest file number collected. A queue is not in the order of the numbers, so a file below
  `collected` may still wait in it; every file the run committed below `collected` is dead all the
  same. The rebuild of a producer's state (K59) stops there.
- A live run holds `collected` below a file whose commit ended with no definite answer. If that file
  was never committed, nothing queues it, and the sweep (K68) looks only above `collected`.
- A run's queue stops at the first DELETE that fails, and the entry stays for the next pass. A crash
  between the DELETE and the `Submit` repeats the DELETE later, and S3 accepts a DELETE of a missing
  object.
- A live run that uploaded a file it will not commit queues it before it commits the next file, due
  after the orphan sweep delay.
- Rejected: one owner for all files, with the queue `gc/{due}/{object}` that design.md shows for
  E19. That owner needs a number in `r/{run}` that says which commits are settled, or it trusts that
  no run sends a commit again 10 minutes later.
- Rejected: S3's DELETE of many objects in one call.
- Reason: `w/{run}/{seq}` is what stops a commit from applying twice (K59), and only the run knows
  whether it can still send the commit again. Correctness never rests on a deadline (rule 5 of
  [design.md](design.md)). E19 adds a second queue, for lane files and index objects.
- Amended on 2026-12-30: the S3 client is built with its bulk delete off, so that one object is one
  DELETE by its name. With it on, the client sends the request that deletes many objects also for
  one name.
- Amended on 2026-12-30: a live run may collect a file once it will send no commit of that file
  again, also when the commit ended with no definite answer. The trim queues only files that have a
  file record, so a file it queued was committed.
- Amended on 2026-12-30: a file that the run committed below `collected` may still be live. A file
  that the run gave up is collected too, and can raise `collected` past committed files that a
  partition still needs. This is safe: a file given up waits for the orphan sweep delay, which is
  never below the producer history (K74), so every file committed before it is older than that
  history by then, and a rebuild, which reads no file up to `collected`, needs none of them. A
  committed file is still deleted only once the trim has queued it.
- Amended on 2026-12-30: collecting the queue of a fenced run does not raise `collected` until the
  run is swept. Which of its commits had no definite answer was known only to the process that is
  gone, and the sweep looks only above `collected`. Before that only the sweep raises it, over
  numbers that it found without a `w/` record and whose objects it deleted.
- Amended on 2026-12-30: the `w/` record does not refuse every copy of a commit. The run knows
  whether it will send the commit again, but not whether a copy that it already sent can still
  arrive. Pulicat keeps a transaction whose caller gave up, with no limit on its age. A copy that
  applies after the file was collected finds no `w/` record, and the file is committed a second time
  with its object gone. So a late copy aborts, as K59 says, only until its file is collected. Model
  checking found this, and tests of the broker against a fake pulicat reproduced it. It is a known
  limit and is not fixed (issue #61). No fix is chosen. What each would cost:
  - Keep the `w/` record, marked dead, until the run is fenced and swept: one small key for each file
    of a live run. This held in the model.
  - Abort a commit whose file number is not above `collected`: not enough alone. `collected` stays
    below a file whose commit ended in doubt, while later files are collected.
  - Send all copies of a commit under one transaction ID: not enough for a copy that waits long,
    because pulicat remembers an ID for 8,192 log positions.

**K68. The cleanup of a fenced run keeps its fence for ever. Decided on 2026-12-29.**
- The sweep runs once, the orphan sweep delay after `fenced_ms`. It deletes from S3 every number
  from `collected` + 1 to `reserved` that has no `w/` record, and then writes `swept_ms` in
  `r/{run}`.
- When the run is swept and nothing is left under `w/{run}/` and `gc/{run}/`, the broker deletes the
  `po/` records of the producers that the run still owns, then `r/{run}` and `pt/{run}`. It never
  deletes `f/{run}`, which costs about 30 bytes per broker start.
- Rejected: a `Check r/{run}` exists in every file commit, and then deleting both keys. It costs one
  more op in every commit, and a file could hold 95 topics, not 96.
- Reason: `f/{run}` is what refuses a commit of a fenced run. Without it a broker that wakes from a
  long pause could commit again.

**K69. A producer's `po/` record goes after 24 hours idle, or with its run. Decided on 2026-12-29.**
- A live run deletes the record of a producer that has been idle for 24 hours, Kafka's
  `producer.id.expiration.ms`. The records of a fenced run's producers go with the run (K68).
- This replaces K31's deletion of producer state in the retention pass.
- Reason: producer state has been in the memory of the producer's owner since K59. `po/{pid}` does
  not say when the producer last sent a batch, so no other broker can tell that it is idle.
- Amended on 2026-12-30: a live run deletes the record of an idle producer when it forgets the
  producer in memory. The task that commits files holds that memory, so it does this just before it
  commits a file, at most once a minute. A run that gets no batches deletes no record; its records
  go with the run.

**K70. A deleted topic's keys are cleared one GC delay after the delete. Decided on 2026-12-29.**
- The job of K22 takes a `td/{num}` once it is older than the GC delay. The live broker with the
  highest hash of the topic number deletes the keys under `d/{num}/`, 100 a `Submit`, and then
  `td/{num}`.
- The topic's bytes go with their files, because trim counts its slices as dead (K65).
- Reason: a broker with an old topic cache would read a deleted counter as zero.

**K71. A new log start holds at once on the broker that set it, and after about 1 s on the others.
Decided on 2026-12-29.**
- The broker that answers DeleteRecords puts the new start among the bounds it holds, so it refuses
  a fetch below the start at once. Every other broker refuses it once the bounds it holds are 1 s
  old and read again (K43). That read is Stale (K27), so a pulicat replica that is behind adds its
  lag.
- Produce answers the log start that the broker holds in memory, or 0 when it holds none.
- Rejected: reading the start Linearizable in every fetch. K27 rejected Linearizable reads in Fetch
  for their cost.
- Amended on 2026-12-30: DeleteRecords reads the starts, moves those short of the offset asked and
  reads again, for at most 5 rounds. When the fifth read still finds one short, it answers
  KAFKA_STORAGE_ERROR, which clients retry. Without the limit it could try for as long as a deleted
  topic's keys are left, because the `Submit` moves no start of a topic that is gone (K64).

**K72. A topic that is only compacted has no retention and refuses DeleteRecords. Decided on
2026-12-29.**
- When `cleanup.policy` does not hold `delete`, retention skips the topic, and DeleteRecords answers
  POLICY_VIOLATION for its partitions.
- Reason: Kafka 3.9.1 does the same.

**K73. One interval drives the background jobs of a broker. Decided on 2026-12-29.**
- Each run has one loop, which ends with the run. Every retention interval it does four steps in
  order: retention and trim (K64), topic deletes (K70), the queues of dead files (K67), and the
  sweep and cleanup of fenced runs (K68). A step acts only on what this broker owns. Group retention
  keeps its own interval (K35).
- Before each batch the loop waits until the produce gate and the fetch gate are open (K46). A batch
  is one `Submit` or one group of 8 DELETEs.
- The settings, with K47's defaults: `MDS_RETENTION_INTERVAL_MS` 300000, `MDS_GC_DELAY_MS` 600000,
  `MDS_ORPHAN_SWEEP_DELAY_MS` 3600000 and `MDS_GROUP_RETENTION_INTERVAL_MS` 600000.
- Rejected: an interval per job, which adds three settings.
- Amended on 2027-01-02, at C19d: with compaction a run has three loops. The pass of this
  decision keeps its interval; on the planner its first steps are retention over windows and
  the lane step, and its last the deletion of dead lane files and index objects. The planner
  also plans every second, and every broker looks for a job every second and runs one at a
  time. Each loop makes one call at a time, and all of them stay inside the client's 48 slots.
  No setting is added. A plan inside the pass's loop would wait behind a long pass, and leases
  of 30 seconds would end.
- Reason: with one interval an object goes 10 to 15 minutes after its file died: the GC delay, and
  up to one interval more.
- Amended on 2026-12-30: the last two steps go run by run. A broker first collects the queue of its
  own run. Then, for each fenced run it owns, it collects the queue, sweeps and cleans up, because a
  run is forgotten only once its queue is empty.
- Amended on 2026-12-30: the wait for the gates has no limit. Clients that keep a gate of the planner
  closed stop its loop while its heartbeats go on, so no other broker takes its place. Retention and
  the trim (K64) then stop for the whole cluster, and no further file is queued to be deleted, until
  those clients leave. A test with slow clients of the produce gate reproduced it. It is a known limit
  and is not fixed (issue #10). No fix is chosen. The wait could end after some time, or one batch
  could go through in each interval, and either lets a job start while a gate is closed, which K46
  rules out. Or the time that a request may take to arrive could be limited.

**K74. The producer history is a setting, and the GC delay is never below it. Decided on
2026-12-29.**
- `MDS_PRODUCER_HISTORY_MS` is how far back K59 looks for the first file of a producer, 5 minutes by
  default. A broker refuses to start when its GC delay or its orphan sweep delay is below it, because
  the rebuild reads the footers of files that old, and their objects must still exist. A file that
  a run puts and will not commit is due after the orphan sweep delay (K67).
- The simulation sets both to about 110 s and gains a quiet time at the end, so a seed takes about
  2.3 times as long (estimated).
- Rejected: keeping 5 minutes fixed, with seeds about 4 times as long (estimated).
- Rejected: testing collection only in scenarios with fixed steps, and not in the seeds.
- Reason: a seed lasts 80 to 105 simulated seconds, so with 5 minutes fixed no seed would reach the
  deletion of an object.
- Amended on 2026-12-30: the simulation sets the orphan sweep delay to 110 s too, and a seed now
  lasts 425 simulated seconds. The 1,000 seeds of `make sim-kafka` take 2,733 s on 10 CPUs and
  4,987 s on 4 (measured); with the seeds of 80 s they took 1,307 s on 4.

**K75. Background jobs wait for the 48 slots of client calls. Decided on 2026-12-29.**
- A job makes one call to pulicat at a time, and each call waits for one of the 48 slots of K62.
- Rejected: a slot of their own.
- Reason: K62's sum for 20 brokers stays 1,020. One more call per broker makes 1,040, and pulicat
  refuses more than 1,024.

**K76. Two compatibility tests stay off the allow-lists, because of K37. Decided on 2026-12-29.**
- The conformance case `api_versions::ranges_equal_the_apis_table` and the kafka-cli test
  `broker_api_versions` expect Fetch from version 0. The broker lists Fetch from version 4 (K37), so
  they cannot pass even when DeleteRecords is served.
- `V1::Planned` is removed from the advertised table once DeleteRecords is served. The type then
  cannot hold an API that is planned and not advertised.
- Rejected: comparing with the table's advertised versions when the target is `manifester`.
- Reason: a conformance case asserts what Kafka 3.9.1 does (K1), and Fetch from version 4 is a
  listed difference.

**K77. The compose file runs one broker, and the benchmark runs in a container beside it. Decided on
2026-12-29.**
- `deploy/compose.yaml` starts DynamoDB Local 3.3.2, SeaweedFS 4.56, a step that creates the four
  DynamoDB tables, one pulicat role and one broker role.
- OpenMessaging Benchmark runs in a container on the same network, built from a pinned commit, with
  its Kafka driver and kafka-clients 3.9.1. The smoke run has 1 topic, 4 partitions, 1 KiB messages
  at 2,000 a second, 1 producer and 1 consumer group, with 1 minute of warm-up and 3 minutes of run.
- Rejected: three brokers, one per zone, in a second profile. A client that names no zone is sent to
  one broker anyway (K58).
- Rejected: running the benchmark on the host, which needs Java and Maven there.
- Amended on 2026-12-30: the benchmark's container shares the broker's own network (`--network
  container:mds-broker`). The broker tells every client to connect to `localhost:9092`, and that
  address is then right for the benchmark as it is for a client on the host.
- Amended on 2026-12-30: no service in the compose file waits for another; there is no `depends_on`.
  Pulicat exits while its tables do not exist, the broker exits when pulicat has not answered for
  30 s, and both are started again. podman-compose does not start a service when the one it depends
  on needed a step to finish first.

**K78. E18 raises the `kafka` line budget to 13,400. Decided on 2026-12-29.**
- The system has 11,741 lines of 11,800. E18 is estimated at about 1,500 more: storage 570, core 170
  and server 780. The kill signal stays at 14,950 lines.
- Reason: plan.md gave E18 a budget of 11,500 and assumed a start from 10,400 lines.
- Amended on 2027-01-01 by K108: for E19 the kill signal is 16,350 lines.

K79 is the decision on TLS, on `exp/E20-tls` until that branch is merged.

**K80. A lane holds the partitions of one retention class. Decided on 2027-01-01.**
- A lane is chosen by the topic's retention class, then by the partition's rate (fast or slow), then
  by jump hash. Each class has its own 16 fast and 8 slow lanes, so three classes give up to 72
  lanes.
- The classes to start with: retention of up to 24 hours, retention over 24 hours, and no delete
  policy (a topic that is only compacted, K72). The bounds are proposed and not decided yet; they
  are asked in the part on lanes.
- Amended on 2027-01-01 by K85: four classes (up to 1 day, up to 7 days, longer, never), so up to
  96 lanes.
- A lane-window's files are deleted once every partition in them has let go of the window.
- Reason: K50 chose lanes by rate only, and K52 queued a window's files for GC when a partition's
  window record expired. A lane file holds many topics. With a 1-hour topic and a 7-day topic in
  one lane, that either deletes the 7-day topic's data or keeps the 1-hour topic's bytes for 7
  days. Calculated: a 1-hour topic at 10 MB/s beside a 7-day topic holds about 6 TB more, about
  $138 a month, and more with its rate.
- Rejected: lanes by rate only, with files that wait for their longest-lived partition (the cost
  above). Lanes by rate only and a job that copies the live bytes out of a file that is 45% dead:
  up to about 2 copies per byte in mixed lanes, against E19's kill signal of 1.2, and a new kind of
  job.
- Amends K50 and K52.

**K81. Log compaction is designed with file compaction and built after E19. Decided on
2027-01-01.**
- The design of `cleanup.policy=compact`, the dedup by key, is written together with file
  compaction, so the formats hold the lane class of K80 and the fields that dedup needs from the
  start. E19 builds file compaction only. Dedup is an experiment of its own, after E19.
- Until it is built, K72 holds: a topic that is only compacted keeps every record.
- Reason: a dedup job replaces sealed lane-windows, which E19's invariants forbid, and E19 is
  already about 1,200 lines. Designing it later could force a change of format.
- Rejected: building both in E19 (about 800 to 1,200 more lines, a guess). Leaving the design out.
- Amends K50, which called log compaction a different, later feature, and the scope of E19.

**K82. Index objects are merged by age, and data is not. Decided on 2027-01-01.**
- The index objects of sealed windows are merged: those of the 5-minute windows of a fast lane into
  one an hour, and those of hours into one a day. A slow lane's windows are hours already and merge
  into days. A partition's window records are then swapped for one record of the merged object, as
  at the seal (K52). The lane-window records `lw/` fold in the same way. No lane file is read or
  copied, and a file still expires with its own window.
- Rows at rest for a partition: at most 12 for the current hour, 24 for the current day, and one
  for each day of retention. At the benchmark that is about 13K at 7 days and 21K at 30 days,
  against 0.63M and 2.7M with one row a window (calculated, not simulated). The rows in flight,
  about 0.16M, do not change.
- A fetch of old data reads its partition's part of a day's index object with one range GET, up to
  about 0.9 MB for a partition at the benchmark's rate.
- An index object still never changes: a merge writes a new object, and the merged ones go through
  `gc/`.
- Reason: K52's rows at rest are (P + L) × T / W, which grows with retention. At the benchmark they
  pass E19's kill signal of 2M rows at about 22 days of retention, and the class with no delete
  policy (K80) never stops growing. Offsets never overlap, so data needs no level that is rewritten
  to stay sorted (K50 has none). The index is what piles up with time, and it is about 40 bytes for
  each 14 MB of data.
- Rejected: hour-long windows for long retention (retention up to an hour late, about 260K rows in
  flight, and the class with no delete policy still grows by about 2.7M rows a year). One row a
  window, as before.
- The keys, the format of a merged index object and the swaps are designed in the part on sealing.
- Amended on 2027-01-01 by K91: a slow lane's windows are 5 minutes too, and merge into hours and
  days like a fast lane's.
- Amends K52.

**K83. A partition is fast from 1 MiB a split. Decided on 2027-01-01.**
- A partition is fast when its rate times the split interval is at least 1 MiB, which is 256 KiB/s
  at 4 s. K50 said 8 MiB. A fast partition is never copied after the split.
- With 288 even partitions, the copies per byte are 1.0 at 1 GiB/s and at 100 MiB/s, and 2.0 at 10
  MiB/s. With 8 MiB they were 1.0, 2.0 and 2.0 (calculated from K50's K schedule with the fewest
  merges).
- A fast partition's ranges at rest are 1 MiB or more, so old data costs at most 1,024 GETs per
  GiB, where it was 128.
- Reason: the GETs per GiB fall with 1 / slice. The first merge of 40 KiB slices removes about
  25,800 GETs per GiB. Going from 1 MiB to 8 MiB removes at most 896, about $0.0004 per GiB read
  back, and costs one more copy of every byte. The benchmark has no partition between 256 KiB/s
  and 2 MiB/s, so it does not show that copy.
- Rejected: keeping 8 MiB.
- To be confirmed in the simulator before C19-0. The size that slow lanes merge up to stays K50's
  8 MiB until the part on slow lanes asks about it.
- Amended on 2027-01-01 by K91: slow lanes merge once, at the close of the window, with no target
  size.
- Amended on 2027-01-01 by K101: a fast partition becomes slow only under half the bound, so its
  ranges at rest can be 512 KiB, and old data of such a partition costs up to 2,048 GETs per GiB.
- Amends K50.

**K84. E19 measures what a rewrite of old data would save, and builds none. Decided on
2027-01-01.**
- E19 exports the S3 GETs per GiB of fetched data by the age of the data, and the dead bytes of
  each lane-window. No job merges or rewrites a sealed lane-window.
- The rewrite of a sealed lane-window, for ranges that a replay reads in many GETs or for files
  that are mostly dead, is designed with log compaction (K81). Dedup needs the same step: a sealed
  window replaced by a new one.
- Reason: after K80 and K83 few cases are left: ranges under 1 MiB of the smallest partitions, and
  dead bytes from retention that differs inside a class, from DeleteRecords and from deleted
  topics. The measures show whether they matter.
- Rejected: a rewrite job in E19 (about 300 to 400 lines, a guess, and copies above 1 on the
  windows it touches). No rewrite at all.

**K85. There are four retention classes: up to 1 day, up to 7 days, longer, and never. Decided on
2027-01-01.**
- Class `a` holds topics with a delete policy and `retention.ms` of up to 1 day, `b` up to 7 days,
  and `c` longer ones. Class `n` holds topics whose data never expires: no delete policy, or a
  delete policy with `retention.ms` and `retention.bytes` both -1. A topic with `retention.ms` -1
  and a size limit is in `c`. A topic that is compacted and deleted goes by its retention, until
  the design of log compaction says otherwise (K81).
- A lane's name is its class letter, `f` or `s` for fast or slow, and its number: `bf9`. With 16
  fast and 8 slow lanes a class, there are up to 96 lanes. A lane with no bytes writes nothing.
- A topic's class is not stored: the planner reads it from the topic's record `t/{num}` and writes
  it into `la/{t}/{p}` with the partition's rate class and lane. A partition with no `la/` record
  yet is slow, in its topic's class, in the lane its hash gives.
- Reason: Kafka's default retention is 7 days, and with these bounds such a topic shares no lane
  with a longer one. A byte stays at most 1 day in class `a` and 7 days in class `b`.
- Rejected: up to 24 hours, longer, and never (a 7-day topic beside a 90-day topic stays 13 times
  its retention). Steps of 4 from 1 hour: eight classes and up to 192 lanes, more small files, each
  lane with bytes costing about $3.24 a month in PUTs.
- The bounds can change later at no cost to stored data: a partition's new data goes to its new
  lane at the next split.
- Amends K80, whose bounds were proposed.
- Amended on 2027-01-01 by K96: topics that are only compacted leave class `n` for a class `k` of
  their own, so there are five classes and up to 120 lanes.
- Amended on 2027-01-01 by K101: the planner places a partition with no `la/` record by the first
  split that holds it, so such a partition is slow only when that slice is under 1 MiB.

**K86. A topic may change its retention class at any time, and the bytes that this holds are
measured. Decided on 2027-01-01.**
- AlterConfigs and IncrementalAlterConfigs are served as in Kafka 3.9.1, whatever the change. The
  next Plan writes the partition's new class and lane into `la/{t}/{p}`, and the next split writes
  its data there. The windows written before stay in their lane files.
- A longer retention holds those files, with the dead bytes of the other partitions in them, for
  as long as the new retention. A change to a topic that never expires holds them for ever, until
  a rewrite of sealed windows exists (K84). Calculated: in a 7-day class at 100 MiB/s that is up to
  58 TiB, about $1,460 a month.
- The dead bytes of each lane-window (K84) show it.
- Reason: Kafka 3.9.1 allows these changes (K1), and refusing one is a difference that every client
  would meet.
- Rejected: refusing only a change into the class that never expires, with POLICY_VIOLATION, until
  the rewrite exists (about 20 lines, a listed difference, and no unbounded cost). Refusing every
  change of class (a rise from 7 to 14 days is common).

**K87. The split writes each batch's base offset into its header. Decided on 2027-01-01.**
- A level-0 file's batches carry no offsets (rule 3), and Fetch writes them in. The split knows
  every offset, so while it copies a batch it writes the base offset into the batch header. The CRC
  does not cover that field, and every other byte stays as the producer sent it (K38, K39).
- Fetch sends the batches of a lane file as they are stored.
- A range, in a lane file's footer and in an index object, and an entry hold the base offset, the
  end offset and the record count. The base is no longer the end minus the records, because dedup
  (K81) leaves fewer records than offsets.
- Reason: after dedup a batch must carry its own offset. With the offsets written at the split,
  a range that was deduped has the same format as any other, and Fetch has one path for lane data.
- Rejected: leaving the bytes untouched, with a flag and a second path in Fetch for deduped ranges
  (about 40 lines when dedup is built, and a second format).

**K88. A range is at most 16 MiB, and a lane file and an index object list their ranges. Decided on
2027-01-01.**
- A range is one partition's batches from one split, stored together. A slice over 16 MiB is cut on
  a batch boundary into several ranges, each with its own entry. One batch over 16 MiB is a range
  by itself.
- A lane file is its ranges, then a prost footer that lists them, the footer's length (4 bytes,
  big-endian) and the format byte, as in a level-0 file (K39). A merge reads the footers of its
  inputs and joins a partition's neighbouring ranges up to 16 MiB.
- An index object is one block for each partition, holding its ranges in offset order with the
  file of each, then a directory of the blocks, its length and the format byte. A window record
  holds the object, the position and length of its partition's block, and the base offset. The
  seal builds the object from the entries it reads to swap them.
- At the benchmark a partition's slice of 14 MB stays one range: 70 GETs per GB, about 22K entries
  in flight, and 54 KB for an index object.
- Reason: 16 MiB is what design.md's formula for GETs already assumed, and what one GET reads well.
- Rejected: 4 MiB (4 ranges for each slice at the benchmark, so 4 times the entries in flight and
  the index bytes, for a seek that reads 4 MiB and not 16). 8 MiB.

**K89. An index object has a name reserved by its job, and is never overwritten. Decided on
2027-01-01.**
- The seal, the hour merge and the day merge are jobs with a record in `jb/`, like a split. The
  job reserves the object's name, which ends with the job's number: `ix/{lane}/{window}/{job}` for
  a window, `ih/{lane}/{hour}/{job}` for an hour and `id/{lane}/{day}/{job}` for a day.
- The job claims its lane-window, lane-hour or lane-day with a `Put … if absent` of the record
  `lw/`, `lh/` or `ld/`, so two planners cannot both run it.
- The job PUTs the object, then marks its record written, and only then swaps the rows. A planner
  that takes a job over before it is marked written reserves a new name and PUTs again; the old
  name is deleted after the reservation TTL. One that takes it over later goes on with the swaps.
- The last `Submit` marks the lane record sealed or merged, queues the objects that were merged in
  `gc/`, and deletes the job.
- Reason: a row points at a byte position inside the object. With K52's fixed name and no job
  record, a planner with an older view (from before a closeout merge, for example) could PUT
  different bytes under rows that already point into the object, and fetches would read the wrong
  ranges.
- Rejected: fixed names, which are safe only while two planners always build the same bytes.
- Amends K52's names.

**K90. One kind of row points into an index object at every level, and a day's row lists its
hours. Decided on 2027-01-01.**
- An index record is the row at `d/{t}/{p}/l/{end}` that points at a partition's block in an index
  object: the object, the block's position and length, the base offset, the bytes and the newest
  timestamp. A window record, an hour record and a day record are index records.
- A merge swaps one partition's rows in one `Submit`: it puts the new record over the last of the
  old ones and deletes the others, 12 ops for an hour and 24 for a day. The seal still deletes
  newest first over several `Submit`s, because a partition can have more than 100 entries.
- A day record also lists its hours: 24 pairs of end offset and position, about 300 bytes. A fetch
  of old data reads one hour's part of the block, 36 KB at the benchmark. Pulicat holds about 2.6
  MB of day records at 30 days at the benchmark.
- The lane records fold the same way: `lw/{lane}/{window}`, `lh/{lane}/{hour}`, `ld/{lane}/{day}`,
  each with its state, its job and its index object. The files of a window are listed in the index
  object, not in pulicat.
- A partition that changed lane within an hour has one record for each lane's object.
- At the benchmark an hour merge is 12 ops a partition an hour, about 1 op a second; the seal is
  about 72 ops a second.
- Reason: Fetch, ListOffsets and retention read one kind of row whatever its age. Without the list
  of hours a fetch of old data reads a day's whole block: 0.9 MB at the benchmark, about 11 MB for
  a partition at 50 MB/s.
- Rejected: a day record with only the block's position.
- Amends K82, which left the keys and the swaps open.
- Amended on 2027-01-01 by K92: an hour record lists its windows, 12 pairs of end offset and
  position, so retention steps by the window without reading S3.

**K91. A slow lane has 5-minute windows and one merge, when the window closes. Decided on
2027-01-01.**
- Slow lanes get the same 5-minute windows as fast lanes. When a slow lane's window has closed and
  its data is all split, one merge job, the closeout, reads the lane-window's files and writes one
  file, with each partition's ranges joined up to 16 MiB (K88). Over 2 GiB it writes several files.
  Then the lane-window is sealed (K52).
- A byte of a fast partition is copied once, and a byte of a slow partition twice: the copy budget
  is 2. K50's K schedule, its tier merges, its copy budget of 3 with a ceiling of 4, and the
  1-hour window go.
- A slow partition's ranges at rest are its rate times 5 minutes: 1 MiB or more from 3.5 KiB/s. An
  hour of a partition at 100 B/s is 12 ranges of 29 KiB.
- Up to 75 entries are in flight for a slow partition, as for a fast one. With 10,000 slow
  partitions that is up to 750K rows for about 5 minutes (calculated).
- Data under about 5 minutes old in a slow lane is read in ranges of rate × 4 s.
- A merge job takes up to 128 inputs (K50 said 64), because a window has up to 75 files.
- Reason: K82 bounds the rows at rest whatever the window, which was the reason for the 1-hour
  window. K50's schedule gives one fan-in to a lane whose partitions differ in rate, with no rule
  for which rate decides. One merge at the close needs no schedule and copies no byte a third time.
- Rejected: K50 as it was (2 to 3 copies of slow bytes, 4 at worst, about 35 entries in flight
  for a partition for up to an hour, 200 lines). Leaving slow data in the level-0 files and
  splitting it once a window: 1.0 copies for every byte, but slow partitions grouped at the end of
  each level-0 file, a second watermark, file records held 5 minutes longer in every broker's
  memory, and changes to the trim (K65) and to K49, about 250 lines (a guess).
- Amends K50, K31, K82 and K83.
- Amended on 2027-01-01, at C19b: a closeout takes every file of its lane-window, however many;
  the limit of 128 inputs goes, because splits that are cut by bytes under heavy load give more
  files a window. It reads the footers first and then each input from front to back, which the
  order of partitions in every lane file allows, through a read-ahead buffer for each input; the
  buffers together hold about one part (64 MiB). It writes its output part by part, so it holds
  about two parts in memory. One read of a whole input can take longer than the 5 seconds a call
  to S3 may take, and a GET for each range is one for every partition of every file (93,750 for
  1,250 partitions in 75 files, by calculation).

**K92. Retention steps by window, and by the hour for data older than a day; a lane step frees the
files. Decided on 2027-01-01.**
- A window of a partition expires when its end is older than `retention.ms`. The planner moves the
  log start past expired windows, by the partition's rows alone: an hour record lists its windows
  and a day record its hours (K90), so retention reads nothing from S3. Inside a day record it
  steps by the hour.
- Data lives at most its retention plus one window and one pass, about 10 minutes, and data older
  than a day up to 1 hour more. `retention.bytes` is summed over the rows' bytes and steps the same
  way.
- After retention, in the same pass, the lane step looks at every lane record (`lw/`, `lh/`,
  `ld/`). The index object's directory, which the planner keeps in memory, names the partitions of
  each period and where each ends. A period is free when every partition in it has its log start
  past it, or its topic is gone. The step then queues the period's files in `gc/` and moves the
  lane record's first live period, in one `Submit` of up to 100 files. The index object is queued
  with its last period.
- The step does not stop at a period that is still held: later periods of the lane are freed as
  usual. It also gives the dead bytes of each lane record (K84).
- At 7 days with 96 lanes the step checks about 4,000 lane records a pass. A freed hour of a fast
  lane is 900 files, about 4 DELETEs a second at the benchmark.
- Reason: it is the trim of K65, for lanes: stateless, with no counter to keep in step. Kafka
  itself expires by whole segments, so an hour on data older than a day is finer than Kafka.
- Rejected: stepping by the window at any age, which reads an hour's part of an index block from
  S3 for each partition (about 36 KB at the benchmark, 30 lines more) and makes retention depend
  on S3.
- Amends K52 and K31, and K90: an hour record lists its windows as a day record lists its hours.

- Amended on 2027-01-02, at C19d: until the merges of E22 a lane record is one window, so the
  lane step looks at one record a lane-window, about 32,000 at the benchmark at 7 days, not
  4,000. A planner reads each sealed lane-window's index object once, the oldest windows first
  and a bounded number a pass, and keeps its directory while it is the planner. Every `Submit`
  of a free checks the lane record, and the last deletes it. Lanes of topics that never expire
  get a record a window for ever until E22; plan.md has the numbers. C19e measures a new
  planner's first steps.

**K93. A level-0 file that a split cannot read is indexed where it lies. Decided on 2027-01-01.**
- A worker that cannot read a level-0 file, or finds bytes that do not match its file record,
  writes that into the job record. After three failed attempts the split writes, for each slice of
  that file, an entry that points at the level-0 object's own byte range, and goes on: the
  watermark moves past the file.
- Such an entry says that its bytes carry no offsets, so Fetch writes them in as it does for data
  not yet split, and it names the lane and window it counts in. An index range can name an object
  in place of a lane file's number.
- A fetch of those offsets answers KAFKA_STORAGE_ERROR while the object cannot be read, as a failed
  read does today (K42). The offsets stay gapless.
- The broker counts the files left in place, and an alarm fires on the first.
- The file and its `w/` record are not deleted by any job: a person removes them.
- Reason: a committed file record whose object is gone already exists as a known limit (issue #61).
  With the split, one such file would stop the watermark, and no level-0 file of the cluster would
  be deleted again.
- Rejected: retrying for ever with an alarm (at the benchmark the file records grow by 24 rows a
  second, and a way to skip the file by hand would still be needed). Dropping the file's slices,
  which loses data with no error to the consumer and breaks the rule of no gaps.
- Amended on 2027-01-01: the three attempts are spaced. The split waits 5 seconds after the first
  and 30 seconds after the second, and keeps its lease meanwhile, so an outage of S3 shorter than
  about 35 seconds leaves no file in place. Three attempts in a row would leave healthy files in
  place for a person to remove.
- Amended again on 2027-01-01: an attempt counts only when S3 answers that the object does not
  exist, or when its bytes do not fit the file record. When S3 does not answer, or answers another
  error, nothing is counted: the split waits 30 seconds, keeps its lease and reads again, and the
  watermark waits behind it. Otherwise an outage of S3 longer than 35 seconds would leave one
  healthy file in place every 35 seconds for each worker, and no job deletes such a file.
- Amended on 2027-01-01, at C19b: the entry of a file left in place stays a row of its own. The
  seal does not put it into the index object, so an index range never names an object, and the
  entry ends a partition's run like a row of another lane. Retention passes it by the window it
  counts in (K107). Listing such entries in the lane-window's record, so that the seal could
  find them, can pass pulicat's 64 KiB with four such files in one slow lane, and the watermark
  would stop, which is what this decision prevents.
- Amended on 2027-01-02, at C19c: a file is also left in place when its bytes do not match its
  record. A fetch, or a search by time, of such a file answers KAFKA_STORAGE_ERROR for the
  partition, as for an object that cannot be read, and sends no batch of it: the reader counts
  the records of the bytes each time it reads them through the row, because giving them
  offsets from the row's base would put records under offsets of the next row. A row of a lane
  file whose first batch stores another offset than the row's base is a fault of what is
  stored and answers UNKNOWN_SERVER_ERROR; no batch is sent with an offset written over its
  own.

**K94. Old data has a cache of its own. Decided on 2027-01-01.**
- The ranges of lane files and the parts of index objects that Fetch and ListOffsets read are kept
  in a second cache, apart from the cache of whole level-0 files (K42). Its limit is a setting,
  `MDS_RANGE_CACHE_BYTES`, by default a quarter of the level-0 cache's limit.
- A fetch of old data that is not in memory costs one Scan and two GETs: a part of an index
  object, up to 36 KB at the benchmark, and a range, up to 16 MiB. The range is kept because about
  14 fetches of 1 MiB are served from a 14 MB range, and a fetch carries only an offset. Two fetches
  of the same range share one GET.
- A split reads a level-0 file from the worker's level-0 cache when it is there, without changing
  the cache's order, and otherwise from S3 without keeping it.
- Reason: with one cache, a replay of old data evicts the level-0 files that tailing consumers
  read, and each is then fetched again from S3 as a whole file.
- Rejected: sharing the level-0 cache.
- Amends K42 and K52, which had brokers keep every index object for ever.
- Amended on 2027-01-01: a split always reads its level-0 files from S3 and keeps none. Reading
  from the cache without changing its order needed a second list of the kept files, which the
  write path had to keep in step. design.md's formula for compaction's bandwidth counts every
  byte as read from S3 already.
- Amended on 2027-01-02, at C19c: the first of the two GETs reads the whole index object, about
  54 KB at the benchmark, and the cache keeps it for every partition of its lane-window. A block
  names a range's lane file by its number in the object's directory, which is at the object's
  end, and a row does not hold the object's size, so a block alone does not lead to a lane file.
  The hour and day objects of E22 are 12 and 288 times larger and are read in parts then.

**K95. Fetch does not read ahead in E19, and the broker counts what old data costs to read. Decided
on 2027-01-01.**
- No range is fetched before a consumer asks for it. One stream reads a 14 MB range a GET, about
  70 to 140 MB/s, and a fetch reads its partitions at once (K42).
- The broker counts the GETs and the bytes fetched by what served the fetch: data not yet split, an
  entry, a window record, an hour record or a day record. That is ten counters, and their ratio is
  the GETs per GiB by the data's age (K84). It also measures the time of a range GET.
- The planner's lane step sets the bytes and the dead bytes of the lane records, for each
  retention class (K84, K92).
- The broker's metrics carry no labels, so each of these is a metric of its own.
- Reason: read-ahead holds memory for each partition that is replayed and wastes a GET when the
  consumer stops. The counters show whether a replay waits on S3 before that is built.
- Rejected: reading one range ahead (about 40 lines). Reading 4 to 8 ranges ahead, which holds up
  to 128 MiB for each partition replayed and needs a budget under the fetch gate (K44).

**K96. Topics that are only compacted have a retention class of their own, from E19. Decided on
2027-01-01.**
- Class `k` holds the topics whose `cleanup.policy` is `compact` alone. Class `n` keeps the topics
  with a delete policy that never expire. There are five classes and up to 120 lanes.
- A topic that is compacted and deleted stays in the class of its retention (K85) until dedup is
  built, and moves to `k` then. Until then its expired data is freed by retention, which a lane of
  topics that are only compacted would never do.
- Reason: once dedup rewrites a partition (K97), its old bytes are dead in the lane files it shared.
  In a lane of class `k` every partition is rewritten sooner or later, so those files can be freed.
  Shared with a delete topic that never expires, they would stay for ever.
- Rejected: leaving them in class `n`.
- Amends K85.

**K97. Dedup, held bytes and small ranges are handled by one step, the rewrite of one partition.
Decided on 2027-01-01. Designed now and built after E19 (K81).**
- A partition rewrite reads one partition's sealed ranges, writes them again through a filter into
  files of that partition alone, and swaps the partition's rows. With the dedup filter it is log
  compaction. With no filter it moves a partition out of lane files that are mostly dead (K86), or
  joins ranges that a replay reads in many GETs (K84).
- Its objects: partition files `lp/{t}/{p}/{job}/{n}`, in the format of a lane file, and an index
  object `ip/{t}/{p}/{job}`. Its rows: `d/{t}/{p}/c`, the offset cleaned up to and the pass count,
  and `d/{t}/{p}/f/{job}`, the rewrite's files and index object, so that they are deleted by name.
  An index range already names an object (K93), and a range already holds its base, its end and
  its record count (K87), so no format changes.
- The job is claimed and leased like any other (K51, K89). It marks itself written, then puts each
  row's new pointer over the same key, newest first, up to 99 a `Submit`. Every row keeps its key,
  so the offsets stay gapless. The last `Submit` moves `c`, records the new files, queues the
  files of the partition's previous rewrite in `gc/` and deletes the job. The shared lane files it
  left are freed by the lane step (K92) once every partition in them has been rewritten past them.
- Dedup follows Kafka 3.9.1's cleaner. A partition is cleaned when its dirty ratio reaches
  `min.cleanable.dirty.ratio`, within `min.compaction.lag.ms` and `max.compaction.lag.ms`, and also
  when it holds lane files that are more than half dead. Only sealed data is read. The worker reads
  the dirty ranges, oldest first, into a map of key hash to newest offset, 128 MiB or about 5.6M
  keys, and stops when it is full; it then rewrites from the log start to the end of what the map
  covers, and the next pass goes on from there. A record with a newer offset for its key is
  dropped. A batch keeps its base offset and its last offset, and is compressed again as it was. A
  tombstone is kept for `delete.retention.ms`, by the delete horizon in the batch header. A batch
  left empty is dropped, because producer state is not in the log here (K59). A fetch at an offset
  that was removed answers the next batch, as in Kafka.
- At a dirty ratio r a byte is copied at most 1/r times and the space is at most 1/(1−r) of the
  clean data: 2 and 2 at Kafka's default of 0.5. A broker runs one rewrite at a time.
- The split and the closeout never dedup.
- Transactions are off (K11), so no marker reaches a file.
- Reason: the three needs differ only in the filter. With files of one partition, a pass touches
  one partition and its trigger is that partition's own, as in Kafka.
- Rejected: rewriting a whole lane period, where a busy partition forces copies of its quiet
  lane-mates' unchanged bytes.
- Open for the build: the thresholds that start a rewrite with no filter, whether Produce refuses a
  record with no key on a compacted topic as Kafka does, and whether the rows of old, mostly empty
  days are joined.

**K98. A dedup pass that would read more than 128 GiB is not started. Decided on 2027-01-01.**
- The limit is a setting, `MDS_DEDUP_MAX_BYTES`. The broker counts the partitions it skips, and an
  alarm fires on the first. Such a partition keeps every record until a later design dedups it in
  pieces.
- Reason: a pass reads the partition's whole clean part. At 1 TiB that is 1 TiB of GETs a pass,
  and with many keys the map fills early, so each pass makes little progress for that cost.
- Rejected: no limit, as in Kafka 3.9.1.

**K99. E19 builds compaction without the merges of index objects, which are E22. Decided on
2027-01-01.**
- E19 builds the planner, the lanes and classes, the split, the closeout, the seal, retention by
  window, the lane step, the read path and the measures. Its rows have their final type (K90), and
  it writes window records only. E22 adds the hour and day merges (K82), about 170 lines. E20 and
  E21 are TLS.
- After E22 come the rewrite of one partition with no filter (K97, issue 72) and log compaction
  (K81).
- Reason: an experiment adds one behaviour, and E19 is already the largest so far. At 7 days E19
  alone keeps about 0.77M rows at the benchmark, under its kill signal of 2M. Beyond about 22 days
  of retention it needs E22.
- Rejected: everything in E19, about 1,630 lines.

**K100. E19 may add about 1,460 lines to `kafka`, and the kill signal stays at 14,950. Decided on
2027-01-01.**
- The budget is 14,250 lines from today's `main` (12,755), or 14,550 if TLS (13,057 on
  `exp/E20-tls`) lands first. At the budget the work stops for a question, and at 14,950 (K78) it
  stops.
- The first plan of E19 said 16,510 for the kill signal, 130% of a budget that assumed 11,500
  lines at its start. K78's number holds.
- Reason: the estimate is the first plan's 1,200 lines plus what the design session added (classes,
  offsets, the file left in place, named index objects, the lane step, the cache and the counters)
  less what it removed (the tier merges). E18 was estimated at 1,500 and took 1,014.
- Rejected: a budget at E18's ratio, about 1,000 lines. A kill signal of 16,510.
- `tools/loc-budget.txt` changes with C19-0, not before.
- Amended on 2027-01-01 by K108: the budget is 15,750 lines and the kill signal 16,350.

**K101. A partition's rate is its bytes in the last closed window, and it changes lane only at a
window's start. Decided on 2027-01-01.**
- The planner counts each partition's bytes from the file records that it plans into splits. At
  the first plan of a window it takes the bytes of the window that just closed. A slow partition
  with 75 MiB or more, which is 1 MiB a split at 4 s, becomes fast. A fast partition becomes slow
  only under half of that, 128 KiB/s.
- A partition with no `la/` record is placed by the first split that holds it: a slice of 1 MiB or
  more makes it fast at once. The planner writes the record in the `Submit` that creates that
  split.
- The count is in the planner's memory. A planner that did not count a whole window changes nothing
  at the next window's start, so a change of planner delays a switch by one window.
- A fast partition between 128 and 256 KiB/s stays fast, with ranges down to 512 KiB: up to 2,048
  GETs per GiB for its old data, where K83 said at most 1,024.
- Reason: a change inside a window puts one window of a partition in two lanes. Without the half
  bound, a partition near the bound changes lane every window. Without the first placement, every
  new partition is slow until its first window closes: at the benchmark up to 307 GB is then
  copied twice, about 38 GB in one closeout of each slow lane, and a run of 30 minutes shows about
  1.17 copies per byte (calculated).
- Rejected: the rule without the first placement (the cost above). The seal counting the bytes,
  which keeps nothing in memory but switches one window later, and later still when a seal is
  late. No half bound.
- Amends K83 and K85.
- Amended on 2027-01-01: the `la/` records of new partitions are put, each if absent, in
  `Submit`s before the one that creates the split, so they are safe to repeat. A first split can
  hold more than the 98 new partitions that fit beside the job in one `Submit`, and the
  benchmark has 288.
- Amended again on 2027-01-01: `la/{t}/{p}` also holds the lane before and the first file record
  that the lane applies to. A worker picks each file's lane by its place in the ingest sequence.
  So a partition's lanes never interleave when a split is replaced after a change, and a change
  of rate lands at the first file of the window that started, or at the first record of the split
  it is written with when that file is planned already. The planner does not change a
  partition's lane again while a split that starts before that record is still open.

**K102. The split does not write a level-0 file's `w/` record again. Decided on 2027-01-01.**
- The files that a split has copied are queued in `gc/{run}/{due}/{seq}`, as the trim of K65
  queued them. A file's `w/` record stays as its commit wrote it until the object is deleted
  (K67), and `dead_ms` is not set.
- The rebuild of a producer's state (K59, K74) orders the files by the version of their `w/`
  record, which is the log position of the commit. It does not change.
- A test rebuilds a producer across a file that a split queued.
- Reason: a second write changes the record's version. The rebuild would then need the position of
  the commit kept in the record: about 25 lines, one more read a split and 2 ops a file. Nothing
  reads `dead_ms`, and the key in the queue says when the file is due.
- Rejected: writing `dead_ms` and keeping the position of the commit in two new fields.
- Amends design.md's row of the split, which said `Put w/{f} with dead_ms`.

**K103. A job's number comes from a counter, and its objects are named by it. Decided on
2027-01-01.**
- The key `jobs` holds the last job number given out. The planner writes it with `@v` in the
  `Submit` that creates a job, so of two planners that plan at the same moment one aborts, reads
  again and finds the other's job.
- A lane file is `ln/{lane}/{window}/{job}/{k}`, where `k` counts the files that the job writes
  into that lane-window from 0. An index object is `ix/{lane}/{window}/{job}` (K89).
- A job has three states: reserved, written (its objects are complete in S3) and done (its rows
  are in). A job that is taken over before it is written is replaced by a new job with a new
  number, so no name is used twice, and the old names go into `gc/{due}/{object}` with their upload
  ids, due after the reservation TTL. A job that is taken over once written keeps its number: the
  new holder raises the epoch and goes on with the rows, which it reads from the footers of the
  job's lane files or from its index object.
- Every write of a job checks the version of `jb/{job}`, so a late write of an earlier holder
  aborts.
- The value at `gc/{due}/{object}` is the upload id as text, and empty when there is none.
- Reason: design.md named a lane file `ln/{lane}/{window}/{n}` and did not say who gives `n` out.
  With the job's number in the name no record gives names out, and K89's rule for index objects
  holds for lane files too.
- Rejected: a counter of files in `lw/{lane}/{window}`, which is one more Put for each lane-window
  in every Plan. Job numbers from the clock, which two planners with different clocks can give
  twice.
- Amends K51 and K89, and design.md's keys.
- Amended on 2027-01-01: a job that is replaced is not deleted at once. The `Submit` that creates
  its successor marks it abandoned, a fourth state. The planner then queues its names in
  `gc/{due}/{object}`, over as many `Submit`s as they need, and deletes it with the last. So the
  outputs of a job have no limit. With the old names queued in the replacing `Submit`, a split
  could write at most 97 lane files, and one level-0 file can hold partitions of more lanes than
  that: the split would be refused every time and the watermark would stop.
- Amended on 2027-01-01, at C19b: a seal that is taken over once written reads the directory
  and the blocks from the stored index object and builds nothing again, because rows already
  point at positions in that object. A run of entries that the first holder swapped half has
  its remaining entries deleted. A sealed lane-window's record holds the index object's size.
  A holder renews the jobs it holds and has not started, so a job that waits behind another is
  not taken from a live broker.
- Amended on 2027-01-01, at C19b: the holder of a closeout or a seal that fails marks it failing
  in its record and counts the failure. A broker runs its failing jobs after its others, and
  the planner does not count a failing job against the one closeout of a broker or the one seal
  at a time, so one job that fails every time holds up only its own lane-window. Nothing gives
  up on a lane file that cannot be read: its lane-window stays unsealed until someone acts.

**K104. The planner finishes a split that is done, in the order of the ingest sequence. Decided on
2027-01-01.**
- A worker ends a split by marking its job done. The planner then finishes the done job whose
  first file record follows the watermark: it queues the job's level-0 files in
  `gc/{run}/{due}/{seq}`, lists the job's lane files in their `lw/{lane}/{window}` records, moves
  `pl/wm` to the job's last record and deletes the job. More than 97 files take several `Submit`s,
  and the last one moves the watermark.
- A finish that is sent again after a crash can queue a file a second time, with a later due
  time. The run then deletes an object that is gone, which counts as deleted (K67).
- The planner finishes a closeout the same way: it puts the merged files in place of the inputs
  in `lw/`, marks the lane-window merged and queues the inputs in `gc/{due}/{object}`.
- Reason: splits run on several brokers and end out of order (K49), and the watermark says that
  every record up to it is split, so it cannot pass a split that is not done. A level-0 file is
  queued only when the watermark passes it, because brokers read it through their file records
  until then. With one writer, `pl/wm` and `lw/` do not conflict.
- Rejected: the worker's last `Submit` does it, as design.md said. A worker that ends early would
  have to wait for the splits before it, or leave the step to a planner after a crash anyway.
- Amends K50 and design.md's rows of the plan and the split. `lw/` gains the state merged, for a
  slow lane's window after its closeout.
- Amended on 2027-01-01: the last op of the finish is `Delete jb/{job} @v`, with no `Check` of
  the job beside it, because pulicat refuses a `Submit` that names one key twice. A finish that
  lists more lane-windows than fit puts their `lw/` records in earlier `Submit`s, which skip a
  file that is listed already. A split is planned over at most 97 lane-windows, so that
  replacing it (K103) takes one `Submit`.
- Amended again on 2027-01-01: a split is not cut at 97 lane-windows any more, because replacing a
  job no longer queues its names in one `Submit` (K103 as amended). It is cut at 120, which is
  what one level-0 file can touch at most, so that a job's record with its names and upload ids
  stays under pulicat's 64 KiB value.
- Amended on 2027-01-01, after the review of C19a: the `Submit` that creates a split checks
  `pl/wm` at the version read, so a planner cannot plan records that another planner has just
  finished. A split starts at the record after the last one planned, whether that record still
  exists or not. A file that a finish queued twice is named once when its run collects it.
- Amended on 2027-01-01, at C19b: each lane-window that is not sealed has a key
  `lo/{window}/{lane}`, put in the `Submit` that creates its record and deleted in the one that
  seals it. Every plan scans `lo/` and keeps no list in memory: a list in memory missed a
  lane-window after a finish whose answer was lost and with two planners, and retention would
  stop behind a lane-window that is never sealed. A finish refuses a lane file whose window is
  below `pl/w`, or whose lane-window is not open or is named by a job.

- Amended on 2027-01-02, at C19d: the planner deletes the file records up to the watermark, in
  every plan, in order, 100 a `Submit`, and always before it deletes any object that is due.
  So no file record points at a deleted level-0 file, and a record is never left behind by a
  planner that stopped after a finish. Brokers follow as they did E18's trim: they drop what is
  before the first record that exists. Deleting a record in the finish itself would halve the
  files of a `Submit`; deleting it with its object would take records out of order, which K65
  rejected.

**K105. A file's window is that of the newest commit time up to it in the ingest sequence.
Decided on 2027-01-01.**
- A window is 5 minutes of commit time (K91). The commit time is the clock of the broker that
  committed the file (K66), and the clocks of brokers differ. So a file's window is the window of
  its commit time, or the window of the file before it in the ingest sequence when that is later.
- Windows then never go back along the ingest sequence. A window has closed, and its data is all
  split, once the watermark has passed a file of a later window.
- A file whose broker's clock is behind counts in a later window than its own clock says, so its
  data is kept a little longer, never shorter.
- Reason: with each file's own commit time, a broker with a slow clock could commit a file into a
  window that is sealed already, and a sealed lane-window never changes (K52).
- Rejected: a margin for the clocks before a window is sealed, which needs a bound on how far
  clocks differ.
- Amended on 2027-01-01: the window of the last file that the watermark passed is stored in
  `pl/w`, in the `Submit` that moves `pl/wm`. A planner with no open job takes its floor from it;
  without it, a new planner forgot the window and a file could count in one that had closed.
- Amended again on 2027-01-01: a file counts no later than the window of the planner's own clock
  when it plans the split. The job carries that window as its ceiling, so the worker gives each
  file the same window as the planner. Without it, one file from a broker whose clock is hours
  ahead puts every later file of every broker in that future window until real time catches up:
  no window closes, each lane-window's record grows by a file a split, and after about 5.6 hours
  it passes pulicat's 64 KiB value and the watermark stops. The gauge `kafka_window_ahead_ms`
  shows how far `pl/w` is ahead of the planner's clock, for an alarm: the planner's own clock
  can still be wrong.
- `pl/w` is a window's number, so the length of a window must not change on a cluster that has
  data. A known limit.
- Amended on 2027-01-02, at C19d: the length of a window is not a setting. It is 5 minutes in
  the code, and only code and tests set it. Retention takes a window's end as its number times
  the length, so another length on a cluster with data, or on one broker, would make every
  sealed window look older or younger and let data go inside its retention. A later change of
  the length needs it stored with the data first.
- Amended on 2027-01-01, at C19b: when every file record is split and the planner's clock is a
  whole window past `pl/w`, the planner raises `pl/w` to its clock's window, in a `Submit` that
  writes `pl/wm` again with the value it has and checks `jobs`. Without it the last window of a
  cluster that gets no more files never closes, so it is never sealed and its data never
  expires. A split planned from an older read stops at its own check of `pl/wm`, and a raise
  from an older read stops at `jobs`: a raise that only checked `pl/wm` could run beside such a
  split, whose lane file would then be in a closed window, and no finish would take it.

**K106. A job's lease is 30 seconds, and the NIC's rate is a setting. Decided on 2027-01-01.**
- A job's holder renews its lease while it works, with a write of `jb/{job}`. The planner takes a
  job whose lease has ended. 30 seconds is a setting with the others of K47.
- The 25% cap of K46 needs the rate of the broker's NIC. It is a setting, 25 Gbit/s by default,
  and compaction may use a quarter of it in each direction.
- Reason: design.md's knobs had no length for a lease and no rate for the NIC. A closeout of a
  large window takes minutes, so a lease that is not renewed would end while the job still works.
- Rejected: one long lease with no renewal, which leaves a crashed job unnoticed for its length.
- Amended on 2027-01-01: the planner judges a lease by its own clock, as K23 judges a broker. A
  job is taken when its record has not changed for the length of a lease; the holder's renewals
  change the record. A new planner waits one lease before it takes a job. The time in the record
  is compared with no clock: a planner whose wall clock ran 15 seconds ahead of a holder's would
  replace jobs that are alive. The holder renews once when it takes a job up, and then whenever
  half a lease has passed on its own clock.

**K107. An entry may leave its base offset out. Decided on 2027-01-01.**
- The row at `d/{t}/{p}/l/{end}` holds its base offset (K87). An entry without one holds a record
  for every offset, and its offsets are `end - records..end`, as the entries of E16's tests are
  written. The split always writes the base.
- The row also says its level: a range, or the record of a window, an hour or a day (K90). An
  index record holds its period and its bytes, and an entry for a level-0 file left in place
  (K93) holds the lane and the window it counts in.
- Reason: E16's tests write entries with a record count and no base, and their assertions stay as
  they are.
- Rejected: a base in every entry, which changes the fixtures of E16's tests.

**K108. E19 may add about 2,980 lines to `kafka`, and its kill signal is 16,350. Decided on
2027-01-01.**
- Measured: the types took 515 lines where K100 planned 120, and the first two pieces of C19a
  took 438 where 230 were planned. E19 had added 953 lines, `kafka` stood at 13,708, and about a
  quarter of the logic was built.
- Estimated piece by piece, 2,025 lines are left: 805 for the rest of C19a, 570 for C19b, 300 for
  C19c, 230 for C19d and 120 for C19e. plan.md has the table.
- The budget is 15,750 lines. At the budget the work stops for a question, and at 16,350 it
  stops: that is 130% of what was left, above 13,708.
- The size is reported against the pieces of that table at every checkpoint.
- Reason: 1,242 lines were left below K78's 14,950, and the planner, the split, the closeout and
  the seal alone need about 1,375. Dropping the closeout, the file left in place or multipart
  uploads saves about 340 together, which does not close the gap.
- Rejected: cutting E19 after the seal, which puts a write path on `main` that no broker starts
  and that the simulation does not judge until the second half lands; no half of E19 can run by
  itself, because retention over windows needs sealed windows and a fetch after a seal needs the
  read path. A pass to shrink what is written first (100 to 150 lines, by estimate). A design
  session on what to drop.
- Amends K100 and K78. `tools/loc-budget.txt` changes with C19a.
- Amended on 2027-01-02, at the question this decision asks for: `kafka` stood at 15,597 after
  the closeout and the seal, which took 750 lines where 570 were planned. The read path is
  estimated at about 190, and 230 and 120 are planned after it, so E19 ends near 16,140. The
  budget becomes 16,350, the same as the stop, and `tools/loc-budget.txt` changes with C19c.
  The work still stops, for good unless the owner says otherwise, before it passes 16,350.
