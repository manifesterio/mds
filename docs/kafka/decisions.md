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
- Reconsidered on 2026-12-09 against splitting `cluster` into a catalog and n data tables, and kept.
  Splitting would cost either one S3 object per data table per flush, or a segment committed by
  several `Submit`s.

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
  would ever clean it up. The cost is one op per topic per segment: a segment whose partitions
  all belong to different topics holds at most 32 partitions.

**K23. Brokers heartbeat every 2 s and are dead after 9 s.**
- Kafka 3.9.1's defaults (`broker.heartbeat.interval.ms` 2000, `broker.session.timeout.ms` 9000).
  A broker whose heartbeat is 9 s old is left out of Metadata, and any broker may fence its run.
- Reason: failover in about 9 s, as in Kafka. At 20 brokers this is about 10 `Submit`s a second. A
  pause longer than 9 s fences the run, which then starts again as a new run.

**K24. A broker does not take over a node ID that is still alive.**
- A broker that finds its node ID registered by another run with a fresh heartbeat waits until that
  heartbeat is 9 s old, then fences the run and registers. A clean shutdown removes the
  registration, so a normal restart does not wait.
- Reason: Kafka 3.9.1 refuses a live duplicate registration (DUPLICATE_BROKER_REGISTRATION).
  Fencing at once would let two processes configured with one ID fence each other forever.

**K25. Producer IDs come from one cluster counter, in blocks of 1,000.**
- A broker takes 1,000 IDs with a version-checked write of `pid` and hands them out from memory.
  A restart abandons the rest of the block.
- Reason: a producer writes through many brokers, and its ID names its dedup state on every
  partition, so IDs must be unique in the cluster; they need not be dense. Kafka 3.9.1 hands out
  blocks of 1,000 the same way, and also abandons a block on restart.

**K26. A duplicate batch is found through a locator in producer state.**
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

**K27. Fetch reads are Stale, cached and polled.**
- A broker caches each partition's high watermark and recent entries, and refreshes them with one
  poll per partition, shared by every fetch waiting on it. ListOffsets and DeleteRecords read
  Linearizable.
- Reason: a Linearizable read costs a read of the store's tail: about 2,000 DynamoDB reads a
  second for 1,000 consumers fetching twice a second. A consumer may see an acknowledged record
  one poll later.

**K28. Segments are compacted like an LSM tree: 2048-style per run, into multi-partition files,
until a range reaches 64 MiB.**
- Data is only ever appended, so compaction only moves ranges and drops expired ones; it never
  merges keys. This is file compaction; Kafka's log compaction (`cleanup.policy=compact`, K13) is
  a different, later feature.
- Each run keeps at most one file per level. When a second file arrives at a level, the two merge
  into one at the next level, like tiles in 2048; they are adjacent in time, so a partition's
  ranges from both are contiguous and become one entry. A segment (level 0) waits 5 minutes before
  its first merge (K26).
- Outputs hold many partitions: one PUT per merge, and the same number of entries as one file per
  partition. A partition whose merged range reaches 64 MiB graduates: it is written to a file per
  topic, so a file's ranges expire together, and is never merged again.
- A fenced run's files are compacted by its owner (K30), into the owner's own run.
- A merge too big for one `Submit` writes a progress record first, so a new owner can finish it.
- Reason: without compaction the index gains one entry per partition per segment (about 1.6
  billion over 7 days at 20 brokers); with it, about 2 to 5 million at 20 brokers writing 10 MB/s
  each. Graduation caps the size of ranges, not of files: a 1 GiB file cap would leave each capped
  file with a small range of every partition, about 118 million entries in the same example.

**K29. A file is found dead by its owner's lookups, and deleted after a delay.**
- Every 5 minutes, a file's owner looks up its compacted files' parts by their exact entry keys
  (reads only). A part is live while its entry exists and points at the file; a file with no live
  part is dead. Compaction marks its inputs dead directly.
- A dead file is queued as `gc/{run}/{due}/{seq}` and deleted from S3 10 minutes later, after
  every cached entry and running fetch that may still use it. A fenced run's uploads that never
  committed are deleted 1 hour after the fence, longer than S3 accepts a signed request. S3 is
  never listed.
- Reason: as in WarpStream, liveness is a question to the metadata, so retention, topic delete and
  compaction only delete or repoint entries, with no reference counts to keep. An owner keeps no
  state, so a dead owner only delays the next check. The queue is in pulicat because we never
  LIST: a lost in-memory queue would leak files.

**K30. Every job and leader is placed by rendezvous hashing over the live brokers.**
- A live run owns its own files. Everything else goes to the live broker with the highest
  hash(id, node_id): partitions (Metadata leaders and retention), groups (FindCoordinator), topics
  being deleted, and fenced runs. There are no claim keys.
- Reason: a broker joining or leaving moves only what it owned or now wins, so caches and
  producer-state locality survive membership changes. Two brokers acting at once during a change is
  harmless, because every write is version-checked or put if absent. This refines K7's "by hash".

**K31. Retention runs every 5 minutes per partition and removes whole ranges.**
- The partition's owner moves `s` past the longest prefix of whole ranges whose newest timestamp
  is older than `retention.ms`, or while the bytes left are at least `retention.bytes` (summed by
  scanning the partition's entries each pass), then deletes the entries below `s`. Producer state
  not written for a day (`producer.id.expiration.ms`) is deleted in the same pass.
- Reason: Kafka 3.9.1's defaults (`log.retention.check.interval.ms`) and its rule of stopping at
  the first segment not yet expired. A full scan keeps the job stateless; compaction keeps a
  partition's entries few.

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

**K35. Group retention follows Kafka 3.9.1, every 10 minutes by the group's owner.**
- It deletes offsets of a group Empty for `offsets.retention.minutes` (7 days); offsets of a group
  that never joined, 7 days after each commit; offsets of topics a Stable group no longer
  subscribes to, 7 days after their commit (KIP-496); and offsets of deleted topics. An offset
  committed with `retention_time_ms` (OffsetCommit v2–4) expires at its own time. An Empty
  group with no offsets left is then deleted.
- Reason: `offsets.retention.check.interval.ms` (10 minutes) and Kafka 3.9.1's expiry rules.

**K36. OffsetCommit v0 and OffsetFetch v0 answer as a Kafka 3.9.1 KRaft broker does.**
- Both answer UNSUPPORTED_VERSION: OffsetCommit for every partition of the request, OffsetFetch
  for every requested partition.
- Reason: v0 is ZooKeeper-only in 3.9.1, and no supported client sends it.

**K37. Produce v3–11 and Fetch v4–17: record batches of magic 2 only.**
- Produce v0–2 and Fetch v0–3 carry message sets of magic 0 and 1, which Kafka 3.9.1 converts to
  and from magic 2. They are not advertised, as in Kafka 4.0 (KIP-896), and compatibility.md lists
  this as a difference.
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

**K41. Backpressure stops reading from sockets, WarpStream-style.**
- The broker measures its unflushed bytes and unflushed segments, with limits derived from its
  memory. Over a limit, every connection waits before reading its next request header, and accept
  pauses for new connections. Requests already read are served. Rejecting a produce for overload
  is the last resort, and nothing is throttled while resources are under-used. Background jobs
  get their own limits (E18).
- Each connection reads requests ahead and answers them in order, as the protocol requires, so a
  producer that pipelines (up to 5 in flight) is not held to one request per segment.
- Reason: WarpStream found that rejecting after reading costs the memory the rejection means to
  save. TCP carries the pressure to clients with no Kafka error. Limits from memory adapt to the
  machine and need no tuning.

**K42. Each broker keeps an LRU of whole level-0 segments for Fetch.**
- A level-0 segment is read whole, once per broker, and kept in an LRU sized from the broker's
  memory. The broker that wrote a segment puts it in its own LRU. Files above level 0 are read by
  range GET of the partition's byte range. Objects never change, so a cached object is never stale.
- Reason: a segment holds many partitions, and every broker that leads some of them reads it,
  which is at most about brokers × segments GETs a second (1,600 at 20 brokers). A cluster-wide
  cache would cut that to one GET per segment, but it needs an inter-broker protocol. It can come
  later without a format change.

**K43. Waiting fetches poll high watermarks every 50 ms.**
- One poller per broker reads the counters `d/{t}/{p}/l` of the partitions that waiting fetches
  need, Stale, in `TransactGet`s of up to 100 keys, every 50 ms, and wakes the fetches whose
  partitions moved. The interval is fixed; there is no adaptive polling.
- Reason: consumer latency is the flush (up to 250 ms) plus up to 50 ms, and the reads are served
  from a replica's memory.

**K44. Fetch has its own backpressure, gated like produce.**
- The broker counts in-flight fetch bytes (responses being built and sent), with a limit derived
  from its memory. Over it, connections wait before reading their next request, as in K41.
  Responses already being built finish.
- Reason: WarpStream gives fetch its own limits, and the same read gate keeps one mechanism.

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
- Reason: WarpStream gives each role its own backpressure. Foreground traffic comes first, and the
  jobs catch up when load drops.

**K47. Job intervals and delays are broker settings.**
- The retention interval (5 min), the liveness interval (5 min), the group retention interval (10
  min), the GC delay (10 min), the orphan sweep delay (1 h after a fence) and the level-0 minimum
  age (5 min) are settings of `manifester serve`, with these defaults. They are process settings,
  not Kafka broker-resource configs (K17). Operators may tune them, and the simulation sets them
  short.
- Reason: the conventions forbid a parameter that only tests use. These are real operating knobs,
  and they let the simulation reach days of behaviour in seconds.
