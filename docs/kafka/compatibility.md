# Compatibility with Apache Kafka 3.9.1

This page says what the Kafka broker on pulicat (the `manifester` broker role) will answer, API by
API, and where it differs from Apache Kafka 3.9.1 (K1). The tables are the contract that the
conformance suite and the external client suites are checked against. Table 1 is also compiled
into the broker as `APIS` in `kafka/broker/core/src/advertised.rs`, and a test keeps the two equal:
change one without the other and `cargo test` fails.

The ranges in Table 1 and the configs in Table 3 were read from a real Apache Kafka 3.9.1 broker
(`kafka-broker-api-versions.sh` and `kafka-configs.sh --describe --all`), single node, default
settings.

In the v1 column:

- **Serve M–N**: v1 serves the API in this range, which is the full range that Kafka 3.9.1
  advertises unless the notes say otherwise. The broker serves and advertises every API marked so.
- **No**: v1 does not serve the API and never advertises it.

A client that sends a request for an API the broker did not advertise gets its connection closed,
as with Kafka.

## Table 1. APIs that Kafka 3.9.1 advertises

| API | Key | Kafka 3.9.1 | v1 | Notes |
| --- | --: | --- | --- | --- |
| Produce | 0 | 0–11 | Serve 3–11 | Idempotent producers only; no transactional batches. Batches are stored as the producer sent them, whatever the compression. |
| Fetch | 1 | 0–17 | Serve 4–17 | Reads from the committed log; fetch sessions (KIP-227) are not kept, so the session id is 0 and forgotten topics, leader epochs, `replica_id` and `rack_id` are not acted on. |
| ListOffsets | 2 | 0–9 | Serve 0–9 | Reads the newest state of the log, so a latest offset listed right after a Produce covers it. `current_leader_epoch` and `replica_id` are not acted on, and `isolation_level` has no effect without transactions. Version 0 compares a time to the broker's clock: for a time not yet reached it lists the end and the start of the log, for one passed none, where 3.9.1 lists the offsets of the segments last written before it. A lookup by timestamp reads the partition from its start up to the record it finds. |
| Metadata | 3 | 0–12 | Serve 0–12 | Lists the live brokers. Every partition names one broker in the client's own zone (K53), which the client gives as `mds_az` in its `client.id` (K54); a client that gives none gets one live broker of any zone (K58). |
| OffsetCommit | 8 | 0–9 | Serve 1–9 | v0 is advertised and answers UNSUPPORTED_VERSION, as a 3.9.1 KRaft broker does, because v0 is ZooKeeper-only (K36). |
| OffsetFetch | 9 | 0–9 | Serve 1–9 | v0 is advertised and answers UNSUPPORTED_VERSION, as a 3.9.1 KRaft broker does, because v0 is ZooKeeper-only (K36). |
| FindCoordinator | 10 | 0–6 | Serve 0–6 | key_type 0 (group) answers a broker. key_type 1 (transaction) answers TRANSACTIONAL_ID_AUTHORIZATION_FAILED (K11). |
| JoinGroup | 11 | 0–9 | Serve 0–9 | Classic group protocol only. |
| Heartbeat | 12 | 0–4 | Serve 0–4 |  |
| LeaveGroup | 13 | 0–5 | Serve 0–5 |  |
| SyncGroup | 14 | 0–5 | Serve 0–5 |  |
| DescribeGroups | 15 | 0–5 | Serve 0–5 |  |
| ListGroups | 16 | 0–5 | Serve 0–5 |  |
| SaslHandshake | 17 | 0–1 | No | SASL is out; SaslHandshake is not advertised. |
| ApiVersions | 18 | 0–4 | Serve 0–4 |  |
| CreateTopics | 19 | 0–7 | Serve 0–7 | Applies the topic configs in Table 3. |
| DeleteTopics | 20 | 0–6 | Serve 0–6 |  |
| DeleteRecords | 21 | 0–2 | Serve 0–2 | Moves the start of the log up to the offset asked, or to the end for −1, and answers the start afterwards; an offset below the start changes nothing (K2). Checked in this order, as in 3.9.1: UNKNOWN_TOPIC_OR_PARTITION for a partition that does not exist, POLICY_VIOLATION for a topic whose `cleanup.policy` does not hold `delete` (K72), OFFSET_OUT_OF_RANGE for an offset past the end or below −1. While pulicat does not answer, or when a start still does not move after 5 tries, every partition not refused already answers KAFKA_STORAGE_ERROR, which clients retry. `timeout_ms` is not acted on. |
| InitProducerId | 22 | 0–5 | Serve 0–5 | A non-null transactional_id answers TRANSACTIONAL_ID_AUTHORIZATION_FAILED (K11). |
| OffsetForLeaderEpoch | 23 | 0–4 | No | Metadata reports leader epoch −1, so clients never call it. |
| AddPartitionsToTxn | 24 | 0–5 | No | Transactions are out (K11). |
| AddOffsetsToTxn | 25 | 0–4 | No | Transactions are out (K11). |
| EndTxn | 26 | 0–4 | No | Transactions are out (K11). |
| WriteTxnMarkers | 27 | 0–1 | No | Transactions are out (K11); a broker-to-broker call. |
| TxnOffsetCommit | 28 | 0–4 | No | Transactions are out (K11). |
| DescribeAcls | 29 | 0–3 | No | No ACLs. |
| CreateAcls | 30 | 0–3 | No | No ACLs. |
| DeleteAcls | 31 | 0–3 | No | No ACLs. |
| DescribeConfigs | 32 | 0–4 | Serve 0–4 | Lists all 36 topic configs (Table 3). Broker configs: see Differences. |
| AlterConfigs | 33 | 0–2 | Serve 0–2 | Same configs as IncrementalAlterConfigs. |
| AlterReplicaLogDirs | 34 | 0–2 | No | Log directories do not exist: brokers hold no partition data on disk. |
| DescribeLogDirs | 35 | 0–4 | No | No log directories to describe; used by kafka-log-dirs and Admin describeLogDirs. |
| SaslAuthenticate | 36 | 0–2 | No | SASL is out. |
| CreatePartitions | 37 | 0–3 | Serve 0–3 | Growing the partition count only; validate_only works; explicit assignments are accepted and ignored (K12). |
| CreateDelegationToken | 38 | 0–3 | No | No delegation tokens. |
| RenewDelegationToken | 39 | 0–2 | No | No delegation tokens. |
| ExpireDelegationToken | 40 | 0–2 | No | No delegation tokens. |
| DescribeDelegationToken | 41 | 0–3 | No | No delegation tokens. |
| DeleteGroups | 42 | 0–2 | Serve 0–2 |  |
| ElectLeaders | 43 | 0–2 | No | No leaders to elect; used by kafka-leader-election. |
| IncrementalAlterConfigs | 44 | 0–1 | Serve 0–1 | Same configs as AlterConfigs; APPEND and SUBTRACT on list configs. |
| AlterPartitionReassignments | 45 | 0–0 | No | Partitions have no replicas or owners to reassign (K7). |
| ListPartitionReassignments | 46 | 0–0 | No | Partitions have no replicas or owners to reassign (K7). |
| OffsetDelete | 47 | 0–0 | Serve 0–0 | Deletes a classic group's committed offsets; refused with GROUP_SUBSCRIBED_TO_TOPIC while the group subscribes to the topic, as Kafka does. |
| DescribeClientQuotas | 48 | 0–1 | No | No quotas. |
| AlterClientQuotas | 49 | 0–1 | No | No quotas. |
| DescribeUserScramCredentials | 50 | 0–0 | No | SASL is out, so there are no SCRAM credentials. |
| AlterUserScramCredentials | 51 | 0–0 | No | SASL is out, so there are no SCRAM credentials. |
| DescribeQuorum | 55 | 0–2 | No | KRaft quorum API; there is no quorum. |
| UpdateFeatures | 57 | 0–1 | No | No feature flags; used by kafka-features. |
| DescribeCluster | 60 | 0–1 | Serve 0–1 | Answered from the same data as Metadata. |
| DescribeProducers | 61 | 0–0 | No | Not served; used by kafka-transactions describe-producers. |
| UnregisterBroker | 64 | 0–0 | No | KRaft broker registration; brokers register in pulicat. |
| DescribeTransactions | 65 | 0–0 | No | Transactions are out (K11). |
| ListTransactions | 66 | 0–1 | No | Transactions are out (K11). |
| ConsumerGroupHeartbeat | 68 | 0–0 | No | KIP-848 group protocol; consumers use the classic protocol by default. |
| ConsumerGroupDescribe | 69 | 0–0 | No | KIP-848 groups are not served; classic groups use DescribeGroups. |
| ListClientMetricsResources | 74 | 0–0 | No | Client telemetry (KIP-714) is not served. |
| DescribeTopicPartitions | 75 | 0–0 | No | Not served; Metadata answers the same question. |
| AddRaftVoter | 80 | 0–0 | No | KRaft quorum API; there is no quorum. |
| RemoveRaftVoter | 81 | 0–0 | No | KRaft quorum API; there is no quorum. |

## Table 2. APIs that Kafka 3.9.1 does not advertise

The message descriptors of Kafka 3.9.1 define these 27 keys. A 3.9.1 broker does not advertise
them (it prints 18 as UNSUPPORTED and leaves 9 out), because they are controller-only, between
brokers, or unstable. v1 never advertises them either. No row of Table 1 has one of these keys.

| API | Key | Descriptor range | v1 | Notes |
| --- | --: | --- | --- | --- |
| LeaderAndIsr | 4 | 0–7 | never | Broker-to-broker or broker-to-controller; its broker does not advertise it. |
| StopReplica | 5 | 0–4 | never | Broker-to-broker or broker-to-controller; its broker does not advertise it. |
| UpdateMetadata | 6 | 0–8 | never | Broker-to-broker or broker-to-controller; its broker does not advertise it. |
| ControlledShutdown | 7 | 0–3 | never | Broker-to-broker or broker-to-controller; its broker does not advertise it. |
| Vote | 52 | 0–1 | never | KRaft controller-only; its broker does not advertise it. |
| BeginQuorumEpoch | 53 | 0–1 | never | KRaft controller-only; its broker does not advertise it. |
| EndQuorumEpoch | 54 | 0–1 | never | KRaft controller-only; its broker does not advertise it. |
| AlterPartition | 56 | 0–3 | never | Broker-to-broker or broker-to-controller; its broker does not advertise it. |
| Envelope | 58 | 0–0 | never | Broker-to-broker or broker-to-controller; its broker does not advertise it. |
| FetchSnapshot | 59 | 0–1 | never | KRaft controller-only; its broker does not advertise it. |
| BrokerRegistration | 62 | 0–4 | never | KRaft controller-only; its broker does not advertise it. |
| BrokerHeartbeat | 63 | 0–1 | never | KRaft controller-only; its broker does not advertise it. |
| AllocateProducerIds | 67 | 0–0 | never | Broker-to-broker or broker-to-controller; its broker does not advertise it. |
| ControllerRegistration | 70 | 0–0 | never | KRaft controller-only; its broker does not advertise it. |
| GetTelemetrySubscriptions | 71 | 0–0 | never | Telemetry needs a client-metrics receiver, so a default 3.9.1 broker lists it as unsupported. |
| PushTelemetry | 72 | 0–0 | never | Telemetry needs a client-metrics receiver, so a default 3.9.1 broker lists it as unsupported. |
| AssignReplicasToDirs | 73 | 0–0 | never | KRaft controller-only; its broker does not advertise it. |
| ShareGroupHeartbeat | 76 | 0–0 | never | Share groups are unstable in 3.9.1; its broker does not advertise them. |
| ShareGroupDescribe | 77 | 0–0 | never | Share groups are unstable in 3.9.1; its broker does not advertise them. |
| ShareFetch | 78 | 0–0 | never | Share groups are unstable in 3.9.1; its broker does not advertise them. |
| ShareAcknowledge | 79 | 0–0 | never | Share groups are unstable in 3.9.1; its broker does not advertise them. |
| UpdateRaftVoter | 82 | 0–0 | never | KRaft controller-only; its broker does not advertise it. |
| InitializeShareGroupState | 83 | 0–0 | never | Share groups are unstable in 3.9.1; its broker does not advertise them. |
| ReadShareGroupState | 84 | 0–0 | never | Share groups are unstable in 3.9.1; its broker does not advertise them. |
| WriteShareGroupState | 85 | 0–0 | never | Share groups are unstable in 3.9.1; its broker does not advertise them. |
| DeleteShareGroupState | 86 | 0–0 | never | Share groups are unstable in 3.9.1; its broker does not advertise them. |
| ReadShareGroupStateSummary | 87 | 0–0 | never | Share groups are unstable in 3.9.1; its broker does not advertise them. |

## Table 3. Topic configs

A topic has the 36 configs that Kafka 3.9.1 describes. The broker stores every config a client
sets, returns all 36 with DescribeConfigs (the 3.9.1 default for each one not set), and applies
the configs by class:

- **Applied**: the broker acts on it now.
- **Accepted, applied with compaction**: stored and described now; it takes effect when
  compaction is built (K13).
- **Accepted, no effect**: stored and described, and nothing else.

A config name that is not one of these 36 answers INVALID_CONFIG, as 3.9.1 does. So does
`remote.storage.enable=true`, in CreateTopics, AlterConfigs and IncrementalAlterConfigs, with
3.9.1's message: "Tiered Storage functionality is disabled in the broker. Topic cannot be
configured with remote log storage." There is no tiered storage, and accepting it would suggest
there is.

| Config | 3.9.1 default | v1 class | Notes |
| --- | --- | --- | --- |
| `cleanup.policy` | `delete` | Applied | `delete` is applied, also in `compact,delete`. A topic whose policy is `compact` alone gets no retention and refuses DeleteRecords with POLICY_VIOLATION, as in 3.9.1 (K72). `compact` is accepted and applied when compaction is built; until then a topic that is only compacted keeps every record, and a record with no key is stored where 3.9.1 answers INVALID_RECORD. |
| `compression.gzip.level` | `-1` | Accepted, no effect | Stored and described. Batches are stored as the producer sent them. |
| `compression.lz4.level` | `9` | Accepted, no effect | Stored and described. Batches are stored as the producer sent them. |
| `compression.type` | `producer` | Accepted, no effect | Stored and described. Batches are stored as the producer sent them. |
| `compression.zstd.level` | `3` | Accepted, no effect | Stored and described. Batches are stored as the producer sent them. |
| `delete.retention.ms` | `86400000` | Accepted, applied with compaction | Stored and described now. |
| `file.delete.delay.ms` | `60000` | Accepted, no effect | Stored and described. |
| `flush.messages` | `9223372036854775807` | Accepted, no effect | Stored and described. |
| `flush.ms` | `9223372036854775807` | Accepted, no effect | Stored and described. |
| `follower.replication.throttled.replicas` | (empty) | Accepted, no effect | Stored and described. |
| `index.interval.bytes` | `4096` | Accepted, no effect | Stored and described. |
| `leader.replication.throttled.replicas` | (empty) | Accepted, no effect | Stored and described. |
| `local.retention.bytes` | `-2` | Accepted, no effect | Stored and described. |
| `local.retention.ms` | `-2` | Accepted, no effect | Stored and described. |
| `max.compaction.lag.ms` | `9223372036854775807` | Accepted, applied with compaction | Stored and described now. |
| `max.message.bytes` | `1048588` | Applied | Applied as Kafka 3.9.1 applies it. |
| `message.downconversion.enable` | `true` | Accepted, no effect | Stored and described. |
| `message.format.version` | `3.0-IV1` | Accepted, no effect | Stored and described. |
| `message.timestamp.after.max.ms` | `9223372036854775807` | Applied | Applied as Kafka 3.9.1 applies it. |
| `message.timestamp.before.max.ms` | `9223372036854775807` | Applied | Applied as Kafka 3.9.1 applies it. |
| `message.timestamp.difference.max.ms` | `9223372036854775807` | Applied | Deprecated in Kafka 3.9.1, which still applies it. |
| `message.timestamp.type` | `CreateTime` | Applied | Applied as Kafka 3.9.1 applies it. |
| `min.cleanable.dirty.ratio` | `0.5` | Accepted, applied with compaction | Stored and described now. |
| `min.compaction.lag.ms` | `0` | Accepted, applied with compaction | Stored and described now. |
| `min.insync.replicas` | `1` | Accepted, no effect | Stored and described. |
| `preallocate` | `false` | Accepted, no effect | Stored and described. |
| `remote.log.copy.disable` | `false` | Accepted, no effect | Stored and described. |
| `remote.log.delete.on.disable` | `false` | Accepted, no effect | Stored and described. |
| `remote.storage.enable` | `false` | Accepted, no effect | Stored and described. `true` answers INVALID_CONFIG, as 3.9.1 does with tiered storage off. |
| `retention.bytes` | `-1` | Applied | The oldest records go while at least this many bytes stay, as in Kafka 3.9.1. They go in units of the partition's part of one file, where 3.9.1 removes whole segments (K66). |
| `retention.ms` | `604800000` | Applied | Counts from the time a broker commits the records, in units of the partition's part of one file (K66). Kafka 3.9.1 counts from the largest record timestamp of a segment. |
| `segment.bytes` | `1073741824` | Accepted, no effect | Stored and described. |
| `segment.index.bytes` | `10485760` | Accepted, no effect | Stored and described. |
| `segment.jitter.ms` | `0` | Accepted, no effect | Stored and described. |
| `segment.ms` | `604800000` | Accepted, no effect | Stored and described. |
| `unclean.leader.election.enable` | `false` | Accepted, no effect | Stored and described. |

## Differences from Kafka 3.9.1

- **No transactions (K11).** FindCoordinator with key_type 1 (transaction) and InitProducerId with
  a non-null `transactional_id` answer TRANSACTIONAL_ID_AUTHORIZATION_FAILED (53), which 3.9.1
  answers when ACLs deny the ID. The Java client, librdkafka and franz-go treat it as fatal, where
  a retriable error would make them retry for 20 to 60 seconds. The transaction APIs are not
  advertised. An empty `transactional_id` answers TRANSACTIONAL_ID_AUTHORIZATION_FAILED too, as
  3.9.1 does when ACLs deny every ID; 3.9.1 without an authorizer answers INVALID_REQUEST.
- **Auto-creation follows 3.9.1, except internal names (K14).** Metadata with
  `allow_auto_topic_creation` creates an unknown topic with `num.partitions` (1), and a
  cluster-wide setting turns that off. `__consumer_offsets`, `__transaction_state` and
  `__cluster_metadata` are never auto-created. v1 differs from 3.9.1 here: 3.9.1 creates
  `__consumer_offsets` and `__transaction_state` with 50 partitions each when Metadata names
  them, and v1 never does. 3.9.1 answers UNKNOWN_TOPIC_OR_PARTITION for `__cluster_metadata`, as
  v1 does. The difference has no conformance case.
- **Idempotent producers are served.** InitProducerId with a null `transactional_id` hands out a
  producer ID that no other call in the cluster gets, at epoch 0, and Produce checks sequence
  numbers (K2). Each broker takes IDs from pulicat 1,000 at a time, so IDs are not handed out in
  order across brokers, and the rest of a block is skipped when a broker stops. While pulicat
  does not answer, InitProducerId answers COORDINATOR_LOAD_IN_PROGRESS, which clients retry, as
  3.9.1 does while it waits for a block of IDs.
- **A retry found in another broker's files has no offset (K59).** A producer's state lives in the
  broker that owns the producer. Another broker that takes the producer over, or the same broker
  after a commit whose answer was lost, rebuilds the state from the files written in the last 5
  minutes (`MDS_PRODUCER_HISTORY_MS`), which do not hold offsets. A retry of a batch found that way
  answers DUPLICATE_SEQUENCE_NUMBER (46) with base offset -1, which the Java client, librdkafka and
  franz-go count as a success without an offset. 3.9.1 answers NONE with the batch's offset,
  because a new leader has the producer state. A producer that moves after 5 minutes without a
  batch on a partition is unknown there, so any sequence is accepted, as 3.9.1 does for a producer
  it has forgotten.
- **Records are read only for a timestamp bound (K38).** A produced batch is checked by its
  header and CRC, and its records are stored as sent; 3.9.1 reads every record and refuses, for
  example, a record whose offset delta is out of order. `message.timestamp.type=LogAppendTime`
  stamps the batch's header with the broker's clock, as 3.9.1 does, and the answer carries that
  time in `log_append_time_ms`. A `message.timestamp.before.max.ms`, `after.max.ms` or
  `difference.max.ms` bound reads the records, decompressed if need be, and a record outside it
  answers INVALID_TIMESTAMP (32) with the same `record_errors` and `error_message` as 3.9.1. Not
  checked: a batch whose producer set the `LogAppendTime` attribute itself, which 3.9.1 refuses
  with INVALID_TIMESTAMP. A duplicate batch on a `LogAppendTime` topic answers the time of the
  retry, where 3.9.1 answers the time the original was appended.
- **An overloaded broker stops reading (K41).** A broker holds at most `MDS_REQUEST_MEMORY_BYTES`
  of requests (an eighth of its memory by default). Past that it reads no request and accepts no
  connection until some are answered and their batches stored or refused, so clients wait
  instead of getting an error; 3.9.1 likewise stops reading when `queued.max.requests` are
  queued. A connection that sends nothing for 10 s in the middle of a request, or takes no byte of
  an answer for 10 s, is closed.
- **No message format v0 or v1.** Produce v0 to v2 and Fetch v0 to v3 carry the message sets of
  magic 0 and 1, which are not converted, as in Kafka 4.0. The broker serves Produce from v3 and
  Fetch from v4; a request at a lower version closes the connection. Produce is advertised from v0
  all the same, as Kafka 4.0 does, because librdkafka turns compression off without it. Fetch is
  served from v4, so librdkafka writes record batches, which it does only to a broker that lists
  Fetch from v4, and sends message sets of format v0 otherwise. Such a set, of any length, answers
  INVALID_RECORD (87) for its partition, as 3.9.1 does from Produce v3, and the other partitions
  of the request are stored.
- **Records cut short close the connection.** A Produce whose records end inside an entry, or
  begin with a format-2 entry shorter than 61 bytes, closes the connection, where 3.9.1 (with acks
  other than 0) keeps it and answers an error, INVALID_RECORD (87) for the partition of a cut
  entry. An entry whose length field is below 14 closes the connection or answers INVALID_RECORD,
  where 3.9.1 answers CORRUPT_MESSAGE (2) for every partition.
- **A topic deleted and created again may refuse one Produce.** For up to 2 s after a topic is
  deleted and created again under the same name, a broker may still use the deleted topic and
  answer a Produce UNKNOWN_TOPIC_OR_PARTITION (3); nothing is stored under the deleted topic, the
  client sends the batch again and it is stored in the new topic, but a Java client with
  idempotence off and more than one request in flight may store the batches it sends again in
  another order, as after any error it retries.
- **A Produce answer waits at least 5 s.** The broker answers once the batches are stored, at most
  the request's `timeout_ms` later, but never sooner than 5 s, whatever `timeout_ms` says: a batch
  waits up to 250 ms for its file to be written, so a request that allows 0 ms would otherwise
  never succeed. Partitions still waiting then answer REQUEST_TIMED_OUT.
- **A new log start takes about 1 s to reach every broker (K71).** The broker that answers
  DeleteRecords refuses a fetch below the new start at once, with OFFSET_OUT_OF_RANGE. Another
  broker may still return the deleted records until the bounds it holds are 1 s old and it has read
  them again, and for longer while the pulicat replica it reads is behind. A start that retention
  moves reaches every broker the same way. Produce answers the log start that the broker holds in
  memory, or 0 when it holds none. In 3.9.1 the partition's leader knows its start at once.
- **CreatePartitions grows a topic (K12).** Versions 0 to 3. It writes the new partition count in
  one version-checked write, and the count can only grow, otherwise INVALID_PARTITIONS.
  `validate_only` works. Explicit replica assignments are accepted and ignored.
- **Topic configs fall into three classes (K13).** See Table 3. Compression settings do not
  recompress: batches are stored as the producer sent them, and `compression.type` has no effect.
- **Group limits (K34).** A group ID is at most 1,000 bytes (INVALID_GROUP_ID); 3.9.1 has no
  limit. One member's subscription and assignment are at most 64 KiB together; past that, the
  leader's SyncGroup answers UNKNOWN_SERVER_ERROR, which 3.9.1 answers when a group's record passes
  its log's message size (about 1 MiB for the whole group).
- **No ACLs, no SASL, no delegation tokens, no quotas.** Every client is anonymous and unlimited.
  The APIs for them are not advertised.
- **The one listener is plaintext or TLS (K79).** With `MDS_KAFKA_TLS_CERT` and
  `MDS_KAFKA_TLS_KEY` set to PEM files, or `--tls-cert=` and `--tls-key=` given to
  `manifester serve`, the listener serves TLS 1.2 and 1.3 only and closes a plaintext client. A flag
  overrides its variable, and the two files are set both or neither. The passphrase of an encrypted
  PKCS#8 key comes from the file that `MDS_KAFKA_TLS_KEY_PASSPHRASE_FILE` or
  `--tls-key-passphrase-file=` names; the older `Proc-Type: 4,ENCRYPTED` form, HMAC-SHA1 and Triple
  DES are refused. A broker that cannot use the files does not start. The broker asks for no client
  certificate, so a client stays anonymous. There is one listener, where 3.9.1 can serve several,
  so every broker of a cluster takes the same setting. The files are read at startup, and a new
  certificate takes a restart. A run that ends, when the broker stops or is fenced, closes its
  connections without a TLS close.
- **No replicas and no leaders.** The cluster has no controller election and no partition
  reassignment (K7). Metadata names one broker of the client's own zone for every partition (K53,
  K54), or one of any zone when the client names none (K58), and any broker accepts any
  partition, so a client that asks for a partition's leader gets a broker that will serve it.
- **Broker configs (K17).** DescribeConfigs for a broker resource answers Kafka 3.9.1's 314
  broker configs at their defaults (`kafka/broker/core/src/broker_configs.tsv`, read from a
  3.9.1 broker), with no documentation, except that `node.id`, `broker.id`, `broker.rack`,
  `advertised.listeners`, `num.partitions` and `auto.create.topics.enable` show the broker's and
  the cluster's real settings. A broker-logger resource answers the root logger at INFO; 3.9.1
  lists every logger it has made (about 136). AlterConfigs and IncrementalAlterConfigs on this
  broker's resource, or on its broker logger, are accepted and ignored; 3.9.1 applies dynamic
  broker configs, refuses read-only ones ("Cannot update these configs dynamically") and bad
  values, and checks logger names and levels. The checks of the resource name (another broker's
  id, a name that is not a number) answer as 3.9.1 does.
- **AlterConfigs naming one resource twice** answers INVALID_REQUEST ("Each resource must appear
  at most once.") for both, as IncrementalAlterConfigs does in both. 3.9.1 never answers such an
  AlterConfigs request.
- **Config values are described as they were set.** 3.9.1 rewrites a value in its type's form first:
  `TRUE` becomes `true` and `a, b` becomes `a,b`. Both accept the same values.
- **Two mistakes in one CreateTopics entry.** v1 checks the partition count before the configs, so a
  topic with 0 partitions and `remote.storage.enable=true` answers INVALID_PARTITIONS; 3.9.1
  answers INVALID_CONFIG. The topic is refused in both.
- **Client-metrics resources are not served.** DescribeConfigs and the alter APIs answer
  INVALID_REQUEST for resource type 16, as for an unknown type; 3.9.1 stores metric subscriptions
  under it. v1 does not serve the telemetry APIs that use them.
- **No leader epochs.** Brokers have no leader epochs: Metadata reports −1, and
  OffsetForLeaderEpoch is not served. ListOffsets from version 4 answers leader epoch 0 with an
  offset and −1 without one, as 3.9.1 answers for a log whose leader never changed.
- **Replication factor is accepted and ignored (K15).** CreateTopics accepts any factor of 1 or
  more, or -1, and describes it back. 3.9.1 refuses a factor above the live brokers with
  INVALID_REPLICATION_FACTOR; v1 does not.
- **Topic names that differ only in `.` and `_` can exist together (K57).** Kafka 3.9.1 refuses to
  create `a_b` when `a.b` exists, with INVALID_TOPIC_EXCEPTION ("collides with existing topic");
  v1 creates both.
- **CreateTopics refuses all three internal names.** `__consumer_offsets`, `__transaction_state`
  and `__cluster_metadata` answer INVALID_REQUEST ("Creation of internal topic … is
  prohibited."). 3.9.1 refuses only `__cluster_metadata` and creates the other two as ordinary
  topics.
- **Topic IDs in Metadata before version 12.** At versions 10 and 11, 3.9.1 refuses a request
  that names a topic by ID, or names none, with INVALID_REQUEST in place of the whole answer.
  v1 looks topics up by name at those versions and answers INVALID_REQUEST only for an entry
  with no name. From version 12 v1 looks up names and IDs alike, where 3.9.1 ignores the names
  once any ID is given.
- **Replica assignments are not checked.** 3.9.1 refuses an assignment to a broker that is not
  registered, an empty replica list, and in CreateTopics partition numbers that are not 0, 1,
  2, …, with INVALID_REPLICA_ASSIGNMENT. v1 uses only how many assignments there are.
- **DeleteTopics with the name and the ID of one topic.** 3.9.1 answers INVALID_REQUEST ("The
  provided topic name maps to an ID that was already supplied.") and deletes nothing. v1
  deletes the topic for the first entry and answers the second that the topic is unknown.
- **CreatePartitions past 10,000 new partitions in one request.** v1 answers POLICY_VIOLATION
  ("Excessively large number of partitions per request."), as both v1 and 3.9.1 do for
  CreateTopics; 3.9.1 answers UNKNOWN_SERVER_ERROR.
