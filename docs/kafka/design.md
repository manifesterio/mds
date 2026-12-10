# Kafka on pulicat: design

How the broker keeps its state in pulicat. The decisions behind it are in
[decisions.md](decisions.md) (K1–K36); the order of work is in [plan.md](plan.md).

## Shape

- Brokers are stateless (K3). Each batches produce requests from any partition for up to 250 ms,
  writes them as one segment object to S3, commits the segment in one pulicat `Submit` (K4), then
  acknowledges the producers.
- Brokers call pulicat directly (K5). A cluster has one pulicat deployment with two virtual
  tables, `cluster` and `groups`, each on its own DynamoDB table (K6).
  Pulicat runs as its own role of the `manifester` binary, one server per virtual table, and
  brokers reach it over gRPC on TCP (K19).
- Metadata spreads partitions across the live brokers by hash, and any broker may commit any
  partition (K7).
- Pulicat offers `Submit` (puts, deletes and checks with conditions), `Get`, `TransactGet`, and two
  new operations (K8): **Append** (add n to a counter key and store a value under the new count,
  inside a `Submit`) and **Scan** (an ordered read of the keys under a prefix).

## Rules the layout follows

1. **One segment, one `Submit`.** Everything a segment commit touches lives in `cluster`.
2. **Key topic data by topic number, never by name.** A topic recreated under an old name gets a
   new number and a new ID, so nothing left from the old topic can collide with it.
3. **Assign offsets at commit, after the segment is durable.** The partition's counter is the high
   watermark, so a reader never sees a hole and never sees an offset whose data is missing.
4. **One kind of writer per key, or a version check.** Produce writes the offset counter,
   retention writes the log start, and only a group's owner writes the group (K32).
   Compaction and retention both change entries, always with a version check.
5. **Deadlines are fields, and correctness never rests on them.** Every takeover is a
   version-checked write, and a dead broker's run is fenced before anything of it is cleaned up.
6. **The segment's own footer lists what is in it.** Pulicat stores only what reads need, to keep
   bytes off the log.

## Keys

Conventions (K20, K21):

- A key is a short tag and `/`-separated components. Numbers are plain decimal; only the entries
  Append creates carry 20 digits (`d/17/3/l/00000000000000001250`). Every prefix a Scan uses ends
  with `/`.
- Topic data is keyed partition first, `d/{num}/{p}/…`, by the topic's number (rule 2).
- Group data is keyed by the group's number (K33): `g/{num}`, `gm/{num}/…`, `go/{num}/…`.
- Values are protobuf structs written with `prost` derives; the tables list their fields.
- In calls, `@v` means the write is checked against the version just read. `7f3a…` stands for a
  topic ID: 16 bytes in values, 32 hex characters in the `ti/` key.

### `cluster`

**Cluster and topics**

| key | fields | example |
|---|---|---|
| `cluster` | cluster_id, layout_format, num_partitions, auto_create, created_ms | `cluster` → `q1Xe…` (22 characters), 1, 1, true, 1764979200000 |
| `topics` | the last topic number given out (a 20-digit counter, written with `@v`) | `topics` → `00000000000000000017` |
| `t/{num}` | name, topic_id, partitions, replication_factor, config overrides, created_ms | `t/17` → orders, 7f3a…, 12, 3, `retention.ms=86400000`, 1764979200000 |
| `tn/{name}` | num | `tn/orders` → 17 |
| `ti/{topic_id}` | num | `ti/7f3a…` → 17 |
| `td/{num}` | the topic's record and deleted_ms, while the topic is being deleted | `td/17` → orders, 7f3a…, 12, …, 1764990000000 |

- A topic number stands for the topic in every data key (K20). The topic ID is kept for the wire:
  Metadata v10+, Fetch v13+ and DeleteTopics v6.
- `num_partitions` and `auto_create` (K14, K16) are written once, from the configuration of the
  first broker to start, so every broker uses the same values.
- Only config overrides are stored; DescribeConfigs fills in Kafka 3.9.1's defaults (Table 3 of
  compatibility.md). A record must fit pulicat's 64 KiB value limit: a create or alter that would
  pass it answers INVALID_CONFIG. Topic names are at most 249 characters, as in Kafka
  (INVALID_TOPIC_EXCEPTION).

| request | calls on `cluster` | atomicity and consistency |
|---|---|---|
| CreateTopics v0–7; Metadata with auto-creation | `Get topics` (Linearizable) gives n, then `Submit[Put topics = n+1 @v, Put tn/{name} = n+1 if absent, Put ti/{id} = n+1 if absent, Put t/{n+1} if absent]` | One `Submit` per topic, because Kafka answers per topic. `validate_only` makes no `Submit`. |
| DeleteTopics v0–6 | look up the number, then `Submit[Delete tn/{name} @v, Delete ti/{id} @v, Delete t/{num} @v, Put td/{num} if absent]` | One `Submit` per topic. A job clears `d/{num}/`, then deletes `td/{num}` (K22). |
| CreatePartitions v0–3 | `Get t/{num}` (Linearizable), then `Submit[Put t/{num} @v]` | Grows only, otherwise INVALID_PARTITIONS (K12). |
| AlterConfigs v0–2, IncrementalAlterConfigs v0–1 | `Get t/{num}` (Linearizable), then `Submit[Put t/{num} @v]`; on a version mismatch, read again, reapply and retry | One `Submit` per resource. Broker resources make no call (K17). |
| DescribeConfigs v0–4 | `Get t/{num}` | Defaults filled in. |
| Metadata for all topics | `Scan t/`, in pages of up to 1,000 keys or 1 MiB | Each page is read at one position. |
| Lookups by name (Metadata, Produce, ListOffsets, DeleteRecords) or by ID (Fetch v13+, DeleteTopics v6) | `Get tn/{name}` or `Get ti/{id}`, then `Get t/{num}` | Cached in the broker, read again (Linearizable) on a miss. |
| DescribeCluster v0–1 | `Get cluster` | |
| A broker's first start | `Submit[Put cluster if absent]`, then `Get cluster` | |

| # | state before | request | result |
|---|---|---|---|
| T1 | `topics` = 16 | CreateTopics `orders`, 12 partitions | Committed: `topics` = 17, `t/17`, `tn/orders` = 17, `ti/7f3a…` = 17. Answer NONE. |
| T2 | `tn/orders` exists | CreateTopics `orders` | Aborted, KeyExists at op 1. Answer TOPIC_ALREADY_EXISTS. |
| T3 | two brokers create `a` and `b` from `topics` = 16 | | One commits 17. The other aborts with VersionMismatch at op 0, reads 17 and commits 18. |
| T4 | `orders` has 12 partitions | CreatePartitions `orders` to 8 | No `Submit`. Answer INVALID_PARTITIONS. |
| T5 | after T1 | DeleteTopics `orders` | Committed. Answer NONE. `d/17/…` is cleared later. |
| T6 | after T5, a broker with a stale cache commits a segment holding `orders`-3 | its `Check t/17 exists` | Aborted, KeyMissing. The broker reads again and answers UNKNOWN_TOPIC_OR_PARTITION. |
| T7 | after T5 | CreateTopics `orders` | Number 18 and a new ID; `d/18/…` never meets `d/17/…`. |

Hot keys: none. `topics` conflicts only between concurrent creates, and the loser retries. Config
changes never abort segment commits, because commits check that `t/{num}` exists, not its version.
Retention deletes nothing here.

**Brokers, runs and producer IDs**

| key | fields | example |
|---|---|---|
| `b/{node_id}` | run, host, port, rack, heartbeat_ms | `b/3` → 42, 10.0.4.17, 9092, use1-az2, 1764979260000 |
| `runs` | the last run number given out (a 20-digit counter, written with `@v`) | `runs` → `00000000000000000042` |
| `r/{run}` | node_id, host, port, started_ms, reserved | `r/42` → 3, 10.0.4.17, 9092, 1764979200000, 128 |
| `f/{run}` | fenced_ms, by_node | `f/41` → 1764979205000, 3 |
| `pid` | the next producer ID not given out (a 20-digit counter, written with `@v`) | `pid` → `00000000000000048000` |

- A run is one process lifetime of a broker. `reserved` bounds the segment numbers the run may
  have uploaded. A fenced run cannot reserve more, so cleanup knows every object a run may have
  written without listing S3.
- A broker heartbeats every 2 s and is dead when its heartbeat is 9 s old (K23).
- `topics`, `runs` and `pid` are plain counters written with `@v`. Append is used only for
  partition logs.

| event or request | calls on `cluster` | atomicity and consistency |
|---|---|---|
| Broker start | `TransactGet[b/{id}, runs]` (Linearizable). If `b/{id}` holds another run with a fresh heartbeat, wait until it is 9 s old (K24). Then `Submit[Put runs = N @v, Put r/{N} if absent, Put b/{id} @v (or if absent), Put f/{old run} if absent]` | Registering and fencing the previous run are one `Submit`. |
| Heartbeat, every 2 s | `Submit[Put b/{id} @v]` | A version mismatch means the run was fenced or its node ID taken: the run stops serving and the process starts a new run. |
| Reserving 64 segment numbers | `Submit[Put r/{N} with reserved + 64 @v, Check f/{N} absent]` | A fenced run cannot reserve. |
| A heartbeat 9 s old, seen by any broker | `Submit[Put f/{run} if absent, Delete b/{id} @v]` | Idempotent: the losers abort harmlessly, so it needs no job claim. |
| Clean shutdown | `Submit[Delete b/{id} @v, Put f/{N} if absent]` | Metadata drops the broker at once, and a restart does not wait. |
| Metadata v0–12, DescribeCluster v0–1, FindCoordinator v0–6 | `Scan b/` (Stale), cached and read again every 2 s; brokers whose heartbeat is 9 s old are left out | |
| InitProducerId v0–5 with a null `transactional_id` | From the broker's block of 1,000. When the block is used up: `Get pid` (Linearizable), then `Submit[Put pid = n + 1000 @v]`. Epoch 0, as in Kafka 3.9.1. | On a version mismatch, read again and retry (K25). |
| InitProducerId v0–5 with a `transactional_id` | No call: TRANSACTIONAL_ID_AUTHORIZATION_FAILED (K11). | |

| # | state before | event | result |
|---|---|---|---|
| B1 | no `b/3`, `runs` = 41 | broker 3 starts | Registered as run 42. |
| B2 | `b/3` holds run 41, heartbeat 20 s old | broker 3 restarts | Run 43 registered and `f/41` put in one `Submit`; run 41's late commits abort. |
| B3 | `b/3` holds run 41, heartbeat 1 s old | a second process with node ID 3 starts | No `Submit` yet: it waits until the heartbeat is 9 s old, then fences run 41 and registers. |
| B4 | run 42's heartbeat is 9 s old | brokers 5 and 7 both notice | One commits `f/42` and deletes `b/3`; the other aborts with KeyExists, harmlessly. |
| B5 | after B4, run 42 wakes from a pause | its heartbeat | Aborts. Run 42 stops serving and the process starts a new run. |
| B6 | run 42 has `reserved` = 128 and is fenced | it tries to reserve more | Aborts at the fence check. Cleanup looks at numbers 1 to 128 only. |
| P1 | the broker's block is used up, `pid` = 48000 | InitProducerId | `pid` = 49000. Answers producer 48000, epoch 0. |

Hot keys: none. Each `b/{id}` has one writer, and the counters conflict only when brokers start or
take blocks at the same moment. Every value here is under 100 bytes. Retention deletes nothing
here; cleanup deletes `r/{N}` and `f/{N}` once every segment of a fenced run is gone.

**Segments and partition logs**

| key | fields | example |
|---|---|---|
| `w/{run}/{seq}` | level, bytes, created_ms, dead_ms, parts: (t, p, hw_seen) at level 0, (t, p, end) above | `w/42/17` → 0, 262144, 1764979261000, —, `(17, 3, 1200) …` |
| `cp/{run}/{seq}` | a compaction in progress: its inputs and outputs | `cp/42/300` → inputs `42/17, 42/18`, outputs `42/300, 42/301` |
| `gc/{run}/{due}/{seq}` | nothing: a dead file waiting to be deleted (due is 20 digits, so oldest first) | `gc/42/00000001764979861000/17` |
| `d/{t}/{p}/l` | the high watermark (an Append counter) | `d/17/3/l` → `00000000000000001250` |
| `d/{t}/{p}/l/{end}` | run, seq, byte_start, byte_len, count, max_ts_ms (the Append's entry) | `d/17/3/l/00000000000000001250` → 42, 17, 81920, 4096, 50, 1764979261234 |
| `d/{t}/{p}/s` | log_start_offset (missing means 0) | `d/17/3/s` → 1000 |
| `d/{t}/{p}/p/{pid}` | epoch; the last 5 batches, each first_seq, last_seq, run, seq, delta, hw_seen; last_write_ms | `d/17/3/p/48000` → 0, `(50, 99, 42, 17, 0, 1200) …`, 1764979261234 |

- The segment object is `wal/{run}/{seq}` in S3. Its bytes carry no offsets: Fetch writes each
  batch's base offset into the batch header, which the CRC does not cover. Offsets come only from
  the Append (rule 3).
- An entry is one partition's range in one segment, keyed by its end offset (exclusive); its base
  is end − count. A fetch at offset X scans from `d/{t}/{p}/l/{X+1}` and gets the range that
  contains X.
- One Append op writes both the counter and the entry: it adds count to `d/{t}/{p}/l` and puts the
  entry at `d/{t}/{p}/l/{new counter}`. So the commit has no separate Put for the entry, and no
  other op in the same `Submit` may touch a key under `d/{t}/{p}/l/`.
- Producer state makes the idempotent producer work. A retry of any of the producer's last 5
  batches to the partition is answered with its original offset; a batch that skips a sequence
  number or carries an old epoch is refused. Under KIP-360 an idempotent producer bumps its own
  epoch, so the epoch is tracked per partition.
- The Append assigns offsets only when the commit applies, so producer state cannot hold them.
  Each batch keeps a locator instead: its segment (run, seq); `delta`, the records before it in its
  range; and `hw_seen`, the high watermark the broker knew before the commit. A duplicate is
  answered by scanning entries from `hw_seen` to that segment's entry, usually the first one; its
  base offset is end − count + delta (K26).

| request | calls on `cluster` | consistency |
|---|---|---|
| Fetch v0–17 | `TransactGet[d/{t}/{p}/l, d/{t}/{p}/s]` and `Scan d/{t}/{p}/l/ From(d/{t}/{p}/l/{X+1})` | Stale (K27): the broker caches each partition's high watermark and recent entries, and refreshes them with one poll per partition, shared by every fetch waiting on it. |
| ListOffsets v0–9 | EARLIEST is `s`, LATEST is `l`. A timestamp T scans entries from `s` for the first with max_ts_ms ≥ T, then reads that range from S3 for the exact offset. | Linearizable: clients list offsets right after producing. |
| DeleteRecords v0–2 | `TransactGet[d/{t}/{p}/l, d/{t}/{p}/s]` (Linearizable), then `Submit[Put d/{t}/{p}/s = o @v (or if absent)]` | Answers low_watermark o. A job deletes the entries below it. |

### `groups`

The protocol itself (states, timers, checks and walk-throughs) is in [groups.md](groups.md).

| key | fields | example |
|---|---|---|
| `groups` | the last group number given out (a 20-digit counter, written with `@v`) | `groups` → `00000000000000000009` |
| `gn/{name}` | num | `gn/payments-svc` → 9 |
| `g/{num}` | name, state, generation, protocol_type, protocol, leader, state_ms | `g/9` → payments-svc, STABLE, 7, consumer, range, `consumer-1-9b2e…`, 1764979265000 |
| `ge/{num}` | node_id, run, load_ms: the owner's fence, written only by a load and by a group's creation | `ge/9` → 3, 42, 1764979265000 |
| `gm/{num}/{gen}/{member_id}` | instance_id, client_id, host, session_ms, rebalance_ms, subscription, assignment | `gm/9/7/consumer-1-9b2e…` → —, consumer-1, /10.0.9.4, 45000, 300000, `<bytes>`, `<bytes: orders 0–5>` |
| `go/{num}/{t}/{p}` | offset, leader_epoch, metadata, commit_ms, expire_ms (optional: commit time plus `retention_time_ms`, for OffsetCommit v2–4) | `go/9/17/3` → 1250, -1, "", 1764979265000 |
| `gd/{num}` | name, deleted_ms, while the group is being deleted | `gd/9` → payments-svc, 1764990000000 |

- The group's owner (K30, by group name) runs JoinGroup, SyncGroup, Heartbeat and LeaveGroup in
  memory, as Kafka's coordinator does (K32). It writes only completed generations, a group turning
  Empty, and a replaced static member. Heartbeats and session deadlines are never written.
- A group gets its number on its first write: `Get groups` (Linearizable) gives n, then
  `Submit[Put groups = n+1 @v, Put gn/{name} = n+1 if absent, Put g/{n+1} if absent, Put ge/{n+1} if absent]` (K33).
- Every other group `Submit` starts with `Check ge/{n} @f` (K32), where `f` is the version from the
  owner's own load or creation. It holds at most 99 ops and about 300 KiB (pulicat allows 100 ops
  and 350 KiB); a larger write takes several `Submit`s, each starting with the check.
- Offsets name topics by number (K20). OffsetFetch skips numbers no longer in the catalog.
- Subscription and assignment are the consumer protocol's bytes, stored as sent.

| request | calls on `groups` | atomicity and consistency |
|---|---|---|
| FindCoordinator v0–6 (group) | none: the owner by rendezvous over the cached `b/` (K30) | |
| A group's first request on a new owner | `Get gn/{name}`, `TransactGet[g/{n}, ge/{n}]`, `Scan gm/{n}/{gen}/` (all Linearizable), then `Submit[Put ge/{n} = {self} @v]` | The write changes `ge/{n}`'s version, so every later `Submit` of the previous owner aborts at its first op. Members keep their generation and get a fresh session. |
| JoinGroup v0–9, Heartbeat v0–4, LeaveGroup v0–5 | none: in memory | |
| SyncGroup v0–5 from the leader | `Submit[Check ge/{n} @f, Put g/{n} with generation G, Put gm/{n}/{G}/{member} for each member]`, then `Delete gm/{n}/{P}/…` in pages, where P is the generation `g/{n}` held before | One `Submit` while it fits 99 ops and about 300 KiB. A larger group writes its members in pages, each starting with `Check ge/{n} @f`, and `g/{n}` last, which makes the generation visible. Failed attempts' leftovers under `gm/{n}/{G}/` are cleared first. |
| The group turns Empty, or a static member is replaced | `Submit[Check ge/{n} @f, Put g/{n}, …]` | |
| OffsetCommit v1–9 | `Submit[Check ge/{n} @f, Put go/{n}/{t}/{p} for up to 98 partitions]` | Generation and member checked in memory first. A larger commit, or one past about 300 KiB, takes several `Submit`s; Kafka answers per partition. v0 answers UNSUPPORTED_VERSION (K36). |
| OffsetFetch v1–9 | `TransactGet` of the asked keys, or `Scan go/{n}/` (Linearizable) | Never from a cache, so a replaced owner cannot answer old offsets. v0 answers UNSUPPORTED_VERSION (K36). |
| DescribeGroups v0–5 | none: in memory, after loading | |
| ListGroups v0–5 | `Scan g/` (Stale), keeping the groups this broker owns | Groups loaded in memory report their live state. |
| DeleteGroups v0–2 | `Submit[Delete ge/{n} @v, Delete gn/{name}, Delete g/{n}, Put gd/{n} if absent]` | Only an Empty group, otherwise NON_EMPTY_GROUP. A job clears `gm/{n}/` and `go/{n}/`, then `gd/{n}`. |
| OffsetDelete v0 | `Submit[Check ge/{n} @f, Delete go/{n}/{t}/{p} for up to 98 partitions]` | GROUP_SUBSCRIBED_TO_TOPIC while the group subscribes to the topic. |

| # | state before | request | result |
|---|---|---|---|
| G1 | `groups` = 8; no `gn/payments-svc` | consumer-1 joins `payments-svc`; the leader's SyncGroup | Two `Submit`s: number 9, then generation 1 with one member. |
| G2 | `g/9` STABLE at generation 7, three members | consumer-4 joins; the leader's SyncGroup | `g/9` at generation 8 and four `gm/9/8/…` in one `Submit`; then the three `gm/9/7/…` deleted. |
| G3 | broker 3 owns `payments-svc`; broker 5 starts and wins its hash | a member's next Heartbeat | Broker 3 answers NOT_COORDINATOR. Broker 5 loads and writes `ge/9`; members carry on at generation 7, with no rebalance. A commit broker 3 had in flight aborts at `Check ge/9`. |
| G4 | `g/9` at generation 8 | OffsetCommit at generation 7 | ILLEGAL_GENERATION (a member; a non-member gets UNKNOWN_MEMBER_ID); no `Submit`. |
| G5 | `g/9` STABLE | DeleteGroups `payments-svc` | NON_EMPTY_GROUP; no `Submit`. Once Empty: committed, and `gd/9` cleared later. |
| G6 | topic `orders` (17) deleted; `go/9/17/0` to `go/9/17/11` remain | OffsetFetch of all topics | Topic 17 skipped. The next retention pass deletes the 12 keys. |
| G7 | `g/9` Empty for 8 days | retention pass | `go/9/…` deleted, then the group as by DeleteGroups. |

Sizes: an offset is about 30 bytes plus its metadata; a member about 200 bytes plus its
subscription and assignment. Limits (K34): a group name of at most 1,000 bytes (INVALID_GROUP_ID),
offset metadata of at most 4,096 characters (Kafka's `String.length`; OFFSET_METADATA_TOO_LARGE,
Kafka's `offset.metadata.max.bytes`), and a member's subscription and assignment of at most 64 KiB
together (the leader's SyncGroup answers UNKNOWN_SERVER_ERROR, as Kafka does for a group record
too large for its log). Hot keys: none; only the owner writes a group, and every `Submit` checks
`ge/{n}` without writing it. Retention deletes, every 10 minutes (K35): offsets of a group Empty for 7
days; offsets of a group that never joined, 7 days after each commit; offsets of topics a Stable
group no longer subscribes to, 7 days after their commit (KIP-496); offsets of deleted topics; and
then an Empty group with no offsets left.

## The segment commit

One `Submit` per segment (K4):

| op | why |
|---|---|
| `Put w/{run}/{seq}` if absent | A retry past pulicat's dedup window (8,192 log positions) cannot apply twice; it also registers the segment for cleanup. |
| `Check f/{run}` absent | A fenced run's late commit aborts. |
| `Check t/{num}` exists, once per topic in the segment | A broker with a stale cache cannot write data for a deleted topic (K22). |
| `Append d/{t}/{p}/l` +count, with the entry as its value, once per partition | Assigns the range's offsets and writes its entry; the response returns the new counter. |
| `Put d/{t}/{p}/p/{pid}` @v (if absent for a producer's first batch), once per idempotent producer per partition | Dedup and the epoch check, atomic with the offsets. |

- A `Submit` holds at most 100 ops: 2 + topics + partitions + idempotent producer-partitions. The
  broker ends a segment before the batch that would pass it.
- The broker knows each producer state's version from its cache, or reads it with `TransactGet`
  (up to 100 keys) before the `Submit`.

| the `Submit` aborts at | the broker |
|---|---|
| `Check f/{run}` | stops the run and answers NOT_LEADER_OR_FOLLOWER |
| `Check t/{num}` | answers UNKNOWN_TOPIC_OR_PARTITION for that topic and commits the rest again |
| a producer state's version | reads the producer states again, checks the sequences again, and commits again |
| `Put w/{run}/{seq}` (it exists: the segment committed and its answer was lost past the dedup window) | answers REQUEST_TIMED_OUT; idempotent producers retry and are answered from producer state |

| # | state before | event | result |
|---|---|---|---|
| S1 | `d/17/3/l` = 1200 | segment 42/17 carries 50 records of `orders`-3 from producer 48000, seq 50–99 | Committed, counter 1250, so base 1200. Entry `d/17/3/l/…1250`; the producer state gains `(50, 99, 42, 17, 0, 1200)`. |
| S2 | as S1 | broker 5 commits 30 records of `orders`-3 at the same moment | Both commit: Append never conflicts. One range ends at 1250, the other at 1280. |
| S3 | after S1 | the producer retries seq 50–99 through broker 7 | A duplicate, by producer state: a scan from `…1201` finds segment 42/17's entry. Answers base 1200; no `Submit`. |
| S4 | last_seq 99 | seq 150 arrives | OUT_OF_ORDER_SEQUENCE_NUMBER; no `Submit`. |
| F1 | high watermark 1280 | Fetch at 1210 | Entry `…1250`, base 1200: returns from the batch that contains 1210, with base offsets written in. |
| F2 | start 1000, high watermark 1280 | Fetch at 900 or 1300 | OFFSET_OUT_OF_RANGE. |

Sizes: an entry is about 25 bytes, a producer state about 70, a `w/` record about 12; a commit of
33 partitions is about 4 KB. Hot keys: counters never conflict. A producer state conflicts only
when two brokers commit the same producer's partition at once, which aborts that segment's
`Submit` once. Retention deletes entries whose end is at or below `s`, producer states not written
for a day (`producer.id.expiration.ms`), and `w/` records once their object is gone; `l` and `s` go
only with their topic.

## Background jobs

Each job runs on its owner (K30): a live run for its own files; the live broker with the highest
hash(id, node_id) for everything else. Owners keep no state; when one dies, its jobs move with the
hash within about 9 s plus one interval.

| job | owner | what it does | calls |
|---|---|---|---|
| Compaction (K28) | the run, or a fenced run's owner | When a run has two files at one level (a level-0 file only after 5 minutes), merge them: copy each live range, so ranges whose entries are gone are dropped; join a partition's adjacent ranges; write ranges of 64 MiB or more to one file per topic, never merged again, and the rest to one file at the next level. | Upload the outputs, then `Submit[Put cp/{run}/{seq}, Put w/ of each output if absent]`; then pages of `Put` each surviving entry with its new location `@v` (same key, so end offsets do not change) or `Delete` the entries joined into a later one `@v`; the last page marks the inputs dead and queues them in `gc/`, and deletes `cp/`. |
| Liveness, every 5 min (K29) | the file's owner | For each of its files above level 0 that is not dead and not still being written by a compaction: look up its parts' entries. A file with no part whose entry still points at it is dead. | `Scan w/{run}/`; `TransactGet` of up to 100 entry keys; then `Submit[Put w/{f} with dead_ms @v, Put gc/{run}/{due}/{seq} if absent]` |
| Garbage collection (K29) | the run's owner | Delete each file whose `gc/` entry is due (10 minutes after it died). | `Scan gc/{run}/` up to now; S3 DELETE `wal/{run}/{seq}`; `Submit[Delete w/{run}/{seq} @v, Delete gc/…]` |
| Orphan sweep (K29) | the fenced run's owner, 1 hour after `fenced_ms` | Delete every reserved number with no `w/` record (S3 DELETE of a missing object is harmless). When `w/{run}/` and `gc/{run}/` are empty, delete the run's keys. | `TransactGet w/{run}/{seq}` in hundreds; S3 DELETE; `Submit[Delete r/{run}, Delete f/{run}]` |
| Retention, every 5 min (K31) | the partition's owner | Move `s` past the expired prefix of whole ranges (by `retention.ms`, or by `retention.bytes` summed in a full scan), then delete the entries below `s`; delete producer states not written for a day. | `Scan d/{t}/{p}/l/`; `Submit[Put d/{t}/{p}/s @v]`; pages of `Delete … @v` |
| Topic delete (K22) | the topic's owner | Clear `d/{num}/`, then `td/{num}`. | `Scan d/{num}/` in pages; `Delete` up to 100 keys per `Submit` |
| Group retention, every 10 min (K35) | the group's owner | Applies the group retention rules; an Empty group with no offsets left is then deleted as by DeleteGroups. | `Scan g/`; `Scan go/{n}/`; `Submit[Check ge/{n} @v, Delete go/… @v for up to 98 keys]` |
| Group delete (K33) | the owner of `gd/{num}` | Clear `gm/{num}/` and `go/{num}/`, then `gd/{num}`. | `Scan` in pages; `Delete` up to 100 keys per `Submit` |

- A file is never read after its `gc/` entry is due: the delay outlasts the brokers' entry caches
  and any running fetch. Restoring a pulicat snapshot older than this delay would point at deleted
  files.
- A broker answers backpressure the way WarpStream's agents do: it stops reading from client
  sockets once its unflushed bytes or files pass a limit set from its memory, and background jobs
  give way to produce. The limits are set in E15 and E18.

| # | state before | event | result |
|---|---|---|---|
| R1 | `orders`-3 (7-day retention): `s` = 1000; entries `…1050` and `…1100` 8 days old, `…1150` 6 days old | retention pass | `s` = 1100; entries `…1050` and `…1100` deleted. |
| R2 | after R1, every part of file 40/3 has lost its entry | the owner's next liveness pass | `w/40/3` marked dead and `gc/40/{due}/3` put; 10 minutes later the object and both keys go. |
| R3 | DeleteRecords `orders`-3 to 1120 | | `s` = 1120. Entry `…1150` (1100–1149) stays; a fetch at 1120 returns the batch that contains it. |
| R4 | run 41 fenced at T with `reserved` = 128; numbers 121–128 never committed | the sweep at T + 1 hour | S3 DELETE of `wal/41/121` to `wal/41/128`; `r/41` and `f/41` go once `w/41/` and `gc/41/` are empty. |
| C1 | run 42 has level-1 files 42/300 and 42/301; `orders`-3 has ranges 1200–1250 in the first and 1250–1280 in the second | compaction | One level-2 file; one entry `…1280` for 1200–1280 pointing at it; entry `…1250` deleted; both inputs queued in `gc/`. |
| C2 | as C1, but the joined range of `logs`-7 reaches 70 MiB | compaction | `logs`-7's range goes to a file of topic `logs` and is never merged again. |

## Capacity

| | 3 brokers | 20 brokers |
|---|---|---|
| `cluster` commits per second | 12 | 80 |
| `cluster` bytes per second (33 partitions of about 235 B: roughly 8 KB per segment) | about 100 KB | about 640 KB |
| `groups` commits per second | 20 to 200, for 100 to 1,000 consumers (about 0.2 per consumer: an offset commit every 5 s; heartbeats are not written) | |

- Limits observed: pulicat sustained 3,840 transactions a second of 50 puts each on the in-memory
  backend with a 5 ms store; a DynamoDB partition key takes 1,000 WCU a second (about 1 MB/s).
- The commit rate is far below what pulicat sustains. The bytes at 20 brokers are about 65% of
  DynamoDB's ceiling, and 49-partition segments would reach about 93%: encode values compactly in
  binary, and measure on real DynamoDB before relying on these numbers.

### Index growth

Every segment adds one entry per partition it carries: at 20 brokers with 33 partitions per
segment, about 2,600 entries a second, or 1.6 billion over Kafka's default 7-day retention
(roughly 160 GB of replica memory). Compaction (K28) bounds it: ranges join as files merge, and
graduate at 64 MiB, which leaves about 2 to 5 million entries at 20 brokers writing 10 MB/s each
(0.2 to 0.5 GB). To be measured.

## Lessons from solace-nisshi

solace-nisshi is a Kafka broker on PostgreSQL, SQLite and S3 storage. Its S3 engine is where this
design differs most:

| nisshi's S3 engine | what it cost | here |
|---|---|---|
| One object per batch per partition | A PUT per produce per partition; tiny objects | One segment per broker flush |
| Offsets reserved before the data is written | Holes after a crash; fetches skip recorded gaps | Offsets assigned at commit (rule 3) |
| One cluster-wide document rewritten by every idempotent produce | One such write at a time for the cluster | Keys per partition and per producer |
| Sequence checks in separate steps from offsets | Races around epoch bumps | Dedup and offsets in one `Submit` |
| Keys by topic name | A recreated topic collides with leftovers | Keys by topic number (rule 2) |
| A LIST to find a batch | Listing on the read path | Entries keyed by end offset; no listing |
| No retention or compaction on S3 | — | Background jobs above |
| Group timers applied on the group's next request | Open bugs with concurrent rebalances | Deadlines in values, checked by every broker serving the group, and conformance tests on rebalances |
