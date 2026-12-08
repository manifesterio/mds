# Kafka on pulicat: design

How the broker keeps its state in pulicat. The decisions behind it are in
[decisions.md](decisions.md) (K1–K10); the order of work is in [plan.md](plan.md).

## Shape

- Brokers are stateless (K3). Each batches produce requests from any partition for up to 250 ms,
  writes them as one segment object to S3, commits the segment in one pulicat `Submit` (K4), then
  acknowledges the producers.
- Brokers call pulicat directly (K5). A cluster has one pulicat deployment with two virtual
  tables, `cluster` and `groups`, each on its own DynamoDB table (K6).
- Metadata spreads partitions across the live brokers by hash, and any broker may commit any
  partition (K7).
- Pulicat offers `Submit` (puts, deletes and checks with conditions), `Get`, `TransactGet`, and two
  new operations (K8): **Append** (add n to a counter key and store a value under the new count,
  inside a `Submit`) and **Scan** (an ordered read of the keys under a prefix).

## Rules the layout follows

1. **One segment, one `Submit`.** Everything a segment commit touches lives in `cluster`.
2. **Key topic data by topic ID, never by name.** A topic recreated under an old name gets a new
   ID, so nothing left from the old topic can collide with it.
3. **Assign offsets at commit, after the segment is durable.** The partition's counter is the high
   watermark, so a reader never sees a hole and never sees an offset whose data is missing.
4. **One kind of writer per key.** Produce writes the offset counter, retention writes the log
   start, a heartbeat writes the member, a Sync writes the assignment. They never conflict.
5. **Deadlines are fields, and correctness never rests on them.** Every takeover is a
   version-checked write, and a dead broker's run is fenced before anything of it is cleaned up.
6. **The segment's own footer lists what is in it.** Pulicat stores only what reads need, to keep
   bytes off the log.

## Keys

Keys are shown readable. Numbers are zero-padded to 20 digits so that byte order is numeric
order, and `7f3a…` stands for a 32-character hex topic ID.

### `cluster`

**Cluster and topics**

| key | fields | example |
|---|---|---|
| `cluster` | cluster_id, format_version, created_ms | `mds-prod-1`, 1, 1764979200000 |
| `topic/name/{name}` | topic_id | `topic/name/orders` → `7f3a…` |
| `topic/id/{topic_id}` | name, partitions, state, configs, created_ms | orders, 12, ACTIVE, `retention.ms=604800000`, 1764979200000 |

Creating a topic is one `Submit`: put the name key if it is absent, and put the ID key. A
partition's counter starts at 0 on its first Append.

**Brokers and runs**

| key | fields | example |
|---|---|---|
| `broker/{node_id}` | run_id, host, port, zone, heartbeat_ms (rewritten every 10 s) | `broker/3` → `01JEX4`, 10.0.4.17, 9092, use1-az2, 1764979260000 |
| `run/{run_id}` (Append counter, +64) | segment numbers reserved by the run | `run/01JEX4` → 64 |
| `run/{run_id}/{upto}` (Append entry) | node_id, ms | `run/01JEX4/64` → 3, 1764979200000 |
| `fence/{run_id}` | fenced_ms, by_node | `fence/01JEX4` → 1764982860000, 5 |
| `pid` (Append counter, +1000) | next producer ID | 48000 |
| `pid/{upto}` (Append entry) | node_id, ms | `pid/48000` → 3, 1764979200000 |

A run is one process lifetime of a broker. Its counter is the exact upper bound of every segment
number it may have uploaded, which is what lets cleanup find orphans without listing S3.

**Segments and partition logs**

| key | fields | example |
|---|---|---|
| `seg/{run_id}/{seq}` | bytes, partitions, created_ms | `seg/01JEX4/17` → 262144, 2, 1764979261000 |
| `log/{topic_id}/{p}` (Append counter, +records) | high watermark | `log/7f3a…/3` → 1250 |
| `log/{topic_id}/{p}/{end_offset}` (Append entry) | segment, byte_start, byte_len, records, max_ts_ms | `log/7f3a…/3/1250` → `01JEX4/17`, 81920, 4096, 50, 1764979261234 |
| `start/{topic_id}/{p}` | log_start_offset | `start/7f3a…/3` → 1000 |

- The segment object is `wal/{run_id}/{seq}` in S3.
- An entry is keyed by its batch's end offset (exclusive), so a fetch at offset X scans from
  `log/{t}/{p}/{X+1}` with a limit of 1 and gets the batch that contains X.
- Earliest offset is `start/`, latest is the counter, and a lookup by timestamp scans the entries'
  `max_ts_ms` (compaction keeps the scan short).

**Producers and jobs**

| key | fields | example |
|---|---|---|
| `prod/{topic_id}/{p}/{producer_id}` | epoch, last 5 batches (first_seq, last_seq, base_offset), last_write_ms | `prod/7f3a…/3/47321` → 0, `(0,49,1150) (50,99,1200)`, 1764979261234 |
| `job/{kind}/{topic_id}/{p}` | node_id, claimed_until_ms | `job/compact/7f3a…/3` → 3, 1764979320000 |

The producer state is what makes the idempotent producer work: a retry of any of the producer's
last 5 batches to the partition is answered with its original offset, and a batch that skips a
sequence number or carries an old epoch is refused. Under KIP-360 an idempotent producer bumps its
own epoch, so the broker tracks the epoch per partition and keeps no per-producer record.

### `groups`

| key | fields | example |
|---|---|---|
| `g/{group}/meta` | state, generation, protocol_type, protocol, leader, rebalance_deadline_ms | `g/payments-svc/meta` → STABLE, 7, consumer, range, `consumer-1-9b2e…`, — |
| `g/{group}/m/{member_id}` | client_id, host, session_ms, rebalance_ms, deadline_ms, protocols | `g/payments-svc/m/consumer-1-9b2e…` → consumer-1, /10.0.9.4, 45000, 300000, 1764979305000, `range:<bytes>` |
| `g/{group}/a/{member_id}` | generation, assignment | `g/payments-svc/a/consumer-1-9b2e…` → 7, `<bytes: orders 0–5>` |
| `g/{group}/s/{instance_id}` | member_id (static membership) | `g/payments-svc/s/pod-a` → `consumer-1-9b2e…` |
| `g/{group}/o/{topic_id}/{p}` | offset, leader_epoch, metadata, commit_ms | `g/payments-svc/o/7f3a…/3` → 1250, -1, "", 1764979265000 |

- A heartbeat rewrites the member key only when its deadline is less than half a session away.
  Any broker serving the group removes an expired member with a version-checked `Delete`.
- A Sync writes assignments in their own keys, so it never conflicts with heartbeats. A group of
  more than about 98 members writes them in several `Submit`s and flips `meta` last.
- An OffsetCommit is one `Submit`: check the version of `meta`, check that the member exists, and
  put up to 98 offsets. A larger commit is split; Kafka answers per partition anyway.
- Offsets of a deleted topic are harmless garbage: a recreated topic has a new ID.

## The segment commit

One `Submit` per segment:

| # | op | why |
|---|---|---|
| 1 | `Put seg/{run}/{seq}` if absent | A retry past pulicat's dedup window (8,192 transactions) cannot apply twice; it also registers the segment for cleanup |
| 2 | `Check fence/{run}` is absent | A fenced run's late commit aborts |
| 3 | `Append log/{t}/{p} +records` | Assigns the batch's offsets; the response returns the new counter |
| 4 | `Put prod/{t}/{p}/{producer}`, version-checked (absent for a producer's first batch) | Dedup and epoch check, atomic with the offsets |
| … | 2 ops for each idempotent partition, 1 for any other | |

- The broker knows each producer state's version from its cache, or reads it with `TransactGet`
  (up to 100 keys) before the `Submit`. Spreading partitions (K7) means one broker usually writes
  a partition, so the cache rarely misses.
- A `Submit` that aborts (duplicate, out of order, fenced) is answered per partition after the
  broker re-reads what it needs.
- A duplicate batch is answered with its original offset, read from the log entry that carries the
  producer and sequence. Only a producer's last 5 batches are answered, as in Kafka; an older
  duplicate gets OUT_OF_ORDER_SEQUENCE_NUMBER.

## Background jobs

Any broker may run them. Each takes its claim with a version-checked `Put` on `job/…` and deletes
in pages of at most 100 keys.

| job | what it does |
|---|---|
| Broker death | When a broker's `heartbeat_ms` is more than 30 s old, put `fence/{run}` for its run |
| Segment cleanup | For each run (scan `run/`) and each number below its counter: with no `seg/` record, the object is an orphan, deleted once the run is fenced or the object is over 1 h old (a broker never commits a segment older than 30 s). With a `seg/` record, the object and the record are deleted once every range in the object's footer is below its partition's `start/` or was replaced by compaction. A fully cleaned run's keys are deleted |
| Retention and DeleteRecords | Advance `start/` with a version check, then delete the `log/` entries below it |
| Compaction | Write one object per partition as a new segment of the broker's own run. In one `Submit`: put its `seg/` record if absent, delete the old entries (version-checked), and put the new entry at the last old entry's key, so the end offset is unchanged |
| Producer expiry | Delete `prod/` keys whose `last_write_ms` is more than a day old, version-checked |
| Topic delete | One `Submit` deletes the name key and sets the topic to DELETING. Pages of deletes then clear `log/`, `start/` and `prod/`, and the ID key goes last |

## Capacity

| | 3 brokers | 20 brokers |
|---|---|---|
| `cluster` commits per second | 12 | 80 |
| `cluster` bytes per second (33 partitions of about 235 B: roughly 8 KB per segment) | about 100 KB | about 640 KB |
| `groups` commits per second | 25 to 250, for 100 to 1,000 consumers (about 0.25 per consumer: an offset commit every 5 s and a persisted heartbeat about every 20 s) | |

- Limits observed: pulicat sustained 3,840 transactions a second of 50 puts each on the in-memory
  backend with a 5 ms store; a DynamoDB partition key takes 1,000 WCU a second (about 1 MB/s).
- The commit rate is far below what pulicat sustains. The bytes at 20 brokers are about 65% of
  DynamoDB's ceiling, and 49-partition segments would reach about 93%: encode values compactly in
  binary, and measure on real DynamoDB before relying on these numbers.

## Lessons from solace-nisshi

solace-nisshi is a Kafka broker on PostgreSQL, SQLite and S3 storage. Its S3 engine is where this
design differs most:

| nisshi's S3 engine | what it cost | here |
|---|---|---|
| One object per batch per partition | A PUT per produce per partition; tiny objects | One segment per broker flush |
| Offsets reserved before the data is written | Holes after a crash; fetches skip recorded gaps | Offsets assigned at commit (rule 3) |
| One cluster-wide document rewritten by every idempotent produce | One such write at a time for the cluster | Keys per partition and per producer |
| Sequence checks in separate steps from offsets | Races around epoch bumps | Dedup and offsets in one `Submit` |
| Keys by topic name | A recreated topic collides with leftovers | Keys by topic ID (rule 2) |
| A LIST to find a batch | Listing on the read path | Entries keyed by end offset; no listing |
| No retention or compaction on S3 | — | Background jobs above |
| Group timers applied on the group's next request | Open bugs with concurrent rebalances | Deadlines in values, checked by every broker serving the group, and conformance tests on rebalances |
