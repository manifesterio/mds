# Kafka on pulicat: design

How the broker keeps its state in pulicat. The decisions behind it are in
[decisions.md](decisions.md) (K1–K100); the order of work is in [plan.md](plan.md).

## Shape

- Brokers are stateless (K3), like app servers: any broker accepts any partition. There is no
  partition ownership and no per-partition routing. Each broker batches produce requests from every
  partition for up to 250 ms, writes them as one small file (a level-0 file, or L0 file) to S3,
  commits the file in one pulicat `Submit` (K4, K48), then acknowledges the producers.
- Brokers call pulicat directly (K5). A cluster has one pulicat deployment with two virtual
  tables, `cluster` and `groups`, each on its own DynamoDB table (K6).
  Pulicat runs as its own role of the `manifester` binary, one server per virtual table, and
  brokers reach it over gRPC on TCP (K19).
- There is zero traffic between availability zones for every client that names its zone. Metadata
  answers, for every partition, one live broker in the zone the client names, and the client
  sticks to it, so every broker receives every partition (K7, K53). A cluster has at least 3
  brokers, one per zone. If the client's zone has no live broker, the broker the client is
  connected to logs an error and answers itself for every partition. A client that names no zone
  is answered one live broker of any zone, the same from every broker, and its data may cross
  zones (K58).
- Pulicat offers `Submit` (puts, deletes and checks with conditions), `Get`, `TransactGet`, and two
  new operations (K8): **Append** (add n to a counter key and store a value under the new count,
  inside a `Submit`; it also moves extra counters and writes version-checked values, D91) and
  **Scan** (an ordered read of the keys under a prefix).
- Background work: one central planner, on the live broker with the highest hash, moves the log
  starts by retention and finds the small files that no partition needs any more. The broker run
  that wrote a file deletes it from S3 (K64, K67). Compaction is not built yet: with it, the planner
  also splits the small files into lane files once, groups them in windows, and seals and indexes
  each lane-window once. A lane holds the topics of one retention class (K80), and the index objects
  of older windows are merged by age (K82). Objects are deleted by recorded name, and S3 is never
  listed (K50 to K52).

## Rules the layout follows

1. **One file, one `Submit`.** Everything a file commit touches lives in `cluster`.
2. **Key topic data by topic number, never by name.** A topic recreated under an old name gets a
   new number and a new ID, so nothing left from the old topic can collide with it.
3. **Assign offsets at commit, after the segment is durable.** The partition's counter is the high
   watermark, so a reader never sees a hole and never sees an offset whose data is missing.
4. **One kind of writer per key, or a version check.** Produce writes the offset counter, and only
   a group's owner writes the group (K32). The planner and any broker that answers DeleteRecords
   write the log start, always with a version check.
   Compaction jobs and retention both change entries, always with a version check and a lease
   epoch.
5. **Deadlines are fields, and correctness never rests on them.** Every takeover is a
   version-checked write, and a dead broker's run is fenced before anything of it is cleaned up.
6. **The file's own footer lists what is in it.** Pulicat stores only what reads need, to keep
   bytes off the log.
7. **Nothing is listed and nothing is deleted by guess.** Every S3 object is deleted by a name
   recorded in pulicat; every multipart upload is aborted by a recorded upload id.

## Keys

Conventions (K20, K21):

- A key is a short tag and `/`-separated components. Numbers are plain decimal; only the entries
  Append creates (`d/17/3/l/00000000000000001250`) and the due time in a `gc/` key carry 20 digits.
  Every prefix a Scan uses ends with `/`.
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
| DeleteTopics v0–6 | look up the number, then `Submit[Delete tn/{name} @v, Delete ti/{id} @v, Delete t/{num} @v, Put td/{num} if absent]` | One `Submit` per topic. One GC delay later, a job clears `d/{num}/`, then deletes `td/{num}` (K22, K70). |
| CreatePartitions v0–3 | `Get t/{num}` (Linearizable), then `Submit[Put t/{num} @v]` | Grows only, otherwise INVALID_PARTITIONS (K12). |
| AlterConfigs v0–2, IncrementalAlterConfigs v0–1 | `Get t/{num}` (Linearizable), then `Submit[Put t/{num} @v]`; on a version mismatch, read again, reapply and retry | One `Submit` per resource. Broker resources make no call (K17). |
| DescribeConfigs v0–4 | `Get t/{num}` | Defaults filled in. |
| Metadata for all topics | `Scan t/`, in pages of up to 1,000 keys or 1 MiB | Each page is read at one position. |
| Lookups by name (Metadata, Produce, Fetch v4–12, ListOffsets, DeleteRecords) or by ID (Fetch v13+, DeleteTopics v6) | `Get tn/{name}` or `Get ti/{id}`, then `Get t/{num}` | Linearizable, with no cache (K55). E15 adds a 2 s cache for Produce, whose commit checks that the topic exists; Fetch by ID uses the same cache, and Fetch by name reads the catalog once per request (K55 as amended). |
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
Retention deletes nothing here; the topic delete job deletes `td/{num}`.

**Brokers, runs and producer IDs**

| key | fields | example |
|---|---|---|
| `b/{node_id}` | run, host, port, rack, heartbeat_ms | `b/3` → 42, 10.0.4.17, 9092, use1-az2, 1764979260000 |
| `runs` | the last run number given out (a 20-digit counter, written with `@v`) | `runs` → `00000000000000000042` |
| `r/{run}` | node_id, host, port, started_ms, reserved, collected, swept_ms | `r/42` → 3, 10.0.4.17, 9092, 1764979200000, 128, 17, — |
| `f/{run}` | fenced_ms, by_node; kept for ever (K68) | `f/41` → 1764979205000, 3 |
| `pid` | the next producer ID not given out (a 20-digit counter, written with `@v`) | `pid` → `00000000000000048000` |

- A run is one process lifetime of a broker. `reserved` bounds the segment numbers the run may
  have uploaded. A fenced run cannot reserve more, so cleanup knows every object a run may have
  written without listing S3. `collected` is the highest segment number whose object and `w/` record
  are deleted, held below the first file whose commit ended with no definite answer (K67).
  `swept_ms` is when the objects that a fenced run never committed were deleted (K68).
- A broker heartbeats every 2 s and is dead when its record has not changed for 9 s of the reader's
  own monotonic clock (K23).
- `topics`, `runs` and `pid` are plain counters written with `@v`. Append is used only for
  partition logs.

| event or request | calls on `cluster` | atomicity and consistency |
|---|---|---|
| Broker start | `TransactGet[b/{id}, runs]` (Linearizable). If `b/{id}` holds another run with a fresh heartbeat, wait until it is 9 s old (K24), reading again every 500 ms; a record that has not changed for 9 s of the waiting broker's own clock also counts as dead, so a heartbeat stamped in the future cannot block a start, and a run of the same process that stopped serving is fenced at once. Then `Submit[Put runs = N @v, Put r/{N} if absent, Put b/{id} @v (or if absent), Put f/{old run} if absent]` | Registering and fencing the previous run are one `Submit`. |
| Heartbeat, every 2 s | `Submit[Put b/{id} @v]` | On a version mismatch, read `b/{id}` again (Linearizable): an earlier heartbeat whose answer was lost may have moved the version. If it still names this run, take that version and try again. If it is gone or names another run, the run was fenced or its node ID taken: it stops serving and the process starts a new run. The run also stops serving when no heartbeat has succeeded for 9 s (K56). |
| Reserving 64 segment numbers | `Submit[Put r/{N} with reserved + 64 @v, Check f/{N} absent]` | A fenced run cannot reserve. |
| A broker record unchanged for 9 s, seen by any broker | `Submit[Put f/{run} if absent, Delete b/{id} @v]` | Idempotent: the losers abort harmlessly, so it needs no job claim. |
| Clean shutdown | `Submit[Delete b/{id} @v, Put f/{N} if absent]` | Metadata drops the broker at once, and a restart does not wait. |
| Metadata v0–12, DescribeCluster v0–1, FindCoordinator v0–6 | `Scan b/` (Stale), cached and read again every 2 s; brokers whose record has not changed for 9 s are left out. Metadata answers each client, for every partition, one live broker of the client's zone (`b/` holds the rack) and never a broker of another zone (K53). The client's zone is the `mds_az` item of its `client.id` (K54); a client that names none is answered a live broker of any zone (K58). | |
| InitProducerId v0–5 with a null `transactional_id` | From the broker's block of 1,000. When the block is used up: `Get pid` (Linearizable), then `Submit[Put pid = n + 1000 @v]`. Epoch 0, as in Kafka 3.9.1. | On a version mismatch, read again and retry (K25). |
| InitProducerId v0–5 with a `transactional_id` | No call: TRANSACTIONAL_ID_AUTHORIZATION_FAILED (K11). | |

| # | state before | event | result |
|---|---|---|---|
| B1 | no `b/3`, `runs` = 41 | broker 3 starts | Registered as run 42. |
| B2 | `b/3` holds run 41, heartbeat 20 s old | broker 3 restarts | Run 43 registered and `f/41` put in one `Submit`; run 41's late commits abort. |
| B3 | `b/3` holds run 41, heartbeat 1 s old | a second process with node ID 3 starts | No `Submit` yet: it waits until the heartbeat is 9 s old, then fences run 41 and registers. |
| B4 | run 42's record has not changed for 9 s | brokers 5 and 7 both notice | One commits `f/42` and deletes `b/3`; the other aborts with KeyExists, harmlessly. |
| B5 | after B4, run 42 wakes from a pause | its heartbeat | Aborts. Run 42 stops serving and the process starts a new run. |
| B6 | run 42 has `reserved` = 128 and is fenced | it tries to reserve more | Aborts at the fence check. The sweep looks at no number above 128. |
| P1 | the broker's block is used up, `pid` = 48000 | InitProducerId | `pid` = 49000. Answers producer 48000, epoch 0. |

Hot keys: none. Each `b/{id}` has one writer, and the counters conflict only when brokers start or
take blocks at the same moment. Every value here is under 100 bytes. Retention deletes nothing
here; cleanup deletes `r/{N}` once every segment of a fenced run is gone. `f/{N}` stays for ever, at
about 30 bytes per broker start, because it is what refuses a commit of a run that wakes from a long
pause (K68).

**Files and partition logs**

| key | fields | example |
|---|---|---|
| `i` | the ingest sequence: the last file record number (an Append counter, gapless) | `i` → `00000000000000009001` |
| `i/{seq}` | the file record (the Append's entry): file name, the slices that count, each (topic, partition, byte start, byte length, record count), and created_ms, the time of the commit (K66); a partition may have several slices (K60). The trim deletes the record (K65) | `i/9001` → `wal/42/17`, `(17, 0, 0, 20480, 50) (17, 1, 20480, 12288, 30) …`, 1764979261000 |
| `w/{run}/{seq}` | bytes, created_ms, dead_ms, refused (batches of the footer not stored): a level-0 file, for cleanup and for rebuilding producer state; it stays until the file's object is deleted (K67) | `w/42/17` → 262144, 1764979261000, —, — |
| `d/{t}/{p}/l` | the high watermark (an Append counter, moved by the file's `also`) | `d/17/3/l` → `00000000000000001250` |
| `d/{t}/{p}/l/{end}` | an entry written by a split: lane file, byte_start, byte_len, base offset, count, max_ts_ms (K87), and for a level-0 file left in place its lane and window and a mark that its bytes carry no offsets (K93); or, after sealing, an index record for a window, an hour or a day: index object, the position and length of the partition's block, base offset, bytes, max_ts_ms, and for an hour its windows and for a day its hours (K88, K90, K92) | `d/17/3/l/00000000000001200000` → `ln/bf9/5907/812/0`, 14680064, 12582912, 1188000, 12000, 1764979261234 |
| `d/{t}/{p}/s` | log_start_offset (missing means 0) | `d/17/3/s` → 1000 |
| `po/{pid}` | the run that owns the producer, and the runs that owned it before, from the first one replaced within the producer history on, each with when it stopped (K59) | `po/48000` → 42 |
| `pt/{run}` | changed each time another broker takes a producer from this run | `pt/42` → 1764979261234 |
| `pl/wm` | the complete-sequence watermark: every file record up to it is split | `pl/wm` → `00000000000000008700` |
| `pl/w` | the window of the last file the watermark passed, written with it (K105) | `pl/w` → `00000000000005883264` |
| `la/{t}/{p}` | the partition's lane, whose name holds its retention class (K85) and rate class, the rate that decided it, the lane before, and the first file record the lane applies to (K101) | `la/17/3` → bf9, 4800000, bs2, 8701 |
| `jobs` | the last job number given out (a 20-digit counter, written with `@v`, K103) | `jobs` → `00000000000000000812` |
| `jb/{job}` | kind (split, closeout, seal; the hour and day merges come with E22), input names, lease node and epoch, lease_ms, state (reserved, written, done, or abandoned once it is replaced, K103), for a split the windows its files may not fall below or pass (K105), reserved output names and multipart upload ids, the level-0 files a split could not read with the attempts so far (K93), and whether a closeout or a seal is failing (K103) | `jb/812` → split, `i/8701–8900`, node 3, epoch 0, …, written, `ln/bf3/5907/812/0` |
| `lw/{lane}/{window}` | state (open, merged after a slow lane's closeout, sealing or sealed, K104), its job, the lane files with their bytes until it is sealed, the index object, its size and the number of partitions in its directory once sealed (the lane step frees a lane-window only when the directory it reads has that many), and how many of its objects are queued to be deleted | `lw/bf3/5907` → sealed, `ix/bf3/5907/830`, 54321 |
| `lo/{window}/{lane}` | a lane-window that is not sealed yet; the window has 20 digits, so a scan gives the oldest first; the value is empty (K104) | `lo/00000000000005883264/bf3` |
| `lh/{lane}/{hour}`, `ld/{lane}/{day}` | state (merging or merged), its job and the merged index object; the `lw/` or `lh/` records it merged are deleted (K90) | `lh/bf9/492` → merged, `ih/bf9/492/815` |
| `gc/{run}/{due}/{seq}` | the queue of a run's level-0 files that are dead, or that the run put and will not commit: each object is deleted once `due` has passed (20 digits, so oldest first). The value is empty (K67) | `gc/42/00000001764979861000/17` |
| `gc/{due}/{object}` | with compaction, the S3 name of a dead or abandoned lane file or index object; the value is its upload id if it is a multipart upload, and empty otherwise (due is 20 digits, so oldest first, and before every run's queue, K103) | `gc/00000001764979861000/ln/bf3/5907/812/0` |

New keys of E19, by the style of K20: `i`, `i/{seq}`, `pl/wm`, `pl/w`, `la/`, `jobs`, `jb/`, `lw/`, `lo/`, `lh/`, `ld/` and `gc/{due}/…`
(beside `gc/{run}/{due}/{seq}`, which stays the queue of level-0 files, K67); `cp/` goes. S3 keys,
each under the cluster's id so that two clusters can share a bucket: `wal/{run}/{seq}` (a
level-0 file), `ln/{lane}/{window}/{job}/{k}` (a lane file, named by its job, K103), and the index objects `ix/{lane}/{window}/{job}`,
`ih/{lane}/{hour}/{job}` and `id/{lane}/{day}/{job}` of a window, an hour and a day (K89).

A lane's name is its retention class (`a`, `b`, `c`, `n` or `k`), `f` or `s` for fast or slow, and
its number (K85, K96). A topic's class is not stored: the planner reads it from `t/{num}`. A partition with
no `la/` record yet is slow, in its topic's class, in the lane its hash gives. The planner writes
that record with the first split that holds the partition: fast at once when that slice is 1 MiB
or more. After that a partition changes between fast and slow only at a window's start, by its
bytes in the window that just closed, and becomes slow again only under half the bound (K101).

- Every level-0 file holds one or more slices of every partition (K60). Its bytes carry no offsets: Fetch writes
  each batch's base offset into the batch header, which the CRC does not cover. Offsets come only
  from the Append (rule 3).
- At commit, one Append adds the file's count to each partition's counter `d/{t}/{p}/l` (`also`) and
  writes one file record at `i/{new counter}`. No entry row is written per partition. No other op
  in the same `Submit` may touch a key under `i/`, under any `d/{t}/{p}/l/`, or a `put_if` key.
- A split writes an entry per range, keyed by its end offset (exclusive), with the base offset in
  its value (K87). A range is one partition's batches from one split, at most 16 MiB: a larger
  slice is cut on a batch boundary into several ranges (K88). The split writes each batch's base
  offset into its header, so a lane file's batches carry their offsets.
- A lane file is its ranges, a prost footer that lists them, the footer's length and the format
  byte. An index object is one block of ranges for each partition, a directory of the blocks, its
  length and the format byte (K88).
- A fetch of old data reads a part of an index object and then a range, and keeps both in a cache
  of its own, apart from the cache of level-0 files, so a replay evicts nothing that tailing
  consumers read (K94). Fetch does not read ahead (K95). A seal replaces a partition's entries of one window with one window record at the window's
  last entry key (K52).
- Producer state makes the idempotent producer work, and lives in the memory of the broker that owns
  the producer (K59). A retry of any of the producer's last 5 batches to the partition is answered
  with its original offset; a batch that skips a sequence number or carries an old epoch is refused.
  Under KIP-360 an idempotent producer bumps its own epoch, so the epoch is tracked per partition.
- A broker that receives a batch of a producer owned by another run takes the producer, then
  rebuilds its state from the footers of the files the earlier owners committed, in the order of the
  log, from the first file within the producer history on (`MDS_PRODUCER_HISTORY_MS`, 5 minutes by
  default, K74). It reads no file up to `collected` of `r/{run}`: each is older than that history.

| request | calls on `cluster` | consistency |
|---|---|---|
| Fetch v0–17 | The file records in memory first. `TransactGet[i, d/{t}/{p}/l, d/{t}/{p}/s]` (the poll) gives the bounds and the record they were read at (K63). Only when memory does not hold X, `Scan d/{t}/{p}/l/ From(d/{t}/{p}/l/{X+1})`: an entry or window record found that contains X is read through (a window record by one GET of its whole index object, which the cache of old data keeps, and then the range of the lane file, K94); none, or one whose base is past X (a later split committed first), means X is in data not yet split, and the `i/` records are read again from the watermark (K49). When no record holds X, the bounds are read again, Linearizable: X below the start answers OFFSET_OUT_OF_RANGE (K65). A stretch that cannot be read after batches were read ends the answer with those batches (K42 as amended). | Stale (K27): the broker caches each partition's high watermark, recent entries and the `i/` records of data not yet split, and refreshes them with one poll per partition, shared by every fetch waiting on it. Topics named by ID come from the 2 s cache Produce uses; topics named by name are read Linearizable, once per request (K55 as amended). |
| A broker follows the ingest sequence | `Scan i/ From(i/{last seen + 1})`, Stale, kept in memory until the record is trimmed. A record past the next number says that those between were trimmed, and every pass of the background jobs reads the first record left (K65). A restarted broker starts at the first record that exists. With compaction, a record is kept until the planner's watermark passes it, and a restart reads `Get pl/wm`, then `Scan i/ From(i/{wm + 1})`. | Stale; the first record left is read Linearizable. |
| ListOffsets v0–9 | EARLIEST is `s`, LATEST is `l`. A timestamp T scans entries from `s` for the first with max_ts_ms ≥ T (a window record gives the index object to read), then reads that range from S3 for the exact offset. When the file it is about to read was trimmed meanwhile, the search goes on from the new start (K65). | Linearizable: clients list offsets right after producing. |
| DeleteRecords v0–2 | `TransactGet[i, d/{t}/{p}/l, d/{t}/{p}/s]` (Linearizable). For the starts short of the offset asked, up to 50 a `Submit`: `Submit[Check t/{t} exists, Put d/{t}/{p}/s = o @v (or if absent)]`. Then the read again, for at most 5 rounds (K71). | Answers the start that the last read found. Offset -1 means the end, and an offset below the start writes nothing. After 5 rounds the answer is KAFKA_STORAGE_ERROR, which clients retry; the other codes are in [compatibility.md](compatibility.md). The trim deletes the file records that no partition needs any more. |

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
| A group's first request on a new owner | `Get gn/{name}`, `Get ge/{n}`, `Submit[Put ge/{n} = {self} @v]`, then `Get g/{n}` and `Scan gm/{n}/` (all Linearizable), then deletes of member keys of other generations | The fence is written before the group is read, so the new owner holds what the table holds. The write changes `ge/{n}`'s version, so every later `Submit` of the previous owner aborts at its first op. Members keep their generation and get a fresh session. |
| JoinGroup v0–9, Heartbeat v0–4, LeaveGroup v0–5 | none: in memory | |
| SyncGroup v0–5 from the leader | `Submit[Check ge/{n} @f, Put g/{n} with generation G, Put gm/{n}/{G}/{member} for each member]`, then the member keys of every other generation deleted in pages | One `Submit` while it fits 99 ops and about 300 KiB. A larger group writes its members in pages, each starting with `Check ge/{n} @f`, and `g/{n}` last, which makes the generation visible. What a replaced owner left under `gm/{n}/` is cleared by the next load. |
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

One `Submit` per level-0 file (K4, K48):

| op | why |
|---|---|
| `Put w/{run}/{seq}` if absent | A retry past pulicat's dedup window (8,192 log positions) cannot apply twice while the record is there (issue #61 is the case where it is gone); it also registers the file for cleanup. |
| `Check f/{run}` absent | A fenced run's late commit aborts. |
| `Check t/{num}` exists, once per topic in the file | A broker with a stale cache cannot write data for a deleted topic (K22). |
| `Check pt/{run}` unchanged | A commit aborts once another broker has taken one of this run's producers (K59). |
| `Append i` +1, value = the file record, `also` = `d/{t}/{p}/l` +count for every partition in the file, `put_if` = `po/{pid}` absent for each producer not seen before | One op assigns the file's place in the ingest sequence and every partition's offsets, and claims new producers. The response returns the new counter of `i` and of every partition. |

- A `Submit` holds 4 + topics ops, so a file holds at most 96 topics. It also holds at most 2,000
  batches, which keeps the file record under its 64 KiB value and the commit, with its claims and
  counters, under pulicat's 350 KiB entry. The broker ends a file before the batch that would pass
  either, and writes the rest in a second file (K40).

| the `Submit` aborts at | the broker |
|---|---|
| `Check f/{run}` | stops the run and answers NOT_LEADER_OR_FOLLOWER (Kafka's own error name) |
| `Check t/{num}` | answers UNKNOWN_TOPIC_OR_PARTITION for that topic and commits the rest again |
| `Check pt/{run}` | reads `pt/{run}` and then `po/` of the file's producers, answers NOT_LEADER_OR_FOLLOWER for the batches of those it lost, and commits the rest again (K59, K60) |
| a `put_if` claim (the producer is owned already) | takes the producer, rebuilds its state, checks its batches and commits again |
| `Put w/{run}/{seq}`, after an attempt whose outcome was unknown | the file is committed, at offsets the broker does not know: it answers REQUEST_TIMED_OUT, and the retry of an idempotent producer answers DUPLICATE_SEQUENCE_NUMBER, a success without an offset (K59) |

A commit whose outcome is unknown is sent again until the answer is definite, and no later file
commits before it (K59).

`Put w/{run}/{seq}` is the first op, so a file that was committed is never committed again, even by a
new `Submit` that changed the rest. This holds until the file is collected and its `w/` record
deleted: see the known limits (issue #61). Files are put to S3 side by side, up to 4, and commit one at a
time in the order they were filled (K61). A file S3 does not take for 10 s is given up: its batches
answer KAFKA_STORAGE_ERROR. S3 may hold such a file all the same, and it holds a file of which no
batch is to be stored. So before the run commits the next file, it queues that one in
`gc/{run}/{due}/{seq}`, due after the orphan sweep delay (K67).

| # | state before | event | result |
|---|---|---|---|
| S1 | `i` = 9000, `d/17/3/l` = 1200; run 42 owns producer 48000 | file 42/17 carries 50 records of `orders`-3 from producer 48000, seq 50–99, and records of other partitions | Committed: `i` = 9001, counter 1250, so base 1200. Record `i/9001`; run 42 remembers `(50, 99)` at 1200 in memory. No entry row for `orders`-3. |
| S2 | as S1 | broker 5 commits 30 records of `orders`-3 at the same moment | Both commit: each takes its own `i` number. One range ends at 1250, the other at 1280. |
| S3 | after S1, run 42 died before it answered | the producer retries seq 50–99 through broker 7 (run 45) | Run 45 takes producer 48000 (`po/48000` → 45, `pt/42` changed), reads the footer of 42/17 and finds the batch. A duplicate: it answers DUPLICATE_SEQUENCE_NUMBER, which clients count as success without an offset; nothing is stored. |
| S4 | last_seq 99 | seq 150 arrives | OUT_OF_ORDER_SEQUENCE_NUMBER; no `Submit`. |
| S5 | run 42 stalls with a file that holds seq 100–149 of producer 48000, not yet committed | the producer retries through run 45, which takes it and commits the batch; then run 42 wakes | Run 42's commit aborts at `Check pt/42`. It answers NOT_LEADER_OR_FOLLOWER for producer 48000, forgets it, and commits the rest of the file. |
| F1 | high watermark 1280, not yet split | Fetch at 1210 | No entry found. The `i/` records in the broker's memory give file 42/17, byte range of `orders`-3 at base 1200 (`i` = 9001 was read with the counter 1250, and record 9001 holds 50 records of the partition): returns from the batch that contains 1210, with base offsets written in. |
| F2 | start 1000, high watermark 1280 | Fetch at 900 or 1300 | OFFSET_OUT_OF_RANGE. |
| F3 | after the split of file 42/17 | Fetch at 1210 | Entry `…1250` points at a lane file range: read through it. |

Sizes: a file record is about 20 bytes per partition (about 6 KB at 288 partitions), a `w/` record
about 20, a `po/` record about 10. Hot keys: `i` and every `d/{t}/{p}/l` are written by every commit,
but Append never conflicts, so they never abort a commit. `pt/{run}` changes only when a producer
moves, and aborts one commit of the run it left. The trim deletes a file record once no partition
needs it or an older one (K65), and a `w/` record goes once its object is gone (K67). A run deletes
the `po/` record of a producer it has not used for a day (`producer.id.expiration.ms`) when it next
commits a file, and the others go with the run (K69), as `pt/{run}` does. `l` and `s` go only with
their topic. With compaction, retention also deletes entries and window records whose end is at or
below `s`.

## Background jobs

Each broker run has one loop that makes a pass every 5 minutes (`MDS_RETENTION_INTERVAL_MS`), the
first one interval after its start. A pass does these steps in order (K73):

1. Retention and the trim, on the planner only.
2. Every broker drops the trimmed file records from memory.
3. Topic deletes, for the deleted topics this broker owns.
4. Garbage collection of the run's own files. Then, for each fenced run this broker owns, garbage
   collection of its files, its orphan sweep and its cleanup.

The loop keeps nothing between two passes: each step reads what is left to do. A step that fails is
logged, the next step runs, and the next pass makes up for it. The group jobs keep an interval of
their own (K35).

The planner is the live broker with the highest hash("planner", node_id) (K64). Topic deletes, the
files and the cleanup of a fenced run, and the group jobs belong to their rendezvous owner (K30).
Two owners during a membership change are harmless: a write is version-checked, or a second one
changes nothing.

The jobs marked "with compaction" are not built yet. The planner will place them too (K51), and the
workers are the brokers. The planner gives each job a lease with an epoch, and reassigns a job whose
lease expires. A late commit of an old epoch aborts at its check. The planner and workers keep no
state of their own: what a job needs is in `jb/`.

| job | who | what it does | calls |
|---|---|---|---|
| Plan (with compaction) | the planner | Every second, reads the watermark, the `i/` records after it and the jobs; reads each topic's retention class, measures each partition's rate and sets `la/`; chooses the next split, merge, seal, retention or GC job; reassigns expired leases; finishes the done splits in the order of the ingest sequence (K104). | `Get pl/wm`; `Scan i/`; `Scan jb/`; `Submit[Put jobs @v, Put jb/{job} if absent, Put la/… @v]`; the `la/` records of new partitions in `Submit`s before it (K101), and `Check pl/wm @v` beside the job (K104); for a done split `Submit[Check jb/{job} @v, Put lw/{lane}/{window} @v …]` and `Submit[Check jb/{job} @v, Put gc/{run}/{due}/{seq} …]` as often as they need, the lane-windows first, then `Submit[Put pl/wm @v, Put pl/w, Delete jb/{job} @v]` with what is left of both; on a cluster with nothing left to split, when its clock is a window past `pl/w`, `Submit[Put pl/wm @v, Check jobs @v, Put pl/w @v]` (K105) |
| Split (with compaction, K50) | a worker | For a consecutive range of the ingest sequence (every 4 s, 4 GiB or 1,024 files): GET each level-0 file once, regroup by partition, write one lane file per lane per window it touches (multipart, 64 MiB parts, out of order). A level-0 file that cannot be read in three attempts is left in place: its slices get entries that point at the file itself, and the watermark moves on (K93). | Reserve the output names in `jb/{job}` first. Then several `Submit`s of `Put d/{t}/{p}/l/{end}` (more than 100 ops, so entries first, each starting with `Check jb/{job}` at its epoch); the last marks the job done. The planner then advances `pl/wm`, marks the level-0 files dead (`Put gc/{run}/{due}/{seq}`; their `w/` records are not written again, K102) and deletes the job, in the order of the ingest sequence (K104). |
| Closeout of a slow lane (with compaction, K91) | a worker | When a slow lane's window has closed and its data is all split: read the lane-window's files, up to 128, and write one file with each partition's ranges joined up to 16 MiB, or several files over 2 GiB. It is the only merge, and the lane-window is sealed after it. | Reserve outputs in `jb/`; GETs; PUT; `Submit`s of `Put` entries `@v` and `Delete` joined entries `@v`; the last marks the inputs dead into `gc/` and deletes the job. |
| Seal and index (with compaction, K52) | the planner | A lane-window whose window has closed, whose level-0 data is all split, and with no merge pending or running: write the index object, then swap the rows. | `Submit[Put lw/{lane}/{window} sealing @v, Put jb/{job}]` with the reserved name; PUT `ix/{lane}/{window}/{job}`; `Submit[Put jb/{job} written]`; per partition, `Put` the window record over its last entry `@v`, then `Delete` the other entries of the window newest first, in `Submit`s of up to 100; `Submit[Put lw/{lane}/{window} sealed, Delete jb/{job}]` (K89). |
| Index merge (with compaction, K82, K90) | the planner | A lane's hour whose windows are all sealed, or its day whose hours are all merged: write one index object from theirs, then swap the rows. No lane file is read. | `Submit[Put lh/{lane}/{hour} merging if absent, Put jb/{job}]`; GET the index objects; PUT `ih/{lane}/{hour}/{job}`; `Submit[Put jb/{job} written]`; per partition one `Submit` part: `Put` the hour record over its last window record `@v`, `Delete` the others `@v`; `Submit[Put lh/… merged, Delete the lw/ records, Put gc/{due}/ix/… for each, Delete jb/{job}]`. A day merge is the same over `lh/` and `ld/`. |
| Retention (K31, K64, K66) | the planner | Per partition, move `s` past the slices, from the oldest, that were committed longer than `retention.ms` ago, and then past those that `retention.bytes` lets go, counted in the file records it holds in memory. Skip a topic whose `cleanup.policy` does not hold `delete` (K72). A start that another broker moved meanwhile waits for the next pass. | `Get i`; `Scan t/`; `TransactGet[i, d/{t}/{p}/l, d/{t}/{p}/s]`, 49 partitions a call, all Linearizable; `Submit[Check t/{t} exists, Put d/{t}/{p}/s @v]` for up to 50 partitions |
| Trim, right after retention (K65) | the planner | Queue the files of the oldest file records, up to the first record that a partition still needs, and delete those records. A slice of a deleted topic counts as dead. The delete of the record is the claim, so a file is queued once. | `Scan i/`; `Submit[Put gc/{run}/{due}/{seq}, Delete i/{seq} if it exists]` for up to 50 files |
| Garbage collection (K67) | the run that wrote the file; for a fenced run, its rendezvous owner | Delete each object whose `gc/` entry is due, 10 minutes after the trim, 8 at a time. The first DELETE that fails stops the queue until the next pass. | `Scan gc/{run}/` up to now; S3 DELETE by name; `Submit[Delete gc/{run}/{due}/{seq}, Delete w/{run}/{seq}, Put r/{run} with collected @v]` for up to 49 files |
| Retention over windows (with compaction, K52, K92) | the planner | Per partition, move `s` past the expired windows (by `retention.ms`, or by `retention.bytes` summed over the rows' bytes) and delete the rows below `s`. A window expires when its end is older than the retention. Inside an hour record it steps by the window, inside a day record by the hour, from the record alone. | `Scan d/{t}/{p}/l/` from the oldest row; `Submit[Check t/{t} exists, Put d/{t}/{p}/s @v]` for up to 50 partitions; pages of `Delete … @v` |
| Lane step, right after retention (with compaction, K92) | the planner | For every lane record: a period is free when every partition in it has its log start past it, or its topic is gone. Queue the period's files, and the index object with its last period. A period that is still held does not stop the step. | `Scan lw/`, `lh/`, `ld/`; the directories of the index objects, kept in memory; `Submit[Put gc/{due}/{object} for up to 100 files, Put the lane record @v]` |
| Garbage collection of lane files and index objects (with compaction, K51) | the planner | Delete each object whose `gc/{due}/{object}` entry is due (10 minutes after it died, or 15 minutes after a reservation that never committed). Abort a recorded multipart upload by its id. | `Scan gc/` up to now; S3 DELETE by name, or abort by upload id; `Submit[Delete gc/… ]` |
| Orphan sweep and cleanup (K29, K68) | the fenced run's rendezvous owner, 1 hour after `fenced_ms` | Once per run, delete every reserved number above `collected` with no `w/` record (S3 DELETE of a missing object is harmless), then write `swept_ms`. When `w/{run}/` and `gc/{run}/` are empty, delete the `po/` records of the producers the run still owns, then the run's keys. `f/{run}` stays for ever. | `TransactGet w/{run}/{seq}` in hundreds; S3 DELETE; `Submit[Put r/{run} @v]`; `Scan po/`; `Submit[Delete po/{pid} @v]` for up to 100 producers; `Submit[Delete r/{run}, Delete pt/{run}]` |
| Topic delete (K22, K70) | the topic's rendezvous owner, 10 minutes after the delete | Clear `d/{num}/`, then `td/{num}`. The topic's bytes go with their files, through the trim; with compaction, clear `la/{num}/` too, and the topic's partitions have then let go of every window (K80). | `Scan td/`; `Scan d/{num}/` in pages; `Delete` up to 100 keys per `Submit` |
| Group retention, every 10 min (K35) | the group's owner | Applies the group retention rules through each group's task, loading a group it does not hold and dropping it again when it is at rest; an Empty group with no offsets left is then deleted as by DeleteGroups. | `Scan g/`; `Scan go/{n}/`; `Submit[Check ge/{n} @v, Delete go/… @v for up to 98 keys]` |
| Group delete (K33) | the owner of `gd/{num}` | Clear `gm/{num}/` and `go/{num}/`, then `gd/{num}`. | `Scan` in pages; `Delete` up to 100 keys per `Submit` |

- There are no liveness lookups. The trim queues a file in the `Submit` that deletes its record, and
  a compaction job's commit marks its inputs dead.
- A file is never read after its `gc/` entry is due: the 10-minute read grace (the GC delay,
  `MDS_GC_DELAY_MS`) outlasts the brokers' caches and any running fetch. Restoring a pulicat
  snapshot older than this delay would point at deleted files.
- A broker refuses to start when its GC delay or its orphan sweep delay
  (`MDS_ORPHAN_SWEEP_DELAY_MS`) is below the producer history, because a rebuild reads the footers
  of files that old (K74).
- S3 is never listed. Every object is deleted by its recorded name, and every multipart upload is
  aborted by its recorded upload id.
- Compaction uses at most 25% of each broker's NIC in each direction, and gives way to produce and
  fetch (K46). Its copy throttle is at least the ingest rate.
- A level-0 file that a split cannot read stays in S3 with its `w/` record until a person removes
  it; the broker counts such files (K93).
- A split that dies after it started its multipart uploads and before it wrote their ids into
  its job leaves uploads that no record names. They hold no part. A rule of the bucket that ends
  incomplete uploads removes them; the broker cannot, because it never lists.
- A topic may change its retention class (K86). Its new data goes to the new lane at the next
  split, and the windows written before stay in their files. A longer retention holds those files,
  with the other partitions' dead bytes, for the new retention, and a change to never expire holds
  them for ever, because no job rewrites a sealed window yet (K84).
- A broker answers backpressure at the socket: it stops reading from client sockets once its
  unflushed bytes or files pass a limit set from its memory.
- The loop gives way to produce and fetch (K46, K73). Before each batch, which is one `Submit` or
  one group of at most 8 DELETEs, it waits until the requests held and the fetched records held are
  both below their limits at the same time. A batch under way goes on when a limit is reached, and
  reads do not wait. The loop makes one call to pulicat at a time, in the 48 slots of client calls
  (K75).

Designed and not built, after E19 (K81, K97, K98): the rewrite of one partition. It reads a
partition's sealed ranges, writes them again into partition files `lp/{t}/{p}/{job}/{n}` with an
index object `ip/{t}/{p}/{job}`, and puts each row's new pointer over the same key. Its rows are
`d/{t}/{p}/c` (the offset cleaned up to) and `d/{t}/{p}/f/{job}` (its files). With the dedup filter
it is log compaction as Kafka 3.9.1's cleaner does it; with no filter it frees lane files that are
mostly dead or joins small ranges. A pass that would read more than 128 GiB
(`MDS_DEDUP_MAX_BYTES`) is not started.

Known limits of what is built:

- One partition with long or infinite retention keeps every later file in S3 until compaction is
  built. So does a topic that is only compacted, from its first record (K65).
- A broker holds every file record in memory until the record is trimmed.
- A PUT that reaches S3 after its run was swept leaves an object that nothing deletes.
- A run holds `collected` below a file whose commit ended with no definite answer, for the rest of
  its life. The sweep after its fence then sends a DELETE for every later file number that has no
  `w/` record, also for objects that are deleted already.
- A commit can apply a second time. When pulicat gives no answer, the run sends the commit again. An
  earlier copy can still apply after the file was trimmed and collected, and then no `w/` record is
  left to refuse it. The log gains offsets whose object is gone. A fetch of them answers
  KAFKA_STORAGE_ERROR every time, or gets the deleted records again from the broker that wrote the
  file and still has it in memory. It is unlikely, because pulicat or the network has to hold that
  copy for longer than the GC delay while the run's heartbeats go on. Once the run is fenced,
  `f/{run}` refuses the copy. Here correctness rests on a delay, against layout rule 5. Not fixed
  (issue #61).
- Slow clients of the planner can stop retention, the trim and with them the deletes from S3 in the
  whole cluster. Connections that announce requests of 100 MiB and send a byte every 9 s fill the
  planner's produce gate, and the loop waits for the gates with no limit. The planner's heartbeats go
  on, so no other broker takes over. The jobs catch up once those clients leave. It is unlikely,
  because a client has to announce requests that large and then send them that slowly. Not fixed
  (issue #10).

| # | state before | event | result |
|---|---|---|---|
| R1 | `orders`-3 (7-day retention): `s` = 1000; slices that end at 1100 (committed 8 days ago) and at 1500 (6 days ago) | retention pass | `s` = 1100. The first slice's file is queued in `gc/` and its record deleted once no partition needs that record or an older one. |
| R2 | level-0 files 42/17 to 42/40 trimmed | the first pass of run 42 at least 10 minutes later | Run 42 deletes the 24 objects by name, 8 at a time, then their `gc/` and `w/` keys, and sets `collected` = 40 in `r/42`. |
| R3 | DeleteRecords `orders`-3 to 1120 | | `s` = 1120. The record that holds 1100–1149 stays; a fetch at 1120 returns the batch that contains it. |
| R4 | run 41 fenced at T with `reserved` = 128; numbers 121–128 never committed | the sweep at T + 1 hour | S3 DELETE of `wal/41/121` to `wal/41/128`; `r/41` and `pt/41` go once `w/41/` and `gc/41/` are empty; `f/41` stays. |
| R5 | a worker crashed after reserving `ln/bf3/…/7` and starting its multipart upload | 15 minutes after the reservation | GC aborts the upload by its recorded id and deletes `ln/bf3/…/7` by name. |
| C1 | `i` = 8900, watermark 8700; `orders`-3 is fast at 3 MB/s | split job on `i/8701–8900` | One lane file range of about 12 MB for `orders`-3 in lane bf9; one entry `…end` for it; the watermark moves to 8900; the 200 level-0 files are queued in `gc/`. `orders`-3 is never copied again. |
| C2 | window 5907 of lane bf3 has closed; all its data is split; no merge pending | seal | One index object `ix/bf3/5907/812` (about 54 KB); per partition the last entry key becomes a window record and the window's other entries go, newest first; the lane-window's file rows collapse into `lw/bf3/5907`. |
| C3 | a reader scans from X during C2, after the window record is written and before the older entries are deleted | the Scan from X | It finds the entry nearest above X, in order; deleting newest first keeps every Scan from X pointing at a range that still holds X. |
| C4 | `audit`-0 at 10 KiB/s has 75 ranges of 40 KiB in window 5907 of the slow lane bs2 | closeout | The one merge of a slow lane's window, when the window has closed: its files become one, with each partition's ranges joined (K91). |

## Knobs and formulas

| knob | value |
|---|---|
| flush of a level-0 file | 250 ms or 8 MiB (K40) |
| split | maxDelay 4 s, maxBytes 4 GiB, maxFiles 1,024 |
| fast from | 1 MiB a split (K83); slow again under half of it (K101) |
| range cap | 16 MiB (K88) |
| cache of old data (`MDS_RANGE_CACHE_BYTES`) | a quarter of the level-0 cache (K94) |
| retention classes | up to 1 day, up to 7 days, longer, never, and only compacted (K85, K96) |
| lanes | 16 fast and 8 slow in each retention class, up to 120 (K80, K96) |
| windows | 5 min (K91); a file's window is that of the newest commit time up to it (K105) |
| index levels | windows, hours and days (K82) |
| copy budget | 2: the split, and for a slow lane the closeout (K91) |
| maxJobInputs, maxFileBytes | 128, 2 GiB |
| part size (multipart) | 64 MiB |
| retention interval (`MDS_RETENTION_INTERVAL_MS`), one pass of the background jobs | 5 min |
| retention step | one window; one hour for data older than a day (K92) |
| read grace, or GC delay (`MDS_GC_DELAY_MS`) | 10 min |
| orphan sweep delay (`MDS_ORPHAN_SWEEP_DELAY_MS`) | 1 h |
| producer history (`MDS_PRODUCER_HISTORY_MS`) | 5 min |
| reservation TTL | 15 min |
| lease of a job | 30 s, renewed by its holder (K106) |
| NIC rate | 25 Gbit/s, a setting (K106) |
| compaction cap | 25% of each broker's NIC, in each direction |
| copy throttle | at least the ingest rate |

| formula | meaning |
|---|---|
| slice = rate × s | the bytes of one partition in one split of s seconds; fast when it reaches 1 MiB (K83) |
| lane file = (R / L) × s ≤ 2 GiB | R is the ingest rate, L the number of lanes |
| compaction per broker = (R + R_slow) / B each direction ≤ 25% × NIC | B is the number of brokers; slow bytes are copied twice (K91) |
| GETs per GB = 1e9 / min(slice, 16 MiB) | the read cost of old data |
| rows at rest ≈ (P + L) × (12 + 24 + D) | P partitions, L lanes, D days of retention: the windows of the current hour, the hours of the current day, and the days (K82). One row a window gave (P + L) × T / W |
| write amplification = 1 + R_slow / R | slow partitions are copied a second time, at the closeout (K91) |

Measured in the simulator on the benchmark (30 sim-minutes; 6 brokers, 288 partitions, 1,025 MB/s,
25 Gbps NICs): 1.0 copies per byte, 23% of the 25% compaction cap, 70 GETs per GB for data older
than 16 s, about $15.7K a month of which $14.3K is storage, 0 cross-zone bytes, 0 invariant
violations. To be measured on SeaweedFS and DynamoDB in E19. The simulator ran before K80, K82 and
K83; their numbers are calculated.

## Capacity

| | 3 brokers | 20 brokers |
|---|---|---|
| `cluster` commits per second (one per level-0 file, 4 a second per broker) | 12 | 80 |
| `cluster` bytes per second (a file record of about 20 B per partition, at 288 partitions about 6 KB) | about 100 KB | about 650 KB |
| `groups` commits per second | 20 to 200, for 100 to 1,000 consumers (about 0.2 per consumer: an offset commit every 5 s; heartbeats are not written) | |

- Limits observed: pulicat sustained 3,840 transactions a second of 50 puts each on the in-memory
  backend with a 5 ms store; a DynamoDB partition key takes 1,000 WCU a second (about 1 MB/s).
- The commit rate is far below what pulicat sustains. The split adds a few hundred entry rows a
  second at the benchmark, over several `Submit`s. Measure on real DynamoDB before relying on these
  numbers.

### Index growth

A level-0 file adds one record to `i/`, however many partitions it holds, and that record goes away
with the trim, or with compaction about 10 minutes after the split. A split adds one entry per
partition per lane file range. A seal replaces them with one window record per partition per window.
With one row a window, the rows at 7 days are about (P + L) × T / W: about 0.61M window records at
the benchmark plus about 0.16M rows of splits in flight (measured about 0.77M in the simulator), and
2.7M at 30 days. Merging the index objects by age (K82) leaves about (P + L) × (12 + 24 + D) rows
at rest for D days of retention: about 13K at 7 days and 21K at 30 days (calculated), plus the rows
in flight. The earlier per-run design left about 5M, and the adaptive tiered design that was
rejected about 10.8M (K50). To be measured on a real backend.

## Lessons from solace-nisshi

solace-nisshi is a Kafka broker on PostgreSQL, SQLite and S3 storage. Its S3 engine is where this
design differs most:

| nisshi's S3 engine | what it cost | here |
|---|---|---|
| One object per batch per partition | A PUT per produce per partition; tiny objects | One small file per broker flush |
| Offsets reserved before the data is written | Holes after a crash; fetches skip recorded gaps | Offsets assigned at commit (rule 3) |
| One cluster-wide document rewritten by every idempotent produce | One such write at a time for the cluster | Keys per partition and per producer |
| Sequence checks in separate steps from offsets | Races around epoch bumps | Dedup and offsets in one `Submit` |
| Keys by topic name | A recreated topic collides with leftovers | Keys by topic number (rule 2) |
| A LIST to find a batch | Listing on the read path | Entries keyed by end offset; no listing |
| No retention or compaction on S3 | — | One planner, one split copy, windows and sealed indexes (background jobs above) |
| Group timers applied on the group's next request | Open bugs with concurrent rebalances | Deadlines in values, checked by every broker serving the group, and conformance tests on rebalances |

## Glossary

| term | meaning |
|---|---|
| small file, L0 file | The object a broker flushes every 250 ms or 8 MiB, `wal/{run}/{seq}`, with a slice of every partition it received. Like AutoMQ's stream set object (SSO). |
| slice | One partition's bytes in a file or a split. Its size is rate × the interval. |
| range | One partition's batches from one split, stored together in a lane file, at most 16 MiB, with its own entry (K88). |
| file record | The value of the one Append that commits a small file, at `i/{seq}`: the file name, the time of the commit and, per partition, topic, partition, byte start, byte length and record count. |
| trim | The delete of the oldest file records, in order, up to the first that a partition still needs. It queues their files to be deleted from S3. |
| lane | A fixed group of partitions of one retention class: partitions are jump-hashed into the class's 16 fast lanes or 8 slow lanes by their rate (K80). |
| retention class | The group of topics whose data lives about as long: `a` up to 1 day, `b` up to 7 days, `c` longer, `n` never, and `k` for topics that are only compacted (K85, K96). A lane holds one class. |
| partition rewrite | Designed, built after E19: one partition's sealed ranges written again through a filter into files of its own, and its rows swapped. With the dedup filter it is log compaction (K97). |
| fast lane, slow lane | A fast partition has rate × split interval ≥ 1 MiB (K83); the others are slow. Fast partitions are never copied after the split; slow lanes merge. |
| lane file | The S3 object a split or merge writes for one lane and one window. One fast partition's run in it is like AutoMQ's stream object (SO). |
| split | The one copy: a worker reads the small files of a range of the ingest sequence once and writes lane files grouped by partition. |
| window | A commit-time period of a lane's files, 5 minutes long. No merge crosses one. |
| sealed lane-window | A lane-window whose window has closed, whose data is all split and, in a slow lane, whose closeout is done. It never changes again. |
| index object | The immutable S3 object of a sealed lane-window: every partition's ranges in every file of it, about 40 B per range. The objects of an hour's windows are merged into one, and those of a day's hours into one (K82). Its name is reserved by its job (K89). |
| index record | The row that points at a partition's block in an index object. A window record replaces a partition's entries of one sealed window; an hour record replaces its window records of an hour, and a day record its hour records of a day, with a list of the hours (K90). |
| central planner | The single job, on the live broker with the highest hash("planner", node_id), that does retention and the trim, and with compaction plans splits, merges, sealing and the GC of lane files. |
| lease and epoch | A job's right to commit, valid until its lease expires; a reassigned job gets a higher epoch, and a commit of an older epoch aborts. |
| complete-sequence watermark | `pl/wm`: every file record up to it is split. A restarted broker scans `i/` from it. |
| copy budget | How many times a byte may be copied: 2. The split is the first copy, and a slow lane's closeout the second (K91). |
| closeout | The merge, when a window closes, of the runs a slow lane has left. |
| read grace | The 10 minutes an object stays after the trim of its file record, or after the commit that replaced it, for cached entries and running fetches. |
| reservation TTL | The 15 minutes after which an output that was reserved and never committed is deleted by its recorded name. |
| newest-first swap | The seal deletes a window's entries from the newest to the oldest, so a Scan from any offset never lands on a range that no longer holds it. |
| multi-counter Append | The pulicat op of D91: one Append that moves extra counters and writes version-checked values. |
