# Operating pulicat: what can go wrong, and how to see it

A pulicat server records metrics about itself; `pulicat serve` serves them in the Prometheus text
format on `PULICAT_METRICS_LISTEN`, and `manifester serve` on `MANIFESTER_METRICS_LISTEN` with
either role; a broker's own metrics, without labels, are the `kafka_` ones at the end of the
table below. Both default to `127.0.0.1:9464`, like the admin service's loopback default; the
container image (`deploy/Containerfile`) sets `0.0.0.0:9464` and exposes the port. Two processes
on one host need two addresses.

Every metric of a server carries its `virtual_table` label, so one process may run several
servers. Only `pulicat_dynamo_throttles_total` (one DynamoDB client serves the whole process) and
`pulicat_process_resident_bytes` have no label. A replica set runs several servers per virtual
table; sum over them with `sum by (virtual_table)`.

The server records only values it already holds: no log entry is decoded and nothing is counted
or locked for a metric. Gauges are set on the driver's tick (every 50 ms), memory once a second.
Histogram samples are folded into their buckets every 5 s by the exporter, whether or not anyone
scrapes, so they do not pile up. `pulicat_dynamo_throttles_total` and the failures of `snapshot` and
`trim` in `pulicat_requests_total` exist at 0 from the start, so their alarms see the first one.

**The alarm values below are starting guesses.** Tune them once there is traffic to look at.

## The dashboard

`deploy/grafana/pulicat.json` is a Grafana dashboard of these metrics, with the alarm values below
drawn as dashed lines; each panel's description names its scenario. Import it into Grafana (tried
with 13.3.3) and pick the Prometheus data source and the virtual tables at the top.

To see it with a running server, start `tools/dashboard.sh`, which needs only podman, and open
http://localhost:3000. It runs `pulicat serve` of the working tree on DynamoDB Local with snapshots
in SeaweedFS, a light load, a snapshot and a trim every two minutes, Prometheus and Grafana. It
runs until Ctrl-C, then removes all it started. DynamoDB Local never throttles, so the throttle
panel stays at 0 there. The lost-race panel shows a rare `already_exists` even with one server: a
snapshot seals the tail loglet while appends go on, and the seal and an append in flight can both
write the first free position, where one of them loses and reads the position back.

## The ten scenarios

### 1. Too much load

What happens: more requests arrive than the server can hold. A connection takes at most 256 Kv
requests at once and the server 1,024; past either limit a request is refused at once with
`RESOURCE_EXHAUSTED`. A full driver queue (8,192 events) refuses with `UNAVAILABLE`.

What callers see: `RESOURCE_EXHAUSTED` or `UNAVAILABLE` at once. Retrying a submit with the same
transaction id is safe.

Metric: the connection limit refuses before any pulicat code runs, so it is derived: requests
received minus requests handled.

```
clamp_min(delta((
  sum by (virtual_table, instance) (pulicat_requests_received_total)
  - sum by (virtual_table, instance) (pulicat_requests_total{method=~"submit|get|transact_get|scan"})
  + sum by (virtual_table, instance) (pulicat_requests_refused_total)
)[5m:15s]), 0)
/ sum by (virtual_table, instance) (increase(pulicat_requests_received_total[5m]))
```

It subtracts the totals before taking the change. A `rate` of each would misreport: a method and
result first appear with their first request, `rate` cannot see that first value, and the missing
requests would look refused.

Alarm: over 1% refused for 5 minutes. `pulicat_requests_in_progress` (limit 1,024),
`pulicat_txns_queued` (4,096) and `pulicat_driver_events_waiting` (8,192) show how close it is.
`pulicat_txns_queued` can reach 4,352: a submit is refused from 4,096 on, but an entry that found
no free slot in time puts its transactions, at most 256, back into the queue.
`pulicat_entries_past_bound_total` counts those entries. A rising count means that the replica is
8,192 or more log positions behind the slot it would write; its transactions wait until it catches
up.

### 2. The log nears DynamoDB's limit for one partition key

What happens: all appends of a virtual table go to the tail loglet, which is one DynamoDB
partition key, and DynamoDB allows about 1 MB/s of writes per partition key. Past it, DynamoDB
throttles; the SDK retries a throttled request up to 4 times with back-off, so commits slow down
long before any fails.

What callers see: slower commits, then `UNAVAILABLE` when a caller's deadline passes.

Metric: the bytes of the log entries written, and every throttled DynamoDB request, retried or not.

```
sum by (virtual_table) (rate(pulicat_log_bytes_written_total[1m])) / 1e6
increase(pulicat_dynamo_throttles_total[5m])
```

Alarm: over 70% of 1 MB/s for 10 minutes, or any throttle. DynamoDB also counts the item's keys
and rounds each write up to 1 KB, so the real use is a little higher than the bytes counted.

### 3. The store is slow or down

What happens: store calls take long, fail or time out (`PULICAT_REQUEST_TIMEOUT_MILLIS`, 5 s).
The server retries; a write that may have landed is read back.

A call with no answer after 20 ticks (1 s) is sent again, and again every 20 ticks. The first good
answer to any copy counts, so commits are as slow as the store but do not stop. An error causes no
repeat while another copy is running. When every copy has failed, the call is sent again on the next
tick. So while answers or errors take 1 s or longer, a call is sent once a second, and with the
default timeout at most 5 copies of it run at once. The copies stop at the first good answer; while
the store answers only errors, they go on. Errors that take less than 1 s do not overlap: one copy
runs at a time. `pulicat_store_calls_total` counts every copy. A shorter `PULICAT_TICK_MILLIS`
means more copies.

A server refuses to start when `PULICAT_REQUEST_TIMEOUT_MILLIS` is more than a quarter of what the
trim grace (`PULICAT_TRIM_GRACE_SECS`, 24 h by default) leaves above 60 s: 15 s at the shortest
grace, 120 s. The time on an answer can differ from when the store did the work by up to the
timeout, and this uses up part of the margin for the stores' clocks (scenario 10).

What callers see: slow commits, then `UNAVAILABLE`. A submit is given up after 30 s and an
up-to-date read after 10 s, which a store that takes several seconds per call can exceed.

Metric: commit latency, and store calls by result.

```
histogram_quantile(0.99, sum by (le, virtual_table) (
  rate(pulicat_request_duration_seconds_bucket{method="submit",result="committed"}[5m])))
sum by (virtual_table, store, operation, result) (rate(pulicat_store_calls_total[5m]))
```

Alarm: commit p99 over 1 s for 5 minutes. The store results `unavailable`, `indeterminate`,
`timed_out` and `throttled` say why.

### 4. The chain record cannot be read

What happens: a server writes to the log and serves up-to-date reads only while its copy of the
chain record is younger than 60 s. It reads the record again after 30 s; if that keeps failing,
writes and linearizable reads stop at 60 s.

Every answer of a store carries the store's time. The server uses an answer about the log only if
its time is less than 60 s after the time on the answer that brought the chain record. Otherwise the
loglet may have been deleted, so the server drops the answer, reads the chain record again and
repeats the call. A server that was paused, or whose own clock is wrong, therefore never confirms a
commit from a deleted loglet. `pulicat_log_replies_late_total` counts the answers dropped. A count
that keeps rising means that the store clocks are a minute or more apart, or that answers carry no
time.

What callers see: submits and up-to-date reads answer `UNAVAILABLE`; stale reads go on.

Metric: `pulicat_chain_age_seconds`.

Alarm: older than 45 s.

### 5. The driver is dead or hung

What happens: one task, the driver, runs the replica. If it panics, the process exits with code 1
so a supervisor restarts it. If it hangs, nothing restarts it.

What callers see: every request waits until its deadline.

Metric: `pulicat_last_tick_seconds`, the wall-clock time of the last tick. It stops moving when
the driver stops; a dead process stops answering scrapes (`up == 0`).

```
timestamp(pulicat_last_tick_seconds) - pulicat_last_tick_seconds
```

`timestamp` is the time of the scrape; `time()` would add the time since the scrape, which alone
can pass the alarm.

Alarm: no tick for 5 s.

### 6. The replica fell behind the trimmed log

What happens: a replica that stopped applying (cut off, or paused) may find that the log below its
position was trimmed. It refuses every request and reloads from the published snapshot; without a
snapshot bucket it cannot, and refuses until restarted.

What callers see: `UNAVAILABLE` from that server.

Metric: `pulicat_serving`, 1 while serving, 0 while it must reload.

Alarm: not serving for 1 minute.

### 7. No snapshots are taken

What happens: a restart loads the latest snapshot, then replays the log after it. Without new
snapshots, every restart replays more and takes longer.

What callers see: nothing until a restart, which is then slow.

Metric: `pulicat_entries_since_snapshot`, the applied position minus the position the published
snapshot covers (every applied entry when there is none). The snapshot is the one in the server's
copy of the chain, at most 30 s old.

Alarm: over 1,000,000 entries.

### 8. The table outgrows memory

What happens: a replica holds its whole table in memory. Past the memory limit, the process is
killed.

What callers see: the server disappears and restarts, slowly (scenario 7).

Metric: `pulicat_process_resident_bytes` (Linux only) against the container's limit, which comes
from the container platform. `pulicat_keys` shows the growth.

Alarm: over 80% of the limit.

### 9. Two servers write one table

What happens: replicas of one virtual table race for each log position; the loser of a race
writes its entry again at the next position. Some races are normal; many mean the servers contend
for the tail and every commit takes longer.

What callers see: slower commits.

Metric: log writes that lost the race (`already_exists`) over all log writes.

```
sum by (virtual_table) (rate(pulicat_store_calls_total{store="log",operation="put_if_absent",result="already_exists"}[10m]))
/ sum by (virtual_table) (rate(pulicat_store_calls_total{store="log",operation="put_if_absent"}[10m]))
```

Alarm: lost races over 5% of appends.

### 10. A snapshot or a trim fails

What happens: the admin calls `Snapshot` and `Trim` fail (storage, a race on the chain record, a
missing permission). Old loglets and snapshots then stay, and scenario 7 follows. A snapshot of a
table with no commit since the last one is not a failure: it uploads nothing and answers with the
last snapshot, result `ok`. If the table's chain was extended since then, the snapshot fails with
`ABORTED` until there is a new commit, and the loglet that the extend sealed stays until then.

`Trim` deletes a loglet or a snapshot once the trim grace has passed since the chain record stopped
using it. Both ends of that wait are read from the clock of the meta store. The wait starts at the
end of the `Snapshot` that retired the item. If that step fails, or the server stops before it, the
wait starts at the next `Trim`, or at the next `Snapshot` that has something new to write.

This is safe under one assumption: the clocks of all stores used together (the meta store and the
store of every loglet) agree within half of what the grace leaves above 60 s, less one request
timeout. That is 25 s at the shortest grace, 120 s, with the default timeout of 5 s, and almost 12 h
at the default grace. No store's clock may step back by more than that either, for example when a
database fails over to another machine. The clocks of the servers do not matter for trims or commits.
If the store clocks break this rule, a server could confirm a commit that is not in the log.

Upgrade from a version that used the servers' clocks: an item that an old server retired keeps the
start that server wrote. An old server does not delete an item whose wait a new server has not
started yet. While old servers run, their clocks still matter as before.

What callers see: the admin caller gets the error; clients see nothing.

Metric: requests of method `snapshot` or `trim` by result; their duration is in
`pulicat_request_duration_seconds`.

```
increase(pulicat_requests_total{method=~"snapshot|trim",result!="ok"}[1h])
```

Alarm: any failure.

### 11. The chain record is full

What happens: the chain record holds at most 399 KiB. Each `Extend` and each `Snapshot` adds to it,
and only `Trim` frees space. When the next chain may not fit, `Extend` is refused, and so is a
`Snapshot`, which starts with an `Extend`. Usually that is before the seal, and nothing changes.

What callers see: the admin caller gets `FAILED_PRECONDITION`, "the chain record is full". A
`Snapshot` that has room for its `Extend` but not for its own attempt gets `INTERNAL`, `TooLarge`.
Clients see nothing, and writes go on, unless the tail is already sealed.

What to do: call `Trim`, then the refused call again. `Trim` removes only what is past its grace
period (24 h by default). If writes have stopped as well, the tail is already sealed: an earlier
call sealed it, or the record filled up during this one. Writes wait until a `Trim` and one more
`Extend`. If the record is full of sealed loglets that no snapshot has retired, `Trim` has nothing
to remove. Such a table can still be written but not extended or snapshotted.

Metric: requests of method `extend` or `snapshot` with result `failed_precondition`. An `Extend` to
storage that cannot be read has the same result, and so has a `Snapshot` on a server without a
snapshot bucket. No metric shows the size of the record.

```
increase(pulicat_requests_total{method=~"extend|snapshot",result="failed_precondition"}[1h])
```

Alarm: any.

## Other questions the metrics answer

- Append latency: `pulicat_store_call_duration_seconds{store="log",operation="put_if_absent",result="ok"}`.
- Append retries by cause: `pulicat_store_calls_total{store="log",operation="put_if_absent",result!="ok"}`
  by `result`; `already_exists` is a lost race.
- Transactions per append (at most 256): submits answered over log entries written,
  `sum(rate(pulicat_requests_total{method="submit",result=~"committed|aborted"}[5m])) / sum(rate(pulicat_store_calls_total{store="log",operation="put_if_absent",result="ok"}[5m]))`.
  A submit answered from the dedup window, or whose caller gave up, makes it approximate.
- Driver busy: `rate(pulicat_driver_busy_nanoseconds_total[1m]) / 1e9`, the share of time the
  driver spends handling events; near 1 it is the bottleneck.
- Callers that give up: `pulicat_requests_total{result="gave_up"}`.

## Every metric

| name | type | labels | meaning |
|---|---|---|---|
| `pulicat_requests_received_total` | counter | `virtual_table` | Kv requests as they arrive, before any limit |
| `pulicat_requests_total` | counter | `virtual_table`, `method`, `result` | requests handled; `method` is `submit`, `get`, `transact_get`, `scan`, `extend`, `snapshot` or `trim`; `result` is `committed`, `aborted` (a submit), `ok`, `gave_up` (the caller went away first) or the gRPC code (`unavailable`, `resource_exhausted`, `invalid_argument`, `failed_precondition`, `permission_denied`, `internal`, `aborted_status`, `other`) |
| `pulicat_request_duration_seconds` | histogram | as above | time from receiving a request to its answer |
| `pulicat_requests_refused_total` | counter | `virtual_table`, `reason` | refused by the server's limit (`server_limit`) or a full driver queue (`event_queue_full`) |
| `pulicat_requests_in_progress` | gauge | `virtual_table` | Kv requests in progress (limit 1,024) |
| `pulicat_txns_queued` | gauge | `virtual_table` | transactions waiting for an entry (a submit is refused from 4,096 on) |
| `pulicat_reads_waiting` | gauge | `virtual_table` | reads waiting for a tail check or a position (limit 4,096) |
| `pulicat_driver_events_waiting` | gauge | `virtual_table` | events in the driver's queue (limit 8,192) |
| `pulicat_driver_busy_nanoseconds_total` | counter | `virtual_table` | time the driver spent handling events |
| `pulicat_store_calls_total` | counter | `virtual_table`, `store`, `operation`, `result` | store calls; `store` is `meta` (the chain record) or `log`; `operation` is `put_if_absent`, `put_if_version`, `get` or `list_from`; `result` is `ok`, `already_exists`, `version_mismatch`, `throttled`, `unavailable`, `indeterminate` or `timed_out` |
| `pulicat_store_call_duration_seconds` | histogram | as above | time of one store call, including the SDK's retries of throttled requests |
| `pulicat_log_bytes_written_total` | counter | `virtual_table` | bytes of the log entries written |
| `pulicat_dynamo_throttles_total` | counter | none | DynamoDB requests answered as throttled, retried or not |
| `pulicat_last_tick_seconds` | gauge | `virtual_table` | Unix time of the driver's last tick |
| `pulicat_serving` | gauge | `virtual_table` | 1 while serving, 0 while the replica must reload |
| `pulicat_chain_age_seconds` | gauge | `virtual_table` | age of the server's copy of the chain record |
| `pulicat_entries_since_snapshot` | gauge | `virtual_table` | log entries applied after the published snapshot |
| `pulicat_entries_past_bound_total` | counter | `virtual_table` | log entries not written because they would have landed past their dedup bound |
| `pulicat_log_replies_late_total` | counter | `virtual_table` | answers about the log not used because the store gave them 60 s or more after the chain record, or without a time |
| `pulicat_keys` | gauge | `virtual_table` | keys in the table |
| `pulicat_process_resident_bytes` | gauge | none | the process's resident memory (Linux only) |
| `kafka_request_bytes_held` | gauge | none | bytes of the requests a broker holds: read and not yet answered, or with batches not yet stored or refused |
| `kafka_request_bytes_limit` | gauge | none | the most bytes of requests the broker holds (`MDS_REQUEST_MEMORY_BYTES`); at it, the broker reads no request and accepts no connection |
| `kafka_fetch_bytes_held` | gauge | none | bytes of fetched records in answers a broker has built and not yet sent |
| `kafka_fetch_bytes_limit` | gauge | none | the most bytes of fetched records the broker holds (`MDS_FETCH_MEMORY_BYTES`); at it, a connection that has fetched reads no further request |
| `kafka_files_putting` | gauge | none | files being put to S3 |
| `kafka_files_committed_total` | counter | none | files committed |
| `kafka_batches_stored_total` | counter | none | produced batches stored |
| `kafka_bytes_stored_total` | counter | none | bytes of the produced batches stored |
| `kafka_file_commit_seconds` | histogram | none | time from a file's first batch to its commit |
| `kafka_window_ahead_ms` | gauge | none | on the planner, how far the start of the watermark's window is ahead of its own clock; more than 0 means that some broker's clock is, or was, ahead |
| `kafka_compaction_job_failures_total` | counter | none | rounds of a closeout or a seal that failed on this broker, but not because another broker took the job (a job that fails is marked failing and runs after the others); on the planner also, once a pass each, an index object that the lane step could not read or whose directory is not the one its seal wrote, a partition or a lane record whose stored value does not decode, and a dead object that S3 did not delete |
| `kafka_fetch_gets_unsplit_total`, `kafka_fetch_gets_entry_total`, `kafka_fetch_gets_window_total`, `kafka_fetch_gets_hour_total`, `kafka_fetch_gets_day_total` | counter | none | S3 GETs that reads made, by what served them: a whole level-0 file of data not yet split; a range of a lane file or the slice of a file left in place, read through an entry; an index object and the ranges read through a window record. Fetch and ListOffsets both count, and a failed GET counts. Hour and day stay 0 until index objects of an hour and a day exist |
| `kafka_fetch_bytes_unsplit_total`, `kafka_fetch_bytes_entry_total`, `kafka_fetch_bytes_window_total`, `kafka_fetch_bytes_hour_total`, `kafka_fetch_bytes_day_total` | counter | none | bytes of the batches sent in Fetch answers, by what served them, counted once for each finished answer. GETs divided by these bytes is what old data costs to read |
| `kafka_range_get_seconds` | histogram | none | time of each GET that the cache of old data makes, also of one that fails or is cut at 5 s |

A store call's result is `timed_out` when it failed after the whole request timeout; a write that
timed out may still have landed, and is read back.
