# Stress test

Measures what one pulicat server on DynamoDB Local does under rising load, overload, a store
stall and a broker-like load: goodput (transactions committed within 2 s of their scheduled
time), latency, refusals and whether every acknowledged write can be read back.

    tools/stress/run.sh sweep <ref>                  # find the ceiling
    CEILING=3840 FACTOR=2 REPEAT=3 tools/stress/run.sh overload <ref>
    CEILING=3840 FACTOR=2 CONNECTIONS=20 tools/stress/run.sh overload <ref>
    RATE=480 tools/stress/run.sh stall <ref>
    INFLIGHT=4 STALL=1 tools/stress/run.sh brokers <ref>

`<ref>` is a git ref of the server, or `worktree`. Each run starts a fresh DynamoDB Local, server
and load generator in podman containers. The load generator (`src/main.rs`) is open loop:
transactions of 50 puts (about 4 KB) start on a fixed schedule and latency counts from the
scheduled time, so a slow server cannot slow the load down. Each attempt has a 2 s deadline;
a transaction is tried up to 5 times with the same txn_id, with jittered exponential backoff from
20 ms. The `brokers` scenario is closed loop instead: each connection is one sender with at most
`INFLIGHT` commits in flight.

Each run writes `<run>.json`: per phase the offered and good transactions per second, late
commits, final failures and attempts by status code, commit latency percentiles, the p99 of
refusals and the generator's schedule lag; a per-second series; and the read-back check
(`lost_acked_writes` must be false). `<run>.stats` holds the containers' CPU and memory.
The first 5 s are warm-up and not counted. A run counts only if all three containers lived
to the end (and, where the store is paused, the pause happened); otherwise run.sh says why (exit code, OOM
kill) and exits non-zero.

Pitfalls:
- DynamoDB Local does not enforce real DynamoDB's limits, such as 1,000 write units per second
  per partition key, and its latency is not DynamoDB's. The numbers compare builds; they do not
  predict production.
- Server, DynamoDB Local and load generator share one machine. If DynamoDB Local or the
  generator is near its CPU limit, or `schedule_lag_ms` grows, the ceiling is the rig's.
- The containers are capped at 2.6 GB in all (DynamoDB Local 600 MB, server 600 MB, generator
  1.4 GB, which holds at most 20,000 transactions outstanding); with 4 GB for the containers,
  2x the ceiling is about what the generator can offer before it saturates its CPU.
- Run on an idle machine; another build running at the same time ruins the numbers.
- Compare alternating runs of two builds, several each; never conclude from a single run.
