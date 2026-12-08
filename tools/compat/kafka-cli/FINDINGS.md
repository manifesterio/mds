# kafka-cli findings

## Version

Apache Kafka 3.9.1's own command-line tools, from the `docker.io/apache/kafka:3.9.1` image, run with
`podman run --rm -i --network host`. The tools run inside the Podman VM, and `localhost:19092` there
reaches the reference broker's published port (checked: `kafka-broker-api-versions.sh` answers). If a
setup cannot reach it that way, set `CLI_BOOTSTRAP` (for example `host.containers.internal:19092`).

## How to run

```
tools/kafka-reference.sh start
tools/compat/kafka-cli/run.sh                  # MODE=allow: only the names in tests.allow
MODE=reference tools/compat/kafka-cli/run.sh   # every scenario; rewrites reference.pass
tools/kafka-reference.sh stop
```

- `BOOTSTRAP_SERVERS` (default `localhost:19092`), `CLI_BOOTSTRAP` (default: the same),
  `BROKER_ID` (default 1; the node id whose configs `configs_broker_describe` reads).
- A scenario is a function `t_<name>` in `run.sh`; the candidate set is every such function. Logs are
  in `target/compat/kafka-cli/<name>.log`.
- The run fails on any failed scenario, on an allowed name with no scenario (no result), and on an
  allowed name that is not in `reference.pass`.

## Reference run

17 scenarios: 17 passed, 0 failed, 0 no result, about 92 s (two runs, identical `reference.pass`).

Excluded from the candidate set: nothing is excluded, but the scenarios only assert behaviour that
`compatibility.md` commits to. Not covered, because v1 does not serve them: `kafka-acls`,
`kafka-transactions`, `kafka-log-dirs`, `kafka-leader-election`, `kafka-reassign-partitions`,
`kafka-features`, `kafka-delegation-tokens`, `kafka-configs` on client quotas or SCRAM users, and
`kafka-consumer-groups --describe --members` and `--verbose` (they work, but v1 asserts nothing
about member assignments beyond DescribeGroups).

Failures on the reference: none.

## Notes on assertions

- Topic delete and group list are polled for up to 30 s, because deletion settles asynchronously.
- `groups_delete_offsets` matches the 3.9.1 text "Request succeed for deleting offsets" (sic).
- `groups_delete` checks the second delete's error text, because the tool exits 0 when a group is
  not found.
- `configs_broker_describe` asserts three 3.9.1 defaults (`num.partitions`, `log.retention.hours`,
  `auto.create.topics.enable`), which is what v1 describes (K17).

## Flakiness

Five full reference runs on 2026-12-08 on the build machine, each against a fresh Kafka 3.9.1, `MODE=reference`.
Every run took 87 s and passed the same 17 tests, all of them in `reference.pass`. No test passed in some runs only.
