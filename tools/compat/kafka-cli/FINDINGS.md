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

## Over TLS

```
KAFKA_REF_TLS_PORT=19093 tools/kafka-reference.sh start
TLS=1 MODE=reference tools/compat/kafka-cli/run.sh   # rewrites reference.tls.pass
make compat-kafka-cli-tls                            # only the names in tests.tls.allow
tools/kafka-reference.sh stop
```

With `TLS=1` every tool reads a client configuration file with `security.protocol=SSL` and a PEM
trust store (`TLS_CA`, default: the certificate the reference made). Its option is
`--producer.config` for the console producer, `--consumer.config` for the console consumer and
`--command-config` for the others. The certificate names `localhost` and `127.0.0.1`, so the tools
must reach the broker by one of those.

On the reference, 2026-12-31, on a Linux build VM: 17 passed, 0 failed, 93 s, against 83 s for the
plaintext run on the same broker. `reference.tls.pass` holds the same 17 names as `reference.pass`.
Five runs over TLS that day, each against a fresh Kafka 3.9.1, passed the same 17. Given a
certificate that did not sign the broker's, `broker_api_versions` fails.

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

## Against manifester (2026-12-18)

The broker serves Produce (versions 3 to 11, listed from 0), InitProducerId, Metadata, the topic and
config APIs; Fetch, ListOffsets, DeleteRecords and the group APIs are not served yet.

The tools run in the Podman VM, where `localhost` is the VM and not the host, so the broker ran on
the host with `MDS_KAFKA_LISTEN=[::]:39092` and `MDS_KAFKA_ADVERTISED=host.containers.internal:39092`
(otherwise started as in franz-go's FINDINGS.md), and the run used
`CLI_BOOTSTRAP=host.containers.internal:39092 BROKER_ID=0`. Every scenario ran once
(MODE=reference, from a copy of this folder so that `reference.pass` stays as it is): passed 8,
failed 9. The 8 are those of `tests.allow`; nothing new passes, as planned.

Why the other 9 fail:

- `console_roundtrip_keyed`, `console_consumer_partitioned_keys` and
  `console_consumer_group_resumes`: the console producer stores its records, and the console
  consumer, which uses a group, reads none.
- `groups_list_describe`, `groups_reset_offsets`, `groups_delete_offsets` and `groups_delete`: no
  group APIs.
- `delete_records`: no DeleteRecords.
- `broker_api_versions`: Fetch and the other APIs of later slices are not listed yet.

## Against manifester with Fetch and ListOffsets (2026-12-22)

The broker now serves Fetch (versions 4 to 17) and ListOffsets (0 to 9) as well; DeleteRecords
and the group APIs are not served yet. Started as above, every scenario ran once (MODE=reference,
from a copy of this folder, 192 s): passed 8, failed 9, the same as before. The 8 then passed in
allow mode (30 s). Nothing new passes, as planned: every console consumer here uses `--group`.

Why the 9 fail:

- `console_roundtrip_keyed`, `console_consumer_partitioned_keys` and
  `console_consumer_group_resumes`: the console producer stores its records, and the console
  consumer, which uses a group, reads none.
- `groups_list_describe`, `groups_reset_offsets`, `groups_delete_offsets` and `groups_delete`: no
  group APIs.
- `delete_records`: no DeleteRecords.
- `broker_api_versions`: the broker lists `Fetch(1): 4 to 17`, where 3.9.1 lists 0 to 17 (it
  serves record batches only, K37), and lists none of the group APIs yet.

## Against manifester with consumer groups (2026-12-23)

The broker now serves the classic group protocol as well: JoinGroup, SyncGroup, Heartbeat,
LeaveGroup, DescribeGroups, ListGroups, DeleteGroups, OffsetCommit, OffsetFetch and OffsetDelete.
DeleteRecords is not served yet. Started as above, with the `groups` table set as in franz-go's
FINDINGS.md (its section on consumer groups), every scenario ran once (MODE=reference, from a copy
of this folder, 332 s): passed 15, failed 2. The 15 then passed in allow mode twice (108 s each).

`tests.allow` holds the 15: the 8 of before and the 7 that use a group.

- `console_roundtrip_keyed`, `console_consumer_partitioned_keys` and
  `console_consumer_group_resumes`: the console consumer with `--group` reads what the console
  producer wrote, and a second consumer of the same group starts at the committed offset.
- `groups_list_describe`: `kafka-consumer-groups.sh --list` names the group, and `--describe`
  shows its offsets, lag and state.
- `groups_reset_offsets`: `--reset-offsets` as a dry run changes nothing, and with `--execute`
  moves the offsets to the earliest, a given offset, a shift and the latest.
- `groups_delete_offsets`: `--delete-offsets` removes the group's offsets for the topic.
- `groups_delete`: `--delete` removes the group, and a second delete says it does not exist.

Why the other 2 fail:

- Needs DeleteRecords, 1: `delete_records` ("The node does not support DELETE_RECORDS").
- A broker difference, 1: `broker_api_versions`: the broker lists `Fetch(1): 4 to 17`, where 3.9.1
  lists 0 to 17, because it serves record batches only (K37).

## Against manifester with DeleteRecords (2026-12-30)

The broker now serves DeleteRecords (versions 0 to 2) as well. The 16 scenarios of `tests.allow` ran
in allow mode on the build VM (Linux, so the tools reach the broker at `localhost:39092`), against
the broker of b48aaba with pulicat and the broker's files on SeaweedFS: passed 16, failed 0.

`tests.allow` holds the 16: the 15 of before and `delete_records`. `kafka-delete-records.sh` deletes
the records of a partition before offset 6 and is answered `low_watermark: 6`. A console consumer
then reads records 7 to 10 of 10, and `kafka-get-offsets.sh --time -2` answers 6.

The other one, `broker_api_versions`, stays off the list for the reason above (K37, K76).

The same day every scenario ran once more against the broker of 8bf9a54, with the background jobs
built (MODE=reference, from a copy of this folder): passed 16, failed 1 (112 s). The 1 is
`broker_api_versions`. The 16 then passed in allow mode (111 s).
