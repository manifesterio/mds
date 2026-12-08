# librdkafka findings

## Version

librdkafka v2.16.0, commit c6c9973cf1b25394c58e0cade13a36f386856f77 (the newest non-RC tag; a lightweight tag).
Shallow clone in `target/compat/librdkafka/src`; `run.sh` refuses any other commit. Built with
`./configure --disable-ssl --disable-gssapi --disable-curl` (no SSL, no SASL, no OAuth OIDC), then
`make -j2 libs` and `make -j2 -C tests build`: 30 s, 72 MB. zstd was not picked up (no pkg-config) and
RapidJSON is not installed, so the C++ tests that need it skip. Nothing was installed.

## How to run

```
KAFKA_NUM_PARTITIONS=4 tools/kafka-reference.sh start   # the reference runs with 4 partitions, as librdkafka's CI does
tools/compat/librdkafka/run.sh                  # MODE=allow: only the names in tests.allow
MODE=reference tools/compat/librdkafka/run.sh   # every candidate; rewrites reference.pass
tools/kafka-reference.sh stop
```

- `BOOTSTRAP_SERVERS` (default `localhost:19092`) goes to `test.conf`; `TEST_TIMEOUT` is a hang guard per test
  number (default 900 s); `TEST_TIMEOUT_MULTIPLIER` is the runner's own per-test timeout multiplier.
- The runner picks tests by their four-digit number, so `run.sh` runs one number at a time with `-p1` and
  judges the names in that number's summary table. Logs: `target/compat/librdkafka/logs/<number>.log`.
- Quick mode (`-Q`) is not used: it skips every non-quick sub-test, so most tests pass vacuously
  (0045 passes in 0.4 s with `-Q` and takes 70 s without). An allow-list built with `-Q` proves little.
- The run fails on a failed test, an allowed name with no result (missing, skipped, crashed), and an
  allowed name that is not in `reference.pass`.

## Candidate set

201 registered tests: 76 local-only (`TEST_F_LOCAL`, no broker needed), 3 manual (`TEST_F_MANUAL`: 0190,
8000, 8001), 22 in `excluded.txt` (reasons there): 0097 SSL, 0126 OAuth, 0135 and 0142 SASL, 0101 needs a
multi-broker cluster, 0139 and 0150 mock cluster only, 13 share-group tests (0170 to 0185) that need Kafka
4.2, and 0102, which is flaky on the reference. 98 candidates remain (77 + 12 + 9: passed, failed, no result).

## Reference run (Kafka 3.9.1, num.partitions=4, DENY ACL on transactional ids)

Three full runs on 2026-12-07:

- Run 1, developer laptop: passed 77 (1226 s).
- Run 2, same laptop while under heavy load: passed 71 (3654 s).
- Run 3, otherwise idle build machine: passed 77 (1271 s), with exactly the same list as run 1.

The six tests that failed only in the loaded run (run 2) are timing-sensitive: 0038_performance,
0040_io_event, 0045_subscribe_many_updates, 0050_subscribe_adds, 0051_assign_adds, 0081_admin. Run the suite
on an idle machine. They stay in `reference.pass`.

Run 3 is the reference: passed 77, failed 12, no result 9. `reference.pass` is the 77.

With 1 partition, 10 extra tests failed with `Local: Unknown partition` (0012, 0015, 0018, 0022, 0029, 0054,
0056, 0057, 0082, 0122), which is why the reference uses 4 partitions.

Failures in run 3, by cause (12):

- **Transactions denied by the DENY ACL**: `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` ("Failed to find
  transaction coordinator"): 0055, 0061, 0103, 0129, 0137.
- **Needs `KAFKA_PATH` and `BROKERS`** (the tests run Kafka's own scripts): 0052 and 0077 fail with
  `KAFKA_PATH and BROKERS must be set`; 0109, 0115 and 0119 fail with `KAFKA_PATH must be set`.
- **Build without SSL**: 0064 sets `security.protocol=ssl`: `OpenSSL not available at build time`.
- **0113_cooperative_rebalance**: `Expecting consumer 1's assign_call_cnt to be 1 not: 3` against Kafka 3.9.1.

No result in run 3 (9, skipped):

- **No RapidJSON** (RapidJSON is deliberately not installed): 0053, 0098, 0110.
- **Scenario `noautocreate`** (needs a broker with auto-create off): 0045 topic_remove and
  non_exist_and_partchange, 0107, 0111.
- **Known issue flags** (skipped by the runner): 0028, 0047.

## Flakiness

Five full reference runs on 2026-12-08 on the build machine, each against a fresh Kafka 3.9.1 with
`num.partitions=4`, `MODE=reference`. Durations 1212 to 1234 s (1223, 1212, 1234, 1213 and 1234 s). Every run
passed the same 77 tests, all of them in `reference.pass`, and had the same 12 failures and 9 tests with no result.
No test passed in some runs only. `0049_consume_conn_close` timed out once in an earlier ceiling run on the same
machine and passed in all five of these runs, so it stays in the ceiling.
