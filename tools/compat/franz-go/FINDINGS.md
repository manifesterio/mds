# franz-go findings

## Version

`github.com/twmb/franz-go` **v1.22.4** (annotated tag, commit `6cce2748b5a8f385506a35248dc5225bf9d0d3e3`),
the latest release tag on 2026-12-07. Shallow-cloned into `target/compat/franz-go/src`; `run.sh`
refuses a clone at any other commit. Go 1.26 or later (`go.mod` says 1.26.0).

## How to run

```
tools/kafka-reference.sh start
tools/compat/franz-go/run.sh                  # MODE=allow: only the names in tests.allow
MODE=reference tools/compat/franz-go/run.sh   # every test; rewrites reference.pass
tools/kafka-reference.sh stop
```

- `BOOTSTRAP_SERVERS` (default `localhost:19092`) is passed as `KGO_SEEDS`. Also set: `KGO_TEST_RF=1`
  (one node), `KGO_TEST_RECORDS=10000`, `KGO_LOG_LEVEL=none`. `TEST_TIMEOUT` is per test (default 5m).
- `run.sh` compiles `pkg/kgo` once (`go test -c`) and runs each top-level test in its own process, so a
  hang or panic costs one test. The Go module cache, build cache and GOPATH are under
  `target/compat/franz-go/`. Per-test logs are in `target/compat/franz-go/logs/`.
- The run fails on any FAIL, on an allowed test with no result (missing, skipped, crashed), and on an
  allowed name that is not in `reference.pass`.

## Reference run (Kafka 3.9.1)

158 top-level tests in `pkg/kgo`: **147 passed, 1 failed, 10 skipped**. Run time about 6 min
(361-371 s; 300 s of it is `TestTxnEtl` waiting for its timeout). `reference.pass` has 147 names, identical
in two runs.

Many of the 147 are unit tests that need no broker (encoders, balancers, rings, formatters); they pass
on any broker, including none. They are in the candidate set because the brief says every test.

## Excluded from the candidate set

- `pkg/kadm`: its tests (`acls_test.go`, `audit_test.go`, `errors_test.go`, `kadm_test.go`) never
  create a client or read `KGO_SEEDS`; they are unit tests. It has no integration tests.
- Nothing in `pkg/kgo` is excluded by name. `go test -list '^Test'` is the candidate set; benchmarks,
  examples and fuzz targets are not run.

## Failed on the reference

- `TestTxnEtl`: a transactional producer. The reference's ACL denies every transactional id, so
  `InitProducerID` answers `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` ("unable to begin transaction: producer
  ID has a fatal, unrecoverable error"). The test does not stop on it: its consumers keep polling for
  records that never come, so it runs until the per-test timeout (5 min). This is how it will fail on v1
  (K11), and it is the one expensive test in a run.

## Skipped on the reference (reported as no result)

- `Test848RegexBrokerResolves`: needs KIP-848 (`ConsumerGroupHeartbeat` v1, Kafka 4+).
- `TestConsumeRegexShareSkipsInternal`, `TestShareGroup`, `TestShareGroupAckOnClose`, `TestShareGroupETL`,
  `TestShareGroupOffsetsAdmin`: need share groups (`ShareFetch` v2, Kafka 4.2+).
- `TestIssueProduceBrokerTooOldFailsRecords`: needs a broker that no longer takes Produce v2.
- `TestOAuthAuth`, `TestSCRAMAuth`, `TestSCRAMAuthBadCredentials`: need SASL brokers
  (`KGO_TEST_OAUTH_SEEDS`, `KGO_TEST_SCRAM_SEEDS`); v1 has no SASL.

## Flakiness

Five full reference runs on 2026-12-08 on the build machine, each against a fresh Kafka 3.9.1, `MODE=reference`.
Durations 360 to 373 s (367, 360, 360, 365 and 373 s). Every run passed the same 147 tests, all of them in
`reference.pass`, and had the same failure (`TestTxnEtl`) and the same 10 skips. No test passed in some runs only.
