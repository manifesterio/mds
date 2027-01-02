# Compatibility and testing

How we check that MDS behaves like Apache Kafka 3.9.1, and that it stays correct when things fail.

## Results

We run other projects' own test suites against MDS, and run the same tests against Apache Kafka 3.9.1
for comparison.

| Test suite | Pass on MDS | Pass on Kafka 3.9.1 | Findings |
|---|--:|--:|---|
| [MDS conformance suite](../../tests/kafka-conformance) | 94 | 95 | |
| franz-go 1.22.4 | 145 | 147 | [franz-go](franz-go/FINDINGS.md) |
| librdkafka 2.16.0 | 75 | 77 | [librdkafka](librdkafka/FINDINGS.md) |
| Kafka's Java integration tests 3.9.1 | 113 | 117 | [kafka-java](kafka-java/FINDINGS.md) |
| Kafka's command-line tools 3.9.1 | 16 | 17 | [kafka-cli](kafka-cli/FINDINGS.md) |

122 of the franz-go tests check the client alone and pass without a broker. The findings say what each
suite covers and why each remaining test fails.

What MDS serves, API by API, is in [compatibility.md](../../docs/kafka/compatibility.md).

## Run the suites

The conformance suite starts its own broker:

```sh
cargo test -p mds-kafka-conformance --test it
```

The client suites need a running broker. Start MDS as in the [quick start](../../README.md#quick-start),
then name its address:

```sh
BOOTSTRAP_SERVERS=localhost:9092 make compat-franz-go
BOOTSTRAP_SERVERS=localhost:9092 make compat-librdkafka
BOOTSTRAP_SERVERS=localhost:9092 make compat-kafka-java
BOOTSTRAP_SERVERS=localhost:9092 BROKER_ID=0 make compat-kafka-cli
```

Use a fresh cluster for each suite, and start MDS with these settings:

| Suite | Setting |
|---|---|
| All | `ulimit -n 65536` |
| librdkafka | `MDS_NUM_PARTITIONS=4` |
| kafka-java | `MDS_GROUP_INITIAL_REBALANCE_DELAY_MS=0` |
| kafka-cli on macOS | `MDS_KAFKA_LISTEN=[::]:9092` and `MDS_KAFKA_ADVERTISED=host.containers.internal:9092`. Also set `CLI_BOOTSTRAP=host.containers.internal:9092` for `make` |

To run every suite against Apache Kafka 3.9.1 instead, use `make compat-reference`. It needs Podman.

## How a test counts

- `reference.pass` lists the tests that pass on Apache Kafka 3.9.1.
- `tests.allow` lists those that also pass on MDS. For the conformance suite it is
  `manifester.allow`.
- `make check` fails if a change removes a name from any allow-list.

## Over TLS

The reference serves TLS as well when `KAFKA_REF_TLS_PORT` is set. It asks for no client certificate
and makes a new self-signed certificate at each start:

```sh
KAFKA_REF_TLS_PORT=19093 tools/kafka-reference.sh start
tools/conformance-reference.sh      # the cases, the TLS ones included
make compat-kafka-cli-tls           # Kafka's command-line tools with security.protocol=SSL
tools/kafka-reference.sh stop
```

The TLS run of the command-line tools has files of its own in [kafka-cli](kafka-cli):
`reference.tls.pass` lists the scenarios that pass on Apache Kafka 3.9.1 over TLS, and
`tests.tls.allow` those that also pass on MDS. To run that list against MDS, start a broker with a
certificate for `localhost` and name that certificate:

```sh
TLS_BOOTSTRAP_SERVERS=localhost:9092 TLS_CA=/path/to/cert.pem BROKER_ID=0 make compat-kafka-cli-tls
```

A conformance case reaches a TLS listener at `KAFKA_TLS_BOOTSTRAP` and trusts the PEM file at
`KAFKA_TLS_CA`, an absolute path. A run without `KAFKA_BOOTSTRAP` starts a TLS broker of its own.

## Beyond compatibility

- **Simulation.** Whole clusters run in a deterministic simulator while brokers crash, networks
  split and S3 fails or stalls. Each failure prints a seed that replays it. Run 1,000 clusters with
  `make sim-kafka`.
- **Planted bugs.** We break the system on purpose and check that the simulation notices.
- **Model checking.** We check the protocols with TLA+ and publish the bugs it finds as
  [issues](https://github.com/manifesterio/mds/issues?q=label%3Aspecular).
