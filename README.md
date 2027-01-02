# Manifester Data Streams (MDS): diskless Kafka on S3

**Kafka for your logs. No broker disks.**

[![check-all](https://github.com/manifesterio/mds/actions/workflows/check-all.yml/badge.svg?branch=main)](https://github.com/manifesterio/mds/actions/workflows/check-all.yml)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/manifesterio/mds?style=flat&logo=github&label=stars)](https://github.com/manifesterio/mds)
[![Discord](https://img.shields.io/badge/discord-join%20chat-5865F2?logo=discord&logoColor=white)](https://discord.gg/bZkh2YNmxM)

MDS is an open source, diskless Kafka alternative written in Rust. It speaks the Kafka protocol and
keeps your data in S3-compatible object storage. Keep the Kafka clients you already use and point
them at MDS.

## Why MDS

- **Stateless brokers.** Any broker serves any partition. Add or remove one, and no data moves.
- **Object storage is the log.** A write is acknowledged only after it is stored in S3 and its
  offsets are committed.
- **Zone-aligned traffic.** Clients that name their zone read and write through a broker in that
  zone, and brokers never copy records to each other.
- **Metadata where you want it.** Offsets, topics and consumer groups live in a metadata store
  (Pulicat) that runs on DynamoDB, PostgreSQL or S3.
- **One binary.** `manifester` runs the broker and the metadata store. With metadata in S3 too, all
  you need is a bucket.

## Quick start

You need [Rust](https://rustup.rs), a C compiler, [Podman](https://podman.io) (or Docker), and the
command-line tools from [Kafka 3.9.1](https://archive.apache.org/dist/kafka/3.9.1/).

Start a local S3 server with a bucket named `mds`:

```sh
podman run -d --name mds-s3 -p 8333:8333 \
  docker.io/chrislusf/seaweedfs:4.56 mini -dir=/data -bucket=mds
```

Build MDS and run it. The `PULICAT_` settings are for the metadata store, which uses the same bucket
here:

```sh
cargo build --release --locked -p manifester

export PULICAT_BACKEND=s3 PULICAT_S3_BUCKET=mds PULICAT_S3_ENDPOINT=http://localhost:8333
export PULICAT_STATIC_ACCESS_KEY=dummy PULICAT_STATIC_SECRET_KEY=dummysecret
export PULICAT_META_TABLE=cluster-meta PULICAT_LOGLET_TABLE=cluster-log
export PULICAT_GROUPS_META_TABLE=groups-meta PULICAT_GROUPS_LOGLET_TABLE=groups-log
export MDS_S3_BUCKET=mds MDS_S3_ENDPOINT=http://localhost:8333
export MDS_STATIC_ACCESS_KEY=dummy MDS_STATIC_SECRET_KEY=dummysecret

ulimit -n 4096
target/release/manifester serve
```

In another terminal, from the Kafka folder, write some records and read them back:

```sh
bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic logs --partitions 3
seq 1 10 | bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic logs
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic logs \
  --group demo --from-beginning --max-messages 10
```

To clean up, stop MDS with Ctrl-C and run `podman rm -f mds-s3`.

## Run everything in containers

You need Docker, or Podman with `docker-compose` or with `podman-compose` 1.2 or newer, and 4 GB of
memory for them. This command builds MDS and starts one broker, the metadata store on DynamoDB Local,
and a local S3 server:

```sh
podman compose -f deploy/compose.yaml up -d --build
```

The first build takes several minutes. The broker then serves clients at `localhost:9092`. The quick
start uses the same port, so stop it first. In the first seconds the logs show errors, because the
metadata store restarts until its tables exist.

To put a load on the running broker, run the
[OpenMessaging Benchmark](https://github.com/openmessaging/benchmark). The script needs Python 3:

```sh
tools/benchmark-smoke.sh
```

For four minutes, one producer writes 2,000 records of 1 KiB a second to 4 partitions and one
consumer reads them. The script then prints the rates and the latencies. It fails if a write failed
or if the system did not keep up. The run shows that the system carries this load, not how much it
can carry.

To run the same system with TLS, make a self-signed certificate (this needs `openssl`), add a second
compose file, and tell the benchmark:

```sh
tools/make-tls-cert.sh
podman compose -f deploy/compose.yaml -f deploy/compose.tls.yaml up -d --build
TLS=1 tools/benchmark-smoke.sh
```

Clients then set `security.protocol=SSL` and trust `target/tls/cert.pem`.

To stop everything and delete its data, run `podman compose -f deploy/compose.yaml down -v`. With
Docker, use `docker compose` and `ENGINE=docker tools/benchmark-smoke.sh`.

## Kafka compatibility

MDS speaks the Kafka 3.9.1 wire protocol: produce, fetch, idempotent producers, classic consumer
groups, and topic and config administration.

**TLS:** give the broker a certificate chain and a private key as PEM files, in `MDS_KAFKA_TLS_CERT`
and `MDS_KAFKA_TLS_KEY` or with `manifester serve --tls-cert= --tls-key=`, and for an encrypted key
a passphrase file in `MDS_KAFKA_TLS_KEY_PASSPHRASE_FILE` or `--tls-key-passphrase-file=`. The one
listener then serves TLS only. It asks for no client certificate, a new certificate takes a restart,
and a run that ends closes its connections without a TLS close.

**Not served:** transactions, SASL, ACLs, quotas and the KIP-848 group protocol. Log compaction
(`cleanup.policy=compact`) is accepted but has no effect yet. See
[every API, version and config](docs/kafka/compatibility.md).

## MDS compared with Apache Kafka

| | MDS | Apache Kafka |
|---|---|---|
| **Storage** | Object storage. Brokers keep no records on disk | Broker disks, copied between brokers. Tiered storage can move older data out |
| **Serving a partition** | Any broker | The partition's leader. Followers can serve reads |
| **Scaling** | Add or remove a broker, and no data moves | Partitions are reassigned, and their data is copied |
| **Zone traffic** | Records stay in the client's zone when the client names it | Producers write to leaders in other zones, and replicas copy across zones |
| **Produce latency** | A batch of up to 250 ms, then an S3 write and a commit | Usually milliseconds |
| **Metadata** | Metadata store (Pulicat) on DynamoDB, PostgreSQL or S3 | KRaft controllers |
| **Retention** | By time or size, counted from when a broker stored the records | Yes |
| **TLS** | One listener, without client certificates | Several listeners, with client certificates |
| **Transactions, log compaction, SASL, ACLs** | No | Yes |

## How it works

```mermaid
flowchart TB
    subgraph A[Your Kafka clients]
        P[Producers]
        C[Consumers]
    end
    subgraph M[manifester]
        B[Brokers<br/>stateless]
        K[Metadata store<br/>Pulicat]
    end
    subgraph T[Your storage]
        S[(Object storage)]
        D[(DynamoDB, PostgreSQL<br/>or S3)]
    end
    P -->|produce| B
    C -->|fetch| B
    B <--->|records| S
    B <-->|offsets, topics, groups| K
    K <-->|replicated log| D
```

1. **Batch.** A broker gathers records from all its producers, across partitions, for up to 250 ms
   or 8 MiB.
2. **Store.** It writes them to object storage as one file.
3. **Commit.** One transaction in the metadata store (Pulicat) gives every partition in the file its
   offsets.
4. **Acknowledge.** Only then do the producers get their answer.

Readers never see an offset whose data is missing. If a broker dies between steps 2 and 3, the file
is never referenced and no producer was told it was written.

The metadata store, Pulicat, is part of this repo. It is a replicated key-value store that keeps its
log in DynamoDB, PostgreSQL or S3, after the [Delos](docs/pulicat/delos-virtual-consensus.md) design.
For the details, read the [broker design](docs/kafka/design.md) or the
[metadata store design](docs/pulicat/design-principles.md).

## Nothing to trust outside your account

Brokers, metadata and records all run on infrastructure you control. There are no license keys and
no telemetry.

## Testing

We run the test suites of franz-go, librdkafka and Kafka itself against MDS, and simulate whole
clusters while brokers crash, networks split and S3 fails. See the
[results and how to run them](tools/compat/README.md).

## Tradeoffs, and what's next

What you trade:

- **Latency.** Producers wait for the batch, the S3 write and the commit. If you need an answer in
  under 10 ms, use regular Kafka.
- **Disk-free brokers need a healthy store.** When object storage or the metadata backend is slow or
  down, so are writes.
- **Clocks.** Keep broker clocks synchronized, for example with NTP.

Coming next:

- File compaction, which merges small files so that old data takes fewer reads. Until then a file
  leaves the bucket only once every topic with records in it, or in an older file, has let them go.

The [plan](docs/kafka/plan.md) has the full order of work.

## Documentation

| To | Read |
|---|---|
| Configure a broker | [Roles and settings](docs/kafka/README.md#roles), [all variables](bin/manifester/src/config.rs) |
| Check a Kafka feature | [Compatibility with Kafka 3.9.1](docs/kafka/compatibility.md), [test results](tools/compat/README.md) |
| Monitor and operate it | [Operations guide](docs/pulicat/operations.md), [Grafana dashboard](deploy/grafana/pulicat.json) |
| Understand the design | [Broker](docs/kafka/design.md), [consumer groups](docs/kafka/groups.md), [metadata store (Pulicat)](docs/pulicat/design-principles.md) |
| Learn why it is this way | [Decisions](docs/kafka/decisions.md) |

## Development

[mise](https://mise.jdx.dev) installs the tools. On macOS, install Podman and Apple's command line
tools first.

```sh
mise trust && mise bootstrap --only packages,tools --yes
mise exec -- make check       # fast checks, tests and a short simulation
mise exec -- make check-all   # the whole workspace
mise exec -- make sim-kafka   # 1,000 simulated clusters
```

| Folder | What is in it |
|---|---|
| `bin/manifester` | The binary: roles and configuration |
| `kafka/` | The broker and the Kafka protocol |
| `pulicat/` | The metadata store (Pulicat) |
| `tests/` | Cluster simulation, conformance suite and end-to-end tests |
| `tools/` | Client test suites, stress test, local playgrounds and `mds-inspect` |

To try MDS in containers, run `tools/kafka-playground.sh up`. It starts S3, DynamoDB Local, Pulicat
and a broker, then `tools/kafka-playground.sh cli` opens a shell with the Kafka CLI. With
`TLS=1 tools/kafka-playground.sh up`, the broker serves TLS only. To look at
what the broker stored, `tools/kafka-playground.sh scan cluster` lists every key with its value
decoded, and `log cluster` shows the log entries underneath. Both run `mds-inspect`
(`tools/inspect`), a debugging tool that is not shipped with MDS.

Found a bug? [Open an issue](https://github.com/manifesterio/mds/issues). Before you change code,
read the [conventions](docs/kafka/conventions.md).

## License

MDS is licensed under the [Apache License 2.0](LICENSE).

Apache®, Apache Kafka® and Kafka® are trademarks of the Apache Software Foundation. MDS is not
affiliated with or endorsed by the Apache Software Foundation.
