# Kafka on pulicat

The Kafka-compatible system lives beside pulicat in this repository and builds into one binary,
`manifester`, whose process runs the roles it is told to.

Documents: [decisions.md](decisions.md) (K1, K2, …), [design.md](design.md) (how the broker keeps
its state in pulicat), [plan.md](plan.md) (the order of work, starting with the E12 gates) and
[conventions.md](conventions.md).

## Layout

| folder | package | what it is |
|---|---|---|
| `kafka/proto` | `mds-kafka-proto` | the controller's gRPC API (`.proto` inside) |
| `kafka/protocol` | `mds-kafka-protocol` | the Kafka wire protocol (placeholder) |
| `kafka/controller/core` | `mds-kafka-controller-core` | the controller as a sans-IO state machine (placeholder) |
| `kafka/controller/server` | `mds-kafka-controller-server` | the controller's gRPC service |
| `kafka/broker/core` | `mds-kafka-broker-core` | the broker as a sans-IO state machine (placeholder) |
| `kafka/broker/storage` | `mds-kafka-broker-storage` | the broker's partition storage (placeholder) |
| `kafka/broker/server` | `mds-kafka-broker-server` | the broker process side: registers with the controller |
| `kafka/sim` | `mds-kafka-sim` | deterministic simulation (placeholder) |
| `bin/manifester` | `manifester` | the process: roles, configuration, the `manifester` command |
| `tests/e2e` | `manifester-e2e` | end-to-end tests of the process on real pulicat backends |

## Roles

`manifester serve [--roles=controller,broker]` runs the controller, a broker, or both
(`MANIFESTER_ROLES`, default both). The controller role also runs pulicat inside the process. A
broker always reaches the controller over gRPC on TCP, also when both run in one process; a broker
without a controller in its process needs `MDS_CONTROLLER_ADDR`. The variables are listed in
`bin/manifester/src/config.rs`.

## Boundary with pulicat

The controller reaches pulicat only through `pulicat-proto`, over an in-process gRPC channel
(`pulicat_proto::in_process`). `mds-kafka-controller-server` links no other pulicat crate, the
other kafka crates link none, and only `manifester` links `pulicat-server`. `tools/check-deps.sh`
enforces this. Conventions for the code are in [conventions.md](conventions.md).
