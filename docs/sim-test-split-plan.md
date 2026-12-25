# Split the simulation and test god files

This plan changes structure. It does not change simulation behavior, seed hashes, or product APIs.

`deslop-please` was run on this workspace on 2026-12-23. It reported 71 errors. The only long file in this plan's scope is `pulicat/sim/tests/replica_world.rs` at 3430 lines. The other files named earlier are under the 2000-line long-file limit. A file split is allowed only when it removes a Fowler smell and does not add a deslop error.

Out of scope: `pulicat/core`, Kafka broker source, vendored `kafka/protocol`, Kafka broker tests, and the `mds_kafka_sim` module cycle. Those need their own plans.

## What deslop reported

Command: `deslop-please` from `/Users/arun.lakshman/workspace/manifester/macro/mds`.

| lint | count |
|---|---|
| field-leak | 52 |
| long-file | 6 |
| tangle | 5 |
| shallow-module | 3 |
| wide-directory | 3 |
| module-cycle | 2 |
| total | 71 |

Long files:

- `kafka/protocol/tests/it/decode.rs` 6115, vendored
- `kafka/protocol/tests/it/encode.rs` 4232, vendored
- `pulicat/sim/tests/replica_world.rs` 3430, in scope
- `kafka/protocol/src/lib.rs` 3223, vendored
- `kafka/protocol/tests/it/snappy.rs` 2700, vendored
- `kafka/protocol/src/record/deflated.rs` 2283, vendored

Findings that constrain this plan:

- `Harness::sim` and `Harness::world` are public fields. Cluster sim reads them.
- `World` in `pulicat/server-sim/src/harness.rs` leaks `meta`, `loglets`, `counters`, `bugs`, `hooks`, `skew`, `lone_skew`, `snapshots`, and `admin_wake`.
- `Proxy::recorder` is read in 6 places inside `proxy.rs`.
- `Catalog` leaks `ids`, `names`, and `topics` to the catalog checkers.
- `BrokerHost` leaks `closing` and `faults` to `world.rs`.

A mechanical split of `harness.rs` or `proxy.rs` would turn same-module field reads into cross-module field leaks. Deslop would report more errors. Those splits wait until the fields are hidden behind methods.

## Fowler rules for every PR

- Wear one hat. A refactoring PR does not change behavior.
- Keep the pin green before the next move.
- Make one structural change per PR.
- Prefer Extract Class when a type owns its own data. Do not scatter one type's fields across sibling modules.
- Do not rename and move in the same step.
- If a move needs a wider field, stop and hide the field behind a method first.

## Landing order

1. `pin` records trunk hashes, timings, and the deslop baseline of 71.
2. `replica-world` extracts the replica-world test into types that own their data.
3. `harness-fields` hides the leaked `Harness` and `World` fields behind methods.
4. `proxy-fields` hides `Proxy::recorder` behind methods.
5. `harness` splits `harness.rs` only after `harness-fields`.
6. `proxy` splits `proxy.rs` only after `proxy-fields`.

`cluster-checkers`, `fetched`, and `smaller-worlds` are still deferred. `replica-check` was split after the first draft because `replica_check.rs` still mixed the ledger, the reference model, and the watch. Deslop does not flag the remaining files as long files.

## Dependency graph

`pin` branches from trunk. Every later PR waits for `pin`.

`replica-world` and `harness-fields` touch different crates. After `pin`, they may branch from trunk in parallel.

`proxy-fields` may branch from trunk after `pin`. It does not wait for `harness-fields`.

`harness` waits for `harness-fields`.

`proxy` waits for `proxy-fields`.

No PR changes a product interaction. The review-gated set is empty.

## Shared verification

Measure these on trunk during `pin`, then again on each later PR.

Live pin, Pulicat replica world:

```
SIM_SEEDS=2 cargo test -p pulicat-sim --test replica_world -- --nocapture
```

Pass: exit 0, and the seed 0 and seed 1 hashes match trunk.

Live pin, Pulicat server sim:

```
SIM_SEEDS=2 cargo test -p pulicat-server-sim --test server_sim -- --nocapture
```

Pass: exit 0, and the printed seed hashes match trunk.

Live pin, cluster sim:

```
CLUSTER_SIM_SEED=1 cargo test -p manifester-cluster-sim --test it -- one_seed --nocapture
```

Pass: exit 0, and the printed `trace` hash matches trunk.

Unit pin:

```
make check
```

Pass: exit 0.

Deslop pin:

```
deslop-please
```

Pass: the error count is 71 or lower, and the PR adds no new error in the files it touched. A split that raises the count fails.

Perf pin: wall time of the live command for the crate that PR touched. Measure trunk first. Fail if the PR time is more than 20 percent above the trunk time on the same machine.

## pin

Depends on: nothing.

Files it may touch:

- `pulicat/sim/tests/replica_world.rs`
- `pulicat/server-sim/tests/server_sim.rs`
- `docs/sim-test-split-plan.md`

The one change: add an env-gated print of the seed hash for seeds 0 and 1 in the Pulicat sim tests that do not already print one. Cluster sim already prints the hash when `CLUSTER_SIM_SEED` is set.

Result you see: the live pin commands print a hash line for each seed.

Verification:

- [x] Unit: `make check` passes.
- [x] Live: each live pin command prints the hashes and exits 0.
- [x] Deslop: `deslop-please` still reports 71 errors.
- [x] Perf: record trunk wall time of each live pin command under `## Trunk baseline`.
- [x] Write the trunk hashes into `## Trunk baseline`.

## replica-world

Depends on: `pin`.

Files it may touch:

- `pulicat/sim/tests/replica_world.rs`
- `pulicat/sim/tests/replica_world/main.rs`
- `pulicat/sim/tests/replica_world/plan.rs`
- `pulicat/sim/tests/replica_world/client.rs`
- `pulicat/sim/tests/replica_world/admin.rs`
- `pulicat/sim/tests/replica_world/cluster.rs`
- `pulicat/sim/tests/replica_world/check.rs`
- `pulicat/sim/tests/replica_world/run.rs`

The one change: extract the 3430-line test into types that own their data.

- `plan.rs` owns the horizon, fault config, snapshot plan, and extend plan.
- `client.rs` owns client workload state and transaction generation.
- `admin.rs` owns snapshot and trim jobs.
- `cluster.rs` owns replica stepping, routing, and the `World` impl.
- `check.rs` owns `Invariants`.
- `run.rs` owns `run_seed` and `Outcome`.
- `main.rs` owns the tests.

Do not keep `Cluster` as one bag of fields with methods spread across sibling modules. That would make those fields visible outside `Cluster` and add field-leak errors.

Result you see: `replica_world.rs` is gone. The test binary is still named `replica_world`. `deslop-please` no longer reports `replica_world.rs` as a long file. No file in `replica_world/` is over 2000 lines. The directory holds at most 15 entries.

Verification:

- [x] Unit: `cargo test -p pulicat-sim --test replica_world` passed, 14 tests. Later `make check` on the finished split tree also passed.
- [x] Live: seed 0 stayed `668c8f5c3cad421b` and seed 1 stayed `26eab2deeff66e49`.
- [x] Deslop: `deslop-please pulicat-sim` reports ok. `replica_world.rs` is gone.
- [x] Perf: the pin test finished in 0.07s, against 0.06s on trunk.

## harness-fields

Depends on: `pin`.

Files it may touch:

- `pulicat/server-sim/src/harness.rs`
- `pulicat/server-sim/src/scenario.rs`
- `pulicat/server-sim/src/lib.rs`
- `pulicat/server-sim/examples/explore.rs`
- `tests/cluster-sim/src/world.rs`
- `tests/cluster-sim/src/world/extract.rs`

The one change: hide the leaked `Harness` and `World` fields behind methods. Callers use the methods. Public names stay, except the field reads that deslop named.

Result you see: `deslop-please` no longer reports those `Harness` and `World` field leaks.

Verification:

- [x] Unit: `make check` passes after rustfmt and the cluster-sim clippy fixes.
- [x] Live: server-sim seeds stayed `888c55001b2aef31` and `a5ed11dfdce36492`. Cluster-sim seed 1 stayed `acaacc73a60fdb93`.
- [x] Deslop: the named `Harness` and `World` leaks are gone. Workspace count is 58.
- [x] Perf: the server-sim pin test finished in 0.65s, the same as trunk.

## proxy-fields

Depends on: `pin`.

Files it may touch:

- `tests/cluster-sim/src/world/proxy.rs`

The one change: hide `Proxy::recorder` behind methods on `Proxy`.

Result you see: `deslop-please` no longer reports `Proxy::recorder`.

Verification:

- [x] Unit: `make check` passes.
- [x] Live: cluster-sim seed 1 trace stayed `acaacc73a60fdb93`.
- [x] Deslop: `Proxy::recorder` is gone. The workspace count is 69, which also includes unfinished harness-fields edits.
- [x] Perf: the live command finished in 1.88s, against 1.82s on trunk.

## harness

Depends on: `harness-fields`.

Files it may touch:

- `pulicat/server-sim/src/harness.rs`
- `pulicat/server-sim/src/harness/world.rs`
- `pulicat/server-sim/src/harness/client.rs`
- `pulicat/server-sim/src/lib.rs`

The one change: move `World` into `world.rs` and `Client` into `client.rs`. `Action`, `Harness`, and the public re-exports stay.

Result you see: `tests/cluster-sim` still compiles against the harness API. `harness.rs` is under 2000 lines. Deslop reports no new field leak from the split.

Verification:

- [x] Unit: `make check` passes. `server_sim` ran 21 tests.
- [x] Live: server-sim seeds stayed `888c55001b2aef31` and `a5ed11dfdce36492`. Cluster-sim seed 1 stayed `acaacc73a60fdb93`.
- [x] Deslop: workspace count stayed 58. No new field leak from the split.
- [x] Perf: the server-sim pin test finished in 0.65s, the same as trunk.

## proxy

Depends on: `proxy-fields`.

Files it may touch:

- `tests/cluster-sim/src/world/proxy.rs`
- `tests/cluster-sim/src/world/proxy/faults.rs`
- `tests/cluster-sim/src/world/proxy/plant.rs`
- `tests/cluster-sim/src/world/proxy/notes.rs`
- `tests/cluster-sim/src/world.rs`

The one change: keep forwarding and the `Kv` impl in `proxy.rs`. Move fault timing, planted bugs, and history notes into modules that call `Proxy` methods.

Result you see: `world.rs` still declares `mod proxy`. Deslop reports no new field leak from the split.

Verification:

- [x] Unit: `make check` passes.
- [x] Live: cluster-sim seed 1 trace stayed `acaacc73a60fdb93`.
- [x] Deslop: workspace count stayed 58. `Process::registering` and `Process::last_beat_ms` are not new errors.
- [x] Perf: the cluster-sim pin test finished in 1.78s, against 1.82s on trunk.

## replica-check

Depends on: `replica-world`.

Files it may touch:

- `pulicat/sim/src/replica_check.rs`
- `pulicat/sim/src/replica_check/ledger.rs`
- `pulicat/sim/src/replica_check/model.rs`
- `pulicat/sim/src/replica_check/scan.rs`
- `pulicat/sim/src/replica_check/watch.rs`

The one change: move `ReplicaLedger`, `RefModel`, and `ReplicaWatch` into modules that own their data. Scan helpers move with the scan page. The parent keeps the snapshot, the violation types, and the public checks.

Result you see: `replica_check.rs` is 170 lines. `lib.rs` still re-exports the same public names. Deslop reports no new error from the split.

Verification:

- [x] Unit: `make check` passes. `replica_world` ran 14 tests. `server_sim` ran 21 tests.
- [x] Live: replica-world seeds stayed `668c8f5c3cad421b` and `26eab2deeff66e49`. Server-sim seeds stayed `888c55001b2aef31` and `a5ed11dfdce36492`. Cluster-sim seed 1 stayed `acaacc73a60fdb93`.
- [x] Deslop: workspace count stayed 58. No finding names `replica_check`.
- [ ] `make check-all` has not been rerun after this split.

## Trunk baseline

Fill this in during `pin`. Leave it empty until those runs exist.

- deslop error count: 71 on 2026-12-23, before `pin`
- replica_world seed 0 hash: `668c8f5c3cad421b`
- replica_world seed 1 hash: `26eab2deeff66e49`
- replica_world live seconds: 14.91 wall, including the first compile. The test itself finished in 0.06s.
- server_sim seed 0 hash: `888c55001b2aef31`
- server_sim seed 1 hash: `a5ed11dfdce36492`
- server_sim live seconds: 115.42 wall, including compile. The test itself finished in 0.65s.
- cluster-sim seed 1 trace: `acaacc73a60fdb93`
- cluster-sim live seconds: 173.30 wall, including compile. The test itself finished in 1.82s.

## What stays unproven until execution

- The trunk hashes and timings above.
- Whether Extract Class in `replica-world` can hide every `Cluster` field.
- Whether hiding `Harness` and `World` fields needs a public method that cluster sim can call.
