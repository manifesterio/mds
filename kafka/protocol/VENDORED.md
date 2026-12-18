# Vendored from solace-nisshi

| | |
|---|---|
| Upstream | solace-nisshi (https://github.com/nisshi-io/solace-nisshi), Apache-2.0 |
| Commit | `79591eb0d4eea86bcea129e837d7086c08ca878d` |
| Copied on | 2026-12-06 |
| `nisshi-sans-io/` | `kafka/protocol/` (package `mds-kafka-protocol`) |
| `nisshi-model/` | `kafka/protocol-model/` (package `mds-kafka-protocol-model`) |

Both crates are excluded from the `kafka` line budget (`tools/loc.sh`). Every per-file license
header is unchanged. `LICENSE` and `README.md` are copies of upstream's root files (upstream has
them as symlinks to `../LICENSE` and `../README.md`). `NOTICE` is upstream's text plus one line
saying the code was copied and trimmed. Both crates keep their own `[lints]` tables.

Not copied: `AGENTS.md` files, `target/`, fuzz targets (fuzzing is not part of the copy).

## Reproduce the diff

```sh
U=/path/to/solace-nisshi   # checked out at 79591eb0d4eea86bcea129e837d7086c08ca878d
diff -ru -x AGENTS.md -x target -x LICENSE -x README.md -x NOTICE -x VENDORED.md $U/nisshi-sans-io kafka/protocol
diff -ru -x target -x LICENSE -x README.md -x NOTICE $U/nisshi-model kafka/protocol-model
```

## Changes

Removed files:

- `src/input.rs` (the only user of `rama` in the library).
- `src/bin/bench.rs`, `src/bin/bench_produce_v11.rs` (benchmark binaries; `clap`).
- `tests/it/common/mod.rs` (only held `init_tracing`, which wrote a log file to `../logs`).
- Not copied: `AGENTS.md`.

Edited files:

- `build.rs`: deleted the `let matchers = ...collect::<Vec<_>>();` block that generated
  `rama::matcher::Matcher` impls, and the `#(#matchers)*` line that used it; `nisshi_model` paths
  renamed to `mds_kafka_protocol_model` (see Cargo.toml below).
- `src/lib.rs`: removed `mod input;`, the `pub use input::{...}` re-export, the
  `tracing_subscriber::filter::ParseError` import, the `Error::ParseFilter` variant and its
  `From<ParseError>` impl; `nisshi_model` renamed to `mds_kafka_protocol_model`; doctests
  `nisshi_sans_io::` renamed to `mds_kafka_protocol::`.
- `src/de.rs`, `src/ser.rs`: `nisshi_model` renamed to `mds_kafka_protocol_model`. The model crate's
  generated code names itself by its own crate name (`CARGO_CRATE_NAME`), so a dependency rename
  cannot keep the old path working.
- `src/record.rs`, `src/record/codec.rs`, `src/record/deflated.rs`, `src/record/inflated.rs`: in the
  `#[cfg(test)]` modules, removed `init_tracing` (a `tracing_subscriber` writing to `../logs`), its
  calls, and the imports only it used; `record.rs` also has the doctest rename.
- `src/lib.rs` (`Frame::maximum_allocation_size`), `src/record/codec.rs` (`size_in_bytes`),
  `src/record/deflated.rs` (`Frame::size_in_bytes`), `src/primitive/varint.rs` (`VarInt::decode`,
  `LongVarInt::decode`): `#[instrument(skip_all, ret)]` became
  `#[instrument(level = "debug", skip_all, ret)]`. `ret` logs at the span's level, which was INFO,
  so every response (and every record batch and varint) wrote a line at INFO. These are the only
  `ret` or `err` attributes and INFO events on the request and response path; `consumer.rs`'s
  `next_action` keeps its INFO `ret` because the broker does not use the consumer state machine.
- `src/record/deflated.rs` (`TryFrom<Bytes> for Batch`): an entry of a record set whose magic byte
  is 0 or 1 (a message of format 0 or 1) is read as a batch that holds only its offset, length and
  magic, with no producer and no attributes, as Kafka 3.9.1 reads one before it refuses it; upstream
  read it as a format-2 batch, which failed under 61 bytes and otherwise took header fields from the
  message's bytes. A CRC that does not match is logged at DEBUG, not ERROR. New constant
  `MAGIC_OFFSET`, new private function `Batch::legacy`.
- `src/lib.rs` (`snappy_decompress_block`): a snappy block that does not decompress is logged at
  DEBUG, not ERROR; the `error` import went with it. A client chooses what it sends, so a bad batch
  must not make the broker log an error each time.
- `tests/it/batch.rs`: two tests that a bad CRC and a cut snappy block log nothing at WARN or above.
- `tests/it/main.rs`: removed `mod common;`.
- `tests/it/*.rs` (`add_partitions_to_txn`, `batch`, `codec`, `consumer`, `create_topics`, `decode`,
  `describe_configs`, `describe_topic_partitions`, `encode`, `fetch`, `fetch_response`,
  `find_coordinator`, `mandatory_field_encoding`, `mandatory_sequence_encoding`,
  `response_length_bound`, `snappy`, `version`): removed the `init_tracing` import and calls.
- `tests/it/*.rs` (`api`, `decode_error_log`, `doctest`, `gap6`, `proptest`, `redact`, `topic`,
  `topic_config`, and the files above): `nisshi_sans_io` renamed to `mds_kafka_protocol`;
  `nisshi_model` renamed to `mds_kafka_protocol_model` where used. `redact.rs` and `topic_config.rs`
  keep their log-capturing subscribers (they test that secrets stay out of logs and that deprecation
  warnings are logged once), so `tracing-subscriber` stays as a dev-dependency.
- `benches/decode_bench.rs`: `nisshi_sans_io` renamed to `mds_kafka_protocol`.
- All edited Rust files: reformatted by `cargo fmt` (import order after the renames, blank lines left
  by deleted lines).
- `Cargo.toml` (`mds-kafka-protocol`): package name, `license = "Apache-2.0"`, `version = "0.1.0"`,
  `edition = "2024"`, `publish = false`; `.workspace = true` entries replaced by explicit versions
  (the versions in upstream's `Cargo.lock`); the dependency on the model crate is
  `mds-kafka-protocol-model` by path; removed `rama`, `clap` and `tracing-subscriber` from
  `[dependencies]`; `tracing-subscriber` (upstream version and features) added to
  `[dev-dependencies]`. The `[lints]` tables are upstream's. Features `arbitrary` and `diagnostics`
  and the `decode_bench` bench are kept.
- `Cargo.toml` (`mds-kafka-protocol-model`): package name, `license = "Apache-2.0"`, version, edition,
  `publish = false`; `[lints] workspace = true` replaced by upstream's workspace lint tables, copied;
  dependencies with explicit versions.
