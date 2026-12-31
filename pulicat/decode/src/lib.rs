//! Turns stored values into readable JSON: the chain record and log entries of a virtual table,
//! from their bytes or from hex text, one line per value. `pulicat decode` and the `mds-inspect`
//! debugging tool use it.
use pulicat_core::{
    Chain, Condition, DataEntry, Entry, EntryV, Garbage, GarbageItem, LogletConfig, Op,
    SealedSegment, SnapshotLocation, SnapshotManifest, Txn, decode_chain, decode_entry,
};
use serde_json::{Value, json};
use std::io::{BufRead, Write};

/// Which stored record a line holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Chain,
    Entry,
}

impl Kind {
    /// `chain` or `entry`; `None` for any other name.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "chain" => Some(Self::Chain),
            "entry" => Some(Self::Entry),
            _ => None,
        }
    }
}

/// A byte string as JSON: text when it is valid UTF-8 without control characters, else
/// `{"hex":"…"}`.
#[must_use]
pub fn bytes_json(bytes: &[u8]) -> Value {
    match std::str::from_utf8(bytes) {
        Ok(text) if !text.chars().any(char::is_control) => Value::String(text.to_string()),
        _ => json!({ "hex": to_hex(bytes) }),
    }
}

fn to_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// Parses one hex line: whitespace trimmed, optional `\x` or `0x` prefix, either case.
///
/// # Errors
/// The line has an odd number of digits or a character that is not a hex digit.
pub fn parse_hex(line: &str) -> Result<Vec<u8>, String> {
    let trimmed = line.trim();
    let digits = trimmed
        .strip_prefix("\\x")
        .or_else(|| trimmed.strip_prefix("0x"))
        .unwrap_or(trimmed);
    if !digits.len().is_multiple_of(2) {
        return Err("hex has an odd number of digits".to_string());
    }
    digits
        .as_bytes()
        .chunks(2)
        .map(|pair| {
            let hi = char::from(pair[0]).to_digit(16);
            let lo = char::from(pair[1]).to_digit(16);
            match (hi, lo) {
                (Some(h), Some(l)) => u8::try_from(h * 16 + l).map_err(|e| e.to_string()),
                _ => Err("not hex".to_string()),
            }
        })
        .collect()
}

/// Where a loglet lives, as JSON.
#[must_use]
pub fn config_json(config: &LogletConfig) -> Value {
    match config {
        LogletConfig::S3 { bucket, prefix } => {
            json!({ "s3": { "bucket": bucket.as_str(), "prefix": prefix.as_str() } })
        }
        LogletConfig::Dynamo { table } => json!({ "dynamo": { "table": table.as_str() } }),
        LogletConfig::Postgres { table } => json!({ "postgres": { "table": table.as_str() } }),
    }
}

fn sealed_json(s: &SealedSegment) -> Value {
    json!({
        "loglet": s.loglet().get(),
        "config": config_json(s.config()),
        "start": s.start().get(),
        "end": s.end().get(),
    })
}

fn location_json(at: &SnapshotLocation) -> Value {
    json!({ "bucket": at.bucket.as_str(), "prefix": at.prefix.as_str() })
}

fn manifest_json(m: &SnapshotManifest) -> Value {
    json!({
        "id": m.id().get(),
        "covers": m.covers().get(),
        "location": location_json(m.at()),
        "bytes": m.bytes(),
        "parts": m.parts(),
        "checksum": format!("{:016x}", m.checksum().get()),
    })
}

/// Milliseconds since the Unix epoch as UTC `YYYY-MM-DD HH:MM:SS`.
fn utc_text(ms: u64) -> String {
    let secs = ms / 1000;
    let (days, rem) = (secs / 86_400, secs % 86_400);
    // Civil date from a day count (proleptic Gregorian, days since 1970-01-01).
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

fn garbage_json(g: &Garbage) -> Value {
    let item = match g.item() {
        GarbageItem::Loglet(s) => json!({ "loglet": sealed_json(s) }),
        GarbageItem::Snapshot { id, at } => {
            json!({ "snapshot": { "id": id.get(), "location": location_json(at) } })
        }
    };
    json!({
        "item": item,
        "since_unix_ms": g.since().get(),
        "since": utc_text(g.since().get()),
        "deleting": g.deleting(),
    })
}

/// A chain record as JSON: its sealed and open segments, snapshot and garbage.
#[must_use]
pub fn chain_json(chain: &Chain) -> Value {
    let tail = chain.tail();
    json!({
        "version": chain.version().get(),
        "sealed": chain.sealed().iter().map(sealed_json).collect::<Vec<_>>(),
        "tail": {
            "loglet": tail.loglet().get(),
            "config": config_json(tail.config()),
            "start": tail.start().get(),
        },
        "snapshot": chain.snapshot().map_or(Value::Null, manifest_json),
        "garbage": chain.garbage().iter().map(garbage_json).collect::<Vec<_>>(),
    })
}

fn condition_json(cond: Option<&Condition>) -> Value {
    match cond {
        None => Value::Null,
        Some(Condition::Exists) => json!("exists"),
        Some(Condition::NotExists) => json!("not_exists"),
        Some(Condition::VersionEq(v)) => {
            json!({ "version_eq": { "pos": v.pos().get(), "idx": v.idx() } })
        }
    }
}

fn op_json(op: &Op) -> Value {
    match op {
        Op::Put { key, value, cond } => json!({
            "kind": "put",
            "key": bytes_json(key.as_bytes()),
            "value": bytes_json(value.as_bytes()),
            "cond": condition_json(cond.as_ref()),
        }),
        Op::Delete { key, cond } => json!({
            "kind": "delete",
            "key": bytes_json(key.as_bytes()),
            "cond": condition_json(cond.as_ref()),
        }),
        Op::Check { key, cond } => json!({
            "kind": "check",
            "key": bytes_json(key.as_bytes()),
            "cond": condition_json(Some(cond)),
        }),
        Op::Append {
            key,
            value,
            n,
            also,
            put_if,
        } => {
            let mut op = json!({
                "kind": "append",
                "key": bytes_json(key.as_key().as_bytes()),
                "value": bytes_json(value.as_bytes()),
                "n": n.get(),
            });
            if !also.is_empty() {
                op["also"] = also
                    .iter()
                    .map(|(k, n)| json!({ "key": bytes_json(k.as_key().as_bytes()), "n": n.get() }))
                    .collect();
            }
            if !put_if.is_empty() {
                op["put_if"] = put_if
                    .iter()
                    .map(|p| {
                        json!({
                            "key": bytes_json(p.key.as_bytes()),
                            "cond": condition_json(Some(&p.cond)),
                            "value": bytes_json(p.value.as_bytes()),
                        })
                    })
                    .collect();
            }
            op
        }
    }
}

fn txn_json(txn: &Txn) -> Value {
    json!({
        "txn_id": bytes_json(&txn.id().get()),
        "ops": txn.ops().iter().map(op_json).collect::<Vec<_>>(),
    })
}

fn data_entry_json(entry: &DataEntry) -> Value {
    let batch = entry.batch();
    json!({
        "data": {
            // The replica id is 128 bits, wider than a JSON number can carry exactly.
            "batch": { "replica": batch.replica().get().to_string(), "seq": batch.seq() },
            "txns": entry.txns().iter().map(txn_json).collect::<Vec<_>>(),
        }
    })
}

/// A log entry as JSON: the batch and every transaction's ops, or the seal marker.
#[must_use]
pub fn entry_json(entry: &EntryV) -> Value {
    match entry {
        EntryV::V1(Entry::Data(data)) => data_entry_json(data),
        EntryV::V1(Entry::Seal) => json!({ "seal": {} }),
    }
}

/// One input line to one output value.
///
/// # Errors
/// A line that is not hex or does not decode as `kind` gives `{"error":…}`.
pub fn line_json(kind: Kind, line: &str) -> Result<Value, Value> {
    let fail = |message: String| json!({ "error": message });
    let bytes = parse_hex(line).map_err(fail)?;
    match kind {
        Kind::Chain => decode_chain(&bytes)
            .map(|c| chain_json(&c))
            .map_err(|e| fail(format!("cannot decode chain: {e:?}"))),
        Kind::Entry => decode_entry(&bytes)
            .map(|e| entry_json(&e))
            .map_err(|e| fail(format!("cannot decode entry: {e:?}"))),
    }
}

/// Decodes every non-empty line of `input` to a line of JSON on `output`. Returns whether every
/// line decoded.
///
/// # Errors
/// Reading `input` or writing `output` failed.
pub fn run<R: BufRead, W: Write>(kind: Kind, input: R, mut output: W) -> std::io::Result<bool> {
    let mut all_ok = true;
    for line in input.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let value = line_json(kind, &line).unwrap_or_else(|err| {
            all_ok = false;
            err
        });
        writeln!(output, "{value}")?;
    }
    Ok(all_ok)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pulicat_core::{
        BatchId, ChainVersion, Garbage, GarbageItem, Key, LogPos, LogletId, OpenSegment, ReplicaId,
        SealedSegment, SnapshotChecksum, SnapshotId, SnapshotLocation, SnapshotManifest, TableName,
        TxnId, Value as StoreVal, Version, WallTime, encode_chain, encode_entry,
    };

    fn pg(table: &str) -> LogletConfig {
        LogletConfig::Postgres {
            table: TableName::try_from(table.to_string()).unwrap(),
        }
    }
    fn hex(bytes: &[u8]) -> String {
        to_hex(bytes)
    }

    #[test]
    fn chain_decodes_to_json() {
        let sealed =
            SealedSegment::new(LogletId::new(1), pg("demo"), LogPos::new(0), LogPos::new(4))
                .unwrap();
        let tail = OpenSegment::new(LogletId::new(2), pg("demo2"), LogPos::new(4));
        let chain = Chain::new(ChainVersion::new(2), vec![sealed], tail).unwrap();
        let line = hex(&encode_chain(&chain).unwrap());
        let got = line_json(Kind::Chain, &line).unwrap();
        let want = json!({"version":2,"sealed":[{"loglet":1,"config":{"postgres":{"table":"demo"}},"start":0,"end":4}],"tail":{"loglet":2,"config":{"postgres":{"table":"demo2"}},"start":4},"snapshot":null,"garbage":[]});
        assert_eq!(got, want);
    }

    #[test]
    fn chain_with_snapshot_and_garbage_decodes_to_json() {
        let s3 = |prefix: &str| SnapshotLocation {
            bucket: "bkt".to_string().try_into().unwrap(),
            prefix: prefix.to_string().try_into().unwrap(),
        };
        let old =
            SealedSegment::new(LogletId::new(1), pg("a"), LogPos::new(0), LogPos::new(4)).unwrap();
        let kept =
            SealedSegment::new(LogletId::new(2), pg("b"), LogPos::new(4), LogPos::new(9)).unwrap();
        let tail = OpenSegment::new(LogletId::new(3), pg("c"), LogPos::new(9));
        let manifest = SnapshotManifest::new(
            SnapshotId::new(5),
            LogPos::new(6),
            s3("p/5"),
            1234,
            2,
            SnapshotChecksum::new(0xab),
        );
        let garbage = vec![
            Garbage::new(
                GarbageItem::Loglet(old),
                WallTime::new(1_700_000_000_000),
                false,
            ),
            Garbage::new(
                GarbageItem::Snapshot {
                    id: SnapshotId::new(4),
                    at: s3("p/4"),
                },
                WallTime::new(0),
                true,
            ),
        ];
        let chain = Chain::with_parts(
            ChainVersion::new(7),
            vec![kept],
            tail,
            Some(manifest),
            garbage,
        )
        .unwrap();
        let line = hex(&encode_chain(&chain).unwrap());
        let got = line_json(Kind::Chain, &line).unwrap();
        assert_eq!(
            got["snapshot"],
            json!({"id":5,"covers":6,"location":{"bucket":"bkt","prefix":"p/5"},"bytes":1234,"parts":2,"checksum":"00000000000000ab"})
        );
        assert_eq!(
            got["garbage"],
            json!([
                {"item":{"loglet":{"loglet":1,"config":{"postgres":{"table":"a"}},"start":0,"end":4}},
                 "since_unix_ms":1_700_000_000_000u64,"since":"2023-11-14 22:13:20","deleting":false},
                {"item":{"snapshot":{"id":4,"location":{"bucket":"bkt","prefix":"p/4"}}},
                 "since_unix_ms":0,"since":"1970-01-01 00:00:00","deleting":true}
            ])
        );
    }

    #[test]
    fn utc_text_handles_leap_days() {
        assert_eq!(utc_text(951_782_400_000), "2000-02-29 00:00:00");
        assert_eq!(utc_text(1_709_251_199_999), "2024-02-29 23:59:59");
    }

    #[test]
    fn configs_render() {
        let s3 = LogletConfig::S3 {
            bucket: "my-bucket".to_string().try_into().unwrap(),
            prefix: "a/b".to_string().try_into().unwrap(),
        };
        assert_eq!(
            config_json(&s3),
            json!({"s3":{"bucket":"my-bucket","prefix":"a/b"}})
        );
        let dynamo = LogletConfig::Dynamo {
            table: "t".to_string().try_into().unwrap(),
        };
        assert_eq!(config_json(&dynamo), json!({"dynamo":{"table":"t"}}));
    }

    fn data_entry() -> EntryV {
        let key = |s: &str| Key::try_from(s.as_bytes().to_vec()).unwrap();
        let put = Op::Put {
            key: key("k1"),
            value: StoreVal::try_from(b"v1".to_vec()).unwrap(),
            cond: Some(Condition::VersionEq(Version::new(LogPos::new(5), 2))),
        };
        let del = Op::Delete {
            key: key("k2"),
            cond: None,
        };
        let check = Op::Check {
            key: key("k3"),
            cond: Condition::NotExists,
        };
        let exists = Op::Delete {
            key: key("k4"),
            cond: Some(Condition::Exists),
        };
        let txn = Txn::new(
            TxnId::new(*b"0123456789abcdef"),
            vec![put, del, check, exists],
        )
        .unwrap();
        EntryV::V1(Entry::Data(
            DataEntry::new(BatchId::new(ReplicaId::new(7), 3), vec![txn]).unwrap(),
        ))
    }

    #[test]
    fn append_shows_its_extra_counters_and_conditional_puts() {
        use pulicat_core::{CounterKey, PutIf};
        use std::num::NonZeroU64;
        let key = |s: &str| Key::try_from(s.as_bytes().to_vec()).unwrap();
        let counter = |s: &str| CounterKey::try_from(s.as_bytes().to_vec()).unwrap();
        let val = |s: &str| StoreVal::try_from(s.as_bytes().to_vec()).unwrap();
        let n = |v: u64| NonZeroU64::new(v).unwrap();
        let entry = |op: Op| {
            let txn = Txn::new(TxnId::new(*b"0123456789abcdef"), vec![op]).unwrap();
            let data = DataEntry::new(BatchId::new(ReplicaId::new(7), 3), vec![txn]).unwrap();
            line_json(
                Kind::Entry,
                &hex(&encode_entry(&EntryV::V1(Entry::Data(data))).unwrap()),
            )
            .unwrap()
        };
        let plain = entry(Op::Append {
            key: counter("c"),
            value: val("v"),
            n: n(2),
            also: vec![],
            put_if: vec![],
        });
        assert_eq!(
            plain["data"]["txns"][0]["ops"][0],
            json!({"kind":"append","key":"c","value":"v","n":2})
        );
        let full = entry(Op::Append {
            key: counter("c"),
            value: val("v"),
            n: n(2),
            also: vec![(counter("a1"), n(3)), (counter("a2"), n(5))],
            put_if: vec![PutIf {
                key: key("p"),
                cond: Condition::VersionEq(Version::new(LogPos::new(5), 2)),
                value: val("pv"),
            }],
        });
        assert_eq!(
            full["data"]["txns"][0]["ops"][0],
            json!({"kind":"append","key":"c","value":"v","n":2,
                "also":[{"key":"a1","n":3},{"key":"a2","n":5}],
                "put_if":[{"key":"p","cond":{"version_eq":{"pos":5,"idx":2}},"value":"pv"}]})
        );
    }

    #[test]
    fn data_entry_decodes_to_json() {
        let line = hex(&encode_entry(&data_entry()).unwrap());
        let got = line_json(Kind::Entry, &line).unwrap();
        let want = json!({"data":{
            "batch":{"replica":"7","seq":3},
            "txns":[{"txn_id":"0123456789abcdef","ops":[
                {"kind":"put","key":"k1","value":"v1","cond":{"version_eq":{"pos":5,"idx":2}}},
                {"kind":"delete","key":"k2","cond":null},
                {"kind":"check","key":"k3","cond":"not_exists"},
                {"kind":"delete","key":"k4","cond":"exists"}
            ]}]
        }});
        assert_eq!(got, want);
    }

    #[test]
    fn seal_decodes_to_json() {
        let line = hex(&encode_entry(&EntryV::V1(Entry::Seal)).unwrap());
        assert_eq!(line_json(Kind::Entry, &line).unwrap(), json!({"seal":{}}));
    }

    #[test]
    fn non_utf8_bytes_show_as_hex() {
        assert_eq!(bytes_json(&[0xff, 0x00]), json!({"hex":"ff00"}));
        assert_eq!(bytes_json(b"a\nb"), json!({"hex":"610a62"}));
        assert_eq!(bytes_json(b""), json!(""));
        let put = Op::Put {
            key: Key::try_from(vec![1]).unwrap(),
            value: StoreVal::try_from(vec![0xff, 0xfe]).unwrap(),
            cond: None,
        };
        assert_eq!(
            op_json(&put),
            json!({"kind":"put","key":{"hex":"01"},"value":{"hex":"fffe"},"cond":null})
        );
    }

    #[test]
    fn hex_prefixes_and_case() {
        assert_eq!(parse_hex("  \\x0aFf "), Ok(vec![0x0a, 0xff]));
        assert_eq!(parse_hex("0x0aff"), Ok(vec![0x0a, 0xff]));
        assert!(parse_hex("abc").is_err());
        assert!(parse_hex("zz").is_err());
    }

    #[test]
    fn bad_lines_give_errors_and_run_continues() {
        let seal = hex(&encode_entry(&EntryV::V1(Entry::Seal)).unwrap());
        let input = format!("{seal}\n\nnothex\n00ff\n\\x{seal}\n");
        let mut out = Vec::new();
        let ok = run(Kind::Entry, input.as_bytes(), &mut out).unwrap();
        assert!(!ok);
        let lines: Vec<Value> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[0], json!({"seal":{}}));
        assert!(lines[1].get("error").is_some());
        assert!(lines[2].get("error").is_some());
        assert_eq!(lines[3], json!({"seal":{}}));
    }

    #[test]
    fn kind_names() {
        assert_eq!(Kind::parse("chain"), Some(Kind::Chain));
        assert_eq!(Kind::parse("entry"), Some(Kind::Entry));
        assert_eq!(Kind::parse("log"), None);
    }
}
