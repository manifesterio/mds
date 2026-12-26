//! The edge between protobuf and core types. Protobuf messages are full of optional fields;
//! every conversion into a core type checks them, so nothing past this module sees an `Option`
//! that core types forbid.
//!
//! Keys and values need no conversion of their own: `Key::try_from(Vec<u8>)` and
//! `Value::try_from(Vec<u8>)` already check the length, and `ConvertError::Bounds` carries the
//! result.
use crate::pb;
use pulicat_core::{
    BoundsError, BucketName, Condition, CounterKey, ExtendResult, Found, Key, KeyPrefix, LogPos,
    LogletConfig, LogletId, NameError, Op, PutIf, ReadConsistency, ReadKeys, Refusal,
    ReplicaRequest, ReplicaResult, Scan, ScanLimit, ScanPrefix, ScanStart, StartOutsidePrefix,
    TableName, Txn, TxnError, TxnId, TxnOutcome, Value, Version,
};
use std::num::NonZeroU64;
use tonic::Status;

/// Why a request message was rejected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConvertError {
    /// A required field or oneof was not set. Names the field.
    Missing(&'static str),
    /// `txn_id` was not 16 bytes.
    TxnIdLength,
    /// A number did not fit the core type (for example `Version.idx` above 65535).
    OutOfRange(&'static str),
    Bounds(BoundsError),
    /// A scan's `from` or `after` does not begin with its prefix.
    StartOutsidePrefix,
    Name(NameError),
    Txn(TxnError),
}

/// Every `ConvertError` is the client's fault: `INVALID_ARGUMENT`.
impl From<ConvertError> for Status {
    fn from(error: ConvertError) -> Self {
        let text = match error {
            ConvertError::Missing(field) => format!("{field} is required"),
            ConvertError::TxnIdLength => "txn_id must be exactly 16 bytes".to_owned(),
            ConvertError::OutOfRange(field) => format!("{field} is out of range"),
            ConvertError::Bounds(BoundsError::Empty) => "a key or value is too short".to_owned(),
            ConvertError::Bounds(BoundsError::TooLong) => "a key or value is too long".to_owned(),
            ConvertError::StartOutsidePrefix => {
                "the scan's start must begin with its prefix".to_owned()
            }
            ConvertError::Name(e) => format!("invalid name: {e}"),
            ConvertError::Txn(e) => format!("invalid transaction: {e}"),
        };
        Status::invalid_argument(text)
    }
}

impl From<BoundsError> for ConvertError {
    fn from(error: BoundsError) -> Self {
        Self::Bounds(error)
    }
}
impl From<NameError> for ConvertError {
    fn from(error: NameError) -> Self {
        Self::Name(error)
    }
}
impl From<TxnError> for ConvertError {
    fn from(error: TxnError) -> Self {
        Self::Txn(error)
    }
}

// ----- protobuf into core -----

/// `bytes` must be exactly 16 long.
pub fn txn_id(bytes: Vec<u8>) -> Result<TxnId, ConvertError> {
    <[u8; 16]>::try_from(bytes)
        .map(TxnId::new)
        .map_err(|_| ConvertError::TxnIdLength)
}

pub fn version(v: pb::Version) -> Result<Version, ConvertError> {
    let idx = u16::try_from(v.idx).map_err(|_| ConvertError::OutOfRange("version.idx"))?;
    Ok(Version::new(LogPos::new(v.pos), idx))
}

pub fn read_consistency(c: pb::ReadConsistency) -> Result<ReadConsistency, ConvertError> {
    use pb::read_consistency::Level;
    Ok(
        match c.level.ok_or(ConvertError::Missing("consistency.level"))? {
            Level::Stale(_) => ReadConsistency::Stale,
            Level::Linearizable(_) => ReadConsistency::Linearizable,
            Level::AtLeast(pos) => ReadConsistency::AtLeast(LogPos::new(pos)),
        },
    )
}

pub fn loglet_config(c: pb::LogletConfig) -> Result<LogletConfig, ConvertError> {
    use pb::loglet_config::Backend;
    Ok(
        match c.backend.ok_or(ConvertError::Missing("new.backend"))? {
            Backend::S3(s3) => LogletConfig::S3 {
                bucket: BucketName::try_from(s3.bucket)?,
                prefix: KeyPrefix::try_from(s3.prefix)?,
            },
            Backend::Dynamo(d) => LogletConfig::Dynamo {
                table: TableName::try_from(d.table)?,
            },
            Backend::Postgres(p) => LogletConfig::Postgres {
                table: TableName::try_from(p.table)?,
            },
        },
    )
}

fn condition(c: pb::Condition) -> Result<Condition, ConvertError> {
    use pb::condition::Kind;
    Ok(match c.kind.ok_or(ConvertError::Missing("cond.kind"))? {
        Kind::Exists(_) => Condition::Exists,
        Kind::NotExists(_) => Condition::NotExists,
        Kind::VersionEq(v) => Condition::VersionEq(version(v)?),
    })
}

fn op(o: pb::Op) -> Result<Op, ConvertError> {
    use pb::op::Op as Kind;
    Ok(match o.op.ok_or(ConvertError::Missing("op"))? {
        Kind::Put(p) => Op::Put {
            key: Key::try_from(p.key)?,
            value: Value::try_from(p.value)?,
            cond: p.cond.map(condition).transpose()?,
        },
        Kind::Delete(d) => Op::Delete {
            key: Key::try_from(d.key)?,
            cond: d.cond.map(condition).transpose()?,
        },
        Kind::Check(c) => Op::Check {
            key: Key::try_from(c.key)?,
            cond: condition(c.cond.ok_or(ConvertError::Missing("check.cond"))?)?,
        },
        Kind::Append(a) => Op::Append {
            key: CounterKey::try_from(a.key)?,
            value: Value::try_from(a.value)?,
            n: NonZeroU64::new(a.n).ok_or(ConvertError::OutOfRange("append.n"))?,
            also: a
                .also
                .into_iter()
                .map(also_counter)
                .collect::<Result<_, _>>()?,
            put_if: a.put_if.into_iter().map(put_if).collect::<Result<_, _>>()?,
        },
    })
}

fn also_counter(a: pb::AlsoCounter) -> Result<(CounterKey, NonZeroU64), ConvertError> {
    let n = NonZeroU64::new(a.n).ok_or(ConvertError::OutOfRange("also.n"))?;
    Ok((CounterKey::try_from(a.key)?, n))
}

fn put_if(p: pb::PutIf) -> Result<PutIf, ConvertError> {
    Ok(PutIf {
        key: Key::try_from(p.key)?,
        cond: condition(p.cond.ok_or(ConvertError::Missing("put_if.cond"))?)?,
        value: Value::try_from(p.value)?,
    })
}

fn consistency(c: Option<pb::ReadConsistency>) -> Result<ReadConsistency, ConvertError> {
    read_consistency(c.ok_or(ConvertError::Missing("consistency"))?)
}

/// Checks the id, every op and every condition, then the transaction's own rules (1..=100 ops,
/// distinct keys).
pub fn txn(r: pb::SubmitRequest) -> Result<Txn, ConvertError> {
    let id = txn_id(r.txn_id)?;
    let ops = r.ops.into_iter().map(op).collect::<Result<Vec<_>, _>>()?;
    Ok(Txn::new(id, ops)?)
}

/// The request's 1..=100 keys, each a valid `Key`.
pub fn read_keys(keys: Vec<Vec<u8>>) -> Result<ReadKeys, ConvertError> {
    let keys = keys
        .into_iter()
        .map(Key::try_from)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ReadKeys::try_from(keys)?)
}

/// The calls, as the request the replica takes.
pub fn submit_request(r: pb::SubmitRequest) -> Result<ReplicaRequest, ConvertError> {
    txn(r).map(ReplicaRequest::Submit)
}

pub fn get_request(r: pb::GetRequest) -> Result<ReplicaRequest, ConvertError> {
    Ok(ReplicaRequest::Get {
        key: Key::try_from(r.key)?,
        consistency: consistency(r.consistency)?,
    })
}

pub fn transact_get_request(r: pb::TransactGetRequest) -> Result<ReplicaRequest, ConvertError> {
    let consistency = consistency(r.consistency)?;
    Ok(ReplicaRequest::TransactGet {
        keys: read_keys(r.keys)?,
        consistency,
    })
}

pub fn scan_request(r: pb::ScanRequest) -> Result<ReplicaRequest, ConvertError> {
    use pb::scan_request::Start;
    let start = r
        .start
        .map(|s| match s {
            Start::From(k) => Key::try_from(k).map(ScanStart::From),
            Start::After(k) => Key::try_from(k).map(ScanStart::After),
        })
        .transpose()?;
    let scan = Scan::new(
        ScanPrefix::try_from(r.prefix)?,
        start,
        ScanLimit::try_from(r.limit)?,
    )
    .map_err(|StartOutsidePrefix| ConvertError::StartOutsidePrefix)?;
    Ok(ReplicaRequest::Scan {
        scan,
        consistency: consistency(r.consistency)?,
    })
}

pub fn extend_request(r: pb::ExtendRequest) -> Result<ReplicaRequest, ConvertError> {
    Ok(ReplicaRequest::Extend {
        after: LogletId::new(r.after),
        new: loglet_config(r.new.ok_or(ConvertError::Missing("new"))?)?,
    })
}

// ----- core into protobuf -----

pub fn pb_version(v: Version) -> pb::Version {
    pb::Version {
        pos: v.pos().get(),
        idx: u32::from(v.idx()),
    }
}

pub fn submit_response(o: &TxnOutcome) -> pb::SubmitResponse {
    use pb::abort_reason::Reason;
    use pb::submit_response::Outcome;
    let outcome = match o {
        TxnOutcome::Committed { version, counters } => Outcome::Committed(pb::Committed {
            version: Some(pb_version(*version)),
            counters: counters.clone(),
        }),
        TxnOutcome::Aborted { failed_op, reason } => {
            let reason = match reason {
                pulicat_core::AbortReason::KeyExists => Reason::KeyExists(pb::KeyExists {}),
                pulicat_core::AbortReason::KeyMissing => Reason::KeyMissing(pb::KeyMissing {}),
                pulicat_core::AbortReason::VersionMismatch { actual } => {
                    Reason::VersionMismatch(pb::VersionMismatch {
                        actual: actual.map(pb_version),
                    })
                }
                pulicat_core::AbortReason::NotACounter => Reason::NotACounter(pb::NotACounter {}),
                pulicat_core::AbortReason::CounterOverflow => {
                    Reason::CounterOverflow(pb::CounterOverflow {})
                }
            };
            Outcome::Aborted(pb::Aborted {
                failed_op: u32::from(failed_op.get()),
                reason: Some(pb::AbortReason {
                    reason: Some(reason),
                }),
            })
        }
    };
    pb::SubmitResponse {
        outcome: Some(outcome),
    }
}

fn key_state(found: Found) -> pb::KeyState {
    pb::KeyState {
        found: found.map(|(version, value)| pb::Found {
            version: Some(pb_version(version)),
            value: value.as_bytes().to_vec(),
        }),
    }
}

/// A refusal becomes a gRPC status: `Unavailable` is `UNAVAILABLE`, `TooLarge` is
/// `INVALID_ARGUMENT`.
fn refusal(r: Refusal) -> Status {
    match r {
        Refusal::Unavailable => Status::unavailable("the replica cannot take the request now"),
        Refusal::TooLarge => {
            Status::invalid_argument("the transaction is too large for one log entry")
        }
    }
}

/// A result of the wrong kind for the call is `INTERNAL`.
fn mismatch(result: &ReplicaResult) -> Status {
    Status::internal(format!("unexpected replica result: {result:?}"))
}

pub fn submit_result(r: ReplicaResult) -> Result<pb::SubmitResponse, Status> {
    match r {
        ReplicaResult::Txn(outcome) => Ok(submit_response(&outcome)),
        ReplicaResult::Refused(why) => Err(refusal(why)),
        other => Err(mismatch(&other)),
    }
}

pub fn get_result(r: ReplicaResult) -> Result<pb::GetResponse, Status> {
    match r {
        ReplicaResult::Got { at, found } => Ok(pb::GetResponse {
            at: at.get(),
            state: Some(key_state(found)),
        }),
        ReplicaResult::Refused(why) => Err(refusal(why)),
        other => Err(mismatch(&other)),
    }
}

pub fn transact_get_result(r: ReplicaResult) -> Result<pb::TransactGetResponse, Status> {
    match r {
        ReplicaResult::GotMany { at, found } => Ok(pb::TransactGetResponse {
            at: at.get(),
            states: found.into_iter().map(key_state).collect(),
        }),
        ReplicaResult::Refused(why) => Err(refusal(why)),
        other => Err(mismatch(&other)),
    }
}

pub fn scan_result(r: ReplicaResult) -> Result<pb::ScanResponse, Status> {
    match r {
        ReplicaResult::Scanned { at, items, cursor } => Ok(pb::ScanResponse {
            at: at.get(),
            items: items
                .into_iter()
                .map(|(key, version, value)| pb::ScanItem {
                    key: key.as_bytes().to_vec(),
                    version: Some(pb_version(version)),
                    value: value.as_bytes().to_vec(),
                })
                .collect(),
            cursor: cursor.map(|key| key.as_bytes().to_vec()),
        }),
        ReplicaResult::Refused(why) => Err(refusal(why)),
        other => Err(mismatch(&other)),
    }
}

/// The replica does not say whether the tail is sealed, so the text covers both cases.
const CHAIN_FULL: &str = "the chain record is full: run Trim to free space, then Extend again. \
    Writes go on, unless the tail is already sealed: then they wait for that Extend";

pub fn extend_result(r: ReplicaResult) -> Result<pb::ExtendResponse, Status> {
    use pb::extend_response::Result as Outcome;
    let chain_version = |v: pulicat_core::ChainVersion| pb::ChainVersion {
        chain_version: v.get(),
    };
    match r {
        ReplicaResult::Extend(result) => Ok(pb::ExtendResponse {
            result: Some(match result {
                ExtendResult::Extended { version: v } => Outcome::Extended(chain_version(v)),
                ExtendResult::AlreadyExtended { version: v } => {
                    Outcome::AlreadyExtended(chain_version(v))
                }
                ExtendResult::Diverged { version: v } => Outcome::Diverged(chain_version(v)),
                ExtendResult::Exhausted => Outcome::Exhausted(pb::Exhausted {}),
                ExtendResult::ChainFull => return Err(Status::failed_precondition(CHAIN_FULL)),
            }),
        }),
        ReplicaResult::Refused(why) => Err(refusal(why)),
        other => Err(mismatch(&other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s3(bucket: &str, prefix: &str) -> pb::LogletConfig {
        pb::LogletConfig {
            backend: Some(pb::loglet_config::Backend::S3(pb::S3Loglet {
                bucket: bucket.to_owned(),
                prefix: prefix.to_owned(),
            })),
        }
    }

    #[test]
    fn an_s3_loglet_converts_to_core() {
        assert_eq!(
            loglet_config(s3("pulicat", "logs/a")),
            Ok(LogletConfig::S3 {
                bucket: BucketName::try_from("pulicat".to_owned()).unwrap(),
                prefix: KeyPrefix::try_from("logs/a".to_owned()).unwrap(),
            })
        );
    }

    #[test]
    fn an_s3_loglet_with_a_bad_bucket_or_prefix_is_refused() {
        assert!(matches!(
            loglet_config(s3("Not A Bucket", "logs")),
            Err(ConvertError::Name(_))
        ));
        assert!(matches!(
            loglet_config(s3("pulicat", "logs with spaces")),
            Err(ConvertError::Name(_))
        ));
    }

    fn invalid(error: ConvertError) -> bool {
        Status::from(error).code() == tonic::Code::InvalidArgument
    }

    fn append_op(key: Vec<u8>, n: u64) -> pb::Op {
        pb::Op {
            op: Some(pb::op::Op::Append(pb::Append {
                key,
                value: b"v".to_vec(),
                n,
                ..Default::default()
            })),
        }
    }

    fn submit_of(op: pb::Op) -> pb::SubmitRequest {
        pb::SubmitRequest {
            txn_id: vec![1; 16],
            ops: vec![op],
        }
    }

    fn linearizable() -> pb::ReadConsistency {
        pb::ReadConsistency {
            level: Some(pb::read_consistency::Level::Linearizable(
                pb::Linearizable {},
            )),
        }
    }

    fn scan_of(
        prefix: &[u8],
        start: Option<pb::scan_request::Start>,
        limit: u32,
        consistency: Option<pb::ReadConsistency>,
    ) -> pb::ScanRequest {
        pb::ScanRequest {
            prefix: prefix.to_vec(),
            start,
            limit,
            consistency,
        }
    }

    #[test]
    fn an_append_converts_to_core() {
        let txn = txn(submit_of(append_op(vec![7; 1003], 3))).unwrap();
        assert!(matches!(&txn.ops()[0], Op::Append { n, .. } if n.get() == 3));
    }

    #[test]
    fn an_append_with_a_key_over_1003_bytes_is_refused() {
        let error = txn(submit_of(append_op(vec![7; 1004], 1))).unwrap_err();
        assert!(invalid(error));
    }

    fn also(key: &[u8], n: u64) -> pb::AlsoCounter {
        pb::AlsoCounter {
            key: key.to_vec(),
            n,
        }
    }

    fn put_if(key: &[u8], cond: Option<pb::Condition>, value: &[u8]) -> pb::PutIf {
        pb::PutIf {
            key: key.to_vec(),
            cond,
            value: value.to_vec(),
        }
    }

    fn append_with(also: Vec<pb::AlsoCounter>, put_if: Vec<pb::PutIf>) -> pb::Op {
        pb::Op {
            op: Some(pb::op::Op::Append(pb::Append {
                key: b"i".to_vec(),
                value: b"v".to_vec(),
                n: 1,
                also,
                put_if,
            })),
        }
    }

    fn not_exists() -> pb::Condition {
        pb::Condition {
            kind: Some(pb::condition::Kind::NotExists(pb::NotExists {})),
        }
    }

    #[test]
    fn an_append_with_extra_counters_and_puts_converts_field_for_field() {
        let version_eq = pb::Condition {
            kind: Some(pb::condition::Kind::VersionEq(pb::Version {
                pos: 7,
                idx: 2,
            })),
        };
        let op = append_with(
            vec![also(b"x", 50), also(b"y", 30)],
            vec![put_if(b"s", Some(version_eq), b"new")],
        );
        let txn = txn(submit_of(op)).unwrap();
        let Op::Append { also, put_if, .. } = &txn.ops()[0] else {
            panic!("not an append");
        };
        let counter = |key: &[u8], n: u64| {
            (
                CounterKey::try_from(key.to_vec()).unwrap(),
                NonZeroU64::new(n).unwrap(),
            )
        };
        assert_eq!(*also, [counter(b"x", 50), counter(b"y", 30)]);
        assert_eq!(
            *put_if,
            [PutIf {
                key: Key::try_from(b"s".to_vec()).unwrap(),
                cond: Condition::VersionEq(Version::new(LogPos::new(7), 2)),
                value: Value::try_from(b"new".to_vec()).unwrap(),
            }]
        );
    }

    #[test]
    fn bad_extra_counters_and_puts_are_refused() {
        let bad = [
            append_with(vec![also(b"", 1)], vec![]),
            append_with(vec![also(&[7; 1004], 1)], vec![]),
            append_with(vec![also(b"x", 0)], vec![]),
            append_with(vec![], vec![put_if(b"s", None, b"v")]),
            append_with(vec![], vec![put_if(b"", Some(not_exists()), b"v")]),
            append_with(vec![], vec![put_if(&[7; 1025], Some(not_exists()), b"v")]),
            append_with(
                vec![],
                vec![put_if(b"s", Some(not_exists()), &vec![0; 65537])],
            ),
        ];
        for op in bad {
            assert!(invalid(txn(submit_of(op)).unwrap_err()));
        }
    }

    #[test]
    fn a_counter_named_twice_or_a_put_if_key_touched_again_is_refused() {
        let twice = append_with(vec![also(b"i", 1)], vec![]);
        assert!(invalid(txn(submit_of(twice)).unwrap_err()));
        let twice = append_with(vec![also(b"x", 1), also(b"x", 1)], vec![]);
        assert!(invalid(txn(submit_of(twice)).unwrap_err()));
        let touched = pb::SubmitRequest {
            txn_id: vec![1; 16],
            ops: vec![
                append_with(vec![], vec![put_if(b"s", Some(not_exists()), b"v")]),
                append_op(b"s".to_vec(), 1),
            ],
        };
        assert!(invalid(txn(touched).unwrap_err()));
        let under = append_with(vec![], vec![put_if(b"i/k", Some(not_exists()), b"v")]);
        assert!(invalid(txn(submit_of(under)).unwrap_err()));
    }

    #[test]
    fn an_append_with_n_zero_is_refused() {
        let error = txn(submit_of(append_op(b"k".to_vec(), 0))).unwrap_err();
        assert!(invalid(error));
    }

    #[test]
    fn a_scan_converts_to_core() {
        let after = Some(pb::scan_request::Start::After(b"a/2".to_vec()));
        let request = scan_request(scan_of(b"a/", after, 1000, Some(linearizable()))).unwrap();
        let ReplicaRequest::Scan { scan, consistency } = request else {
            panic!("{request:?}");
        };
        assert_eq!(scan.prefix().as_bytes(), b"a/");
        assert_eq!(scan.limit().get(), 1000);
        assert_eq!(consistency, ReadConsistency::Linearizable);
        assert!(matches!(
            scan.start(),
            Some(pulicat_core::ScanStart::After(_))
        ));
    }

    #[test]
    fn a_scan_with_a_prefix_over_1024_bytes_is_refused() {
        let error = scan_request(scan_of(&[1; 1025], None, 10, Some(linearizable()))).unwrap_err();
        assert!(invalid(error));
    }

    #[test]
    fn a_scan_start_outside_the_prefix_is_refused() {
        for start in [
            pb::scan_request::Start::From(b"b".to_vec()),
            pb::scan_request::Start::After(b"b".to_vec()),
        ] {
            let error =
                scan_request(scan_of(b"a/", Some(start), 10, Some(linearizable()))).unwrap_err();
            assert!(invalid(error));
        }
    }

    #[test]
    fn a_scan_limit_of_zero_or_over_1000_is_refused() {
        for limit in [0, 1001] {
            let error = scan_request(scan_of(b"a", None, limit, Some(linearizable()))).unwrap_err();
            assert!(invalid(error), "limit {limit}");
        }
    }

    #[test]
    fn a_scan_without_consistency_is_refused() {
        let error = scan_request(scan_of(b"a", None, 10, None)).unwrap_err();
        assert!(invalid(error));
    }

    #[test]
    fn a_commit_carries_its_counters() {
        let outcome = TxnOutcome::Committed {
            version: Version::new(LogPos::new(5), 0),
            counters: vec![3, 9],
        };
        let response = submit_response(&outcome);
        let Some(pb::submit_response::Outcome::Committed(c)) = response.outcome else {
            panic!("{response:?}");
        };
        assert_eq!(c.counters, [3, 9]);
        assert_eq!(c.version, Some(pb::Version { pos: 5, idx: 0 }));
    }

    #[test]
    fn the_counter_abort_reasons_map_to_their_messages() {
        use pb::abort_reason::Reason;
        for (reason, want) in [
            (
                pulicat_core::AbortReason::NotACounter,
                Reason::NotACounter(pb::NotACounter {}),
            ),
            (
                pulicat_core::AbortReason::CounterOverflow,
                Reason::CounterOverflow(pb::CounterOverflow {}),
            ),
        ] {
            let outcome = TxnOutcome::Aborted {
                failed_op: pulicat_core::OpIndex::new(0),
                reason,
            };
            let response = submit_response(&outcome);
            let Some(pb::submit_response::Outcome::Aborted(a)) = response.outcome else {
                panic!("{response:?}");
            };
            assert_eq!(a.reason.unwrap().reason, Some(want));
        }
    }

    #[test]
    fn a_scanned_page_maps_to_items_and_a_cursor() {
        let key = |b: &[u8]| Key::try_from(b.to_vec()).unwrap();
        let item = |b: &[u8]| {
            (
                key(b),
                Version::new(LogPos::new(2), 1),
                Value::try_from(b"x".to_vec()).unwrap(),
            )
        };
        let page = ReplicaResult::Scanned {
            at: LogPos::new(9),
            items: vec![item(b"a/1"), item(b"a/2")],
            cursor: Some(key(b"a/2")),
        };
        let response = scan_result(page).unwrap();
        assert_eq!(response.at, 9);
        assert_eq!(response.cursor, Some(b"a/2".to_vec()));
        assert_eq!(response.items.len(), 2);
        assert_eq!(response.items[0].key, b"a/1");
        assert_eq!(response.items[0].value, b"x");
        assert_eq!(
            response.items[0].version,
            Some(pb::Version { pos: 2, idx: 1 })
        );

        let last = ReplicaResult::Scanned {
            at: LogPos::new(9),
            items: vec![],
            cursor: None,
        };
        assert_eq!(scan_result(last).unwrap().cursor, None);
    }
}
