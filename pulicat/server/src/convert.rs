//! The edge between protobuf and core types. Protobuf messages are full of optional fields;
//! every conversion into a core type checks them, so nothing past this module sees an `Option`
//! that core types forbid.
//!
//! Keys and values need no conversion of their own: `Key::try_from(Vec<u8>)` and
//! `Value::try_from(Vec<u8>)` already check the length, and `ConvertError::Bounds` carries the
//! result.
use crate::pb;
use pulicat_core::{
    BoundsError, BucketName, Condition, ExtendResult, Found, Key, KeyPrefix, LogPos, LogletConfig,
    LogletId, NameError, Op, ReadConsistency, ReadKeys, Refusal, ReplicaRequest, ReplicaResult,
    TableName, Txn, TxnError, TxnId, TxnOutcome, Value, Version,
};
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

impl TryFrom<pb::Version> for Version {
    type Error = ConvertError;
    fn try_from(v: pb::Version) -> Result<Self, ConvertError> {
        let idx = u16::try_from(v.idx).map_err(|_| ConvertError::OutOfRange("version.idx"))?;
        Ok(Version::new(LogPos::new(v.pos), idx))
    }
}

impl TryFrom<pb::ReadConsistency> for ReadConsistency {
    type Error = ConvertError;
    fn try_from(c: pb::ReadConsistency) -> Result<Self, ConvertError> {
        use pb::read_consistency::Level;
        Ok(
            match c.level.ok_or(ConvertError::Missing("consistency.level"))? {
                Level::Stale(_) => Self::Stale,
                Level::Linearizable(_) => Self::Linearizable,
                Level::AtLeast(pos) => Self::AtLeast(LogPos::new(pos)),
            },
        )
    }
}

impl TryFrom<pb::LogletConfig> for LogletConfig {
    type Error = ConvertError;
    fn try_from(c: pb::LogletConfig) -> Result<Self, ConvertError> {
        use pb::loglet_config::Backend;
        Ok(
            match c.backend.ok_or(ConvertError::Missing("new.backend"))? {
                Backend::S3(s3) => Self::S3 {
                    bucket: BucketName::try_from(s3.bucket)?,
                    prefix: KeyPrefix::try_from(s3.prefix)?,
                },
                Backend::Dynamo(d) => Self::Dynamo {
                    table: TableName::try_from(d.table)?,
                },
                Backend::Postgres(p) => Self::Postgres {
                    table: TableName::try_from(p.table)?,
                },
            },
        )
    }
}

fn condition(c: pb::Condition) -> Result<Condition, ConvertError> {
    use pb::condition::Kind;
    Ok(match c.kind.ok_or(ConvertError::Missing("cond.kind"))? {
        Kind::Exists(_) => Condition::Exists,
        Kind::NotExists(_) => Condition::NotExists,
        Kind::VersionEq(v) => Condition::VersionEq(Version::try_from(v)?),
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
    })
}

fn consistency(c: Option<pb::ReadConsistency>) -> Result<ReadConsistency, ConvertError> {
    c.ok_or(ConvertError::Missing("consistency"))?.try_into()
}

/// Checks the id, every op and every condition, then the transaction's own rules (1..=100 ops,
/// distinct keys).
impl TryFrom<pb::SubmitRequest> for Txn {
    type Error = ConvertError;
    fn try_from(r: pb::SubmitRequest) -> Result<Self, ConvertError> {
        let id = txn_id(r.txn_id)?;
        let ops = r.ops.into_iter().map(op).collect::<Result<Vec<_>, _>>()?;
        Ok(Txn::new(id, ops)?)
    }
}

/// The request's 1..=100 keys, each a valid `Key`.
impl TryFrom<pb::TransactGetRequest> for ReadKeys {
    type Error = ConvertError;
    fn try_from(r: pb::TransactGetRequest) -> Result<Self, ConvertError> {
        let keys = r
            .keys
            .into_iter()
            .map(Key::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ReadKeys::try_from(keys)?)
    }
}

/// The four calls, as the request the replica takes.
impl TryFrom<pb::SubmitRequest> for ReplicaRequest {
    type Error = ConvertError;
    fn try_from(r: pb::SubmitRequest) -> Result<Self, ConvertError> {
        Txn::try_from(r).map(Self::Submit)
    }
}
impl TryFrom<pb::GetRequest> for ReplicaRequest {
    type Error = ConvertError;
    fn try_from(r: pb::GetRequest) -> Result<Self, ConvertError> {
        Ok(Self::Get {
            key: Key::try_from(r.key)?,
            consistency: consistency(r.consistency)?,
        })
    }
}
impl TryFrom<pb::TransactGetRequest> for ReplicaRequest {
    type Error = ConvertError;
    fn try_from(r: pb::TransactGetRequest) -> Result<Self, ConvertError> {
        let consistency = consistency(r.consistency)?;
        Ok(Self::TransactGet {
            keys: ReadKeys::try_from(r)?,
            consistency,
        })
    }
}
impl TryFrom<pb::ExtendRequest> for ReplicaRequest {
    type Error = ConvertError;
    fn try_from(r: pb::ExtendRequest) -> Result<Self, ConvertError> {
        Ok(Self::Extend {
            after: LogletId::new(r.after),
            new: r.new.ok_or(ConvertError::Missing("new"))?.try_into()?,
        })
    }
}

// ----- core into protobuf -----

impl From<Version> for pb::Version {
    fn from(v: Version) -> Self {
        Self {
            pos: v.pos().get(),
            idx: u32::from(v.idx()),
        }
    }
}

impl From<TxnOutcome> for pb::SubmitResponse {
    fn from(o: TxnOutcome) -> Self {
        use pb::abort_reason::Reason;
        use pb::submit_response::Outcome;
        let outcome = match o {
            TxnOutcome::Committed(version) => Outcome::Committed(pb::Committed {
                version: Some(version.into()),
            }),
            TxnOutcome::Aborted { failed_op, reason } => {
                let reason = match reason {
                    pulicat_core::AbortReason::KeyExists => Reason::KeyExists(pb::KeyExists {}),
                    pulicat_core::AbortReason::KeyMissing => Reason::KeyMissing(pb::KeyMissing {}),
                    pulicat_core::AbortReason::VersionMismatch { actual } => {
                        Reason::VersionMismatch(pb::VersionMismatch {
                            actual: actual.map(Into::into),
                        })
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
        Self {
            outcome: Some(outcome),
        }
    }
}

fn key_state(found: Found) -> pb::KeyState {
    pb::KeyState {
        found: found.map(|(version, value)| pb::Found {
            version: Some(version.into()),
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

impl TryFrom<ReplicaResult> for pb::SubmitResponse {
    type Error = Status;
    fn try_from(r: ReplicaResult) -> Result<Self, Status> {
        match r {
            ReplicaResult::Txn(outcome) => Ok(outcome.into()),
            ReplicaResult::Refused(why) => Err(refusal(why)),
            other => Err(mismatch(&other)),
        }
    }
}
impl TryFrom<ReplicaResult> for pb::GetResponse {
    type Error = Status;
    fn try_from(r: ReplicaResult) -> Result<Self, Status> {
        match r {
            ReplicaResult::Got { at, found } => Ok(Self {
                at: at.get(),
                state: Some(key_state(found)),
            }),
            ReplicaResult::Refused(why) => Err(refusal(why)),
            other => Err(mismatch(&other)),
        }
    }
}
impl TryFrom<ReplicaResult> for pb::TransactGetResponse {
    type Error = Status;
    fn try_from(r: ReplicaResult) -> Result<Self, Status> {
        match r {
            ReplicaResult::GotMany { at, found } => Ok(Self {
                at: at.get(),
                states: found.into_iter().map(key_state).collect(),
            }),
            ReplicaResult::Refused(why) => Err(refusal(why)),
            other => Err(mismatch(&other)),
        }
    }
}
impl TryFrom<ReplicaResult> for pb::ExtendResponse {
    type Error = Status;
    fn try_from(r: ReplicaResult) -> Result<Self, Status> {
        use pb::extend_response::Result as Outcome;
        let version = |v: pulicat_core::ChainVersion| pb::ChainVersion {
            chain_version: v.get(),
        };
        match r {
            ReplicaResult::Extend(result) => Ok(Self {
                result: Some(match result {
                    ExtendResult::Extended { version: v } => Outcome::Extended(version(v)),
                    ExtendResult::AlreadyExtended { version: v } => {
                        Outcome::AlreadyExtended(version(v))
                    }
                    ExtendResult::Diverged { version: v } => Outcome::Diverged(version(v)),
                    ExtendResult::Exhausted => Outcome::Exhausted(pb::Exhausted {}),
                }),
            }),
            ReplicaResult::Refused(why) => Err(refusal(why)),
            other => Err(mismatch(&other)),
        }
    }
}
