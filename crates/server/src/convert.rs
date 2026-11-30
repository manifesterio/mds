//! The edge between protobuf and core types. Protobuf messages are full of optional fields;
//! every conversion into a core type checks them, so nothing past this module sees an `Option`
//! that core types forbid.
//!
//! Keys and values need no conversion of their own: `Key::try_from(Vec<u8>)` and
//! `Value::try_from(Vec<u8>)` already check the length, and `ConvertError::Bounds` carries the
//! result.
use crate::pb;
use pulicat_core::{
    BoundsError, LogletConfig, NameError, ReadConsistency, ReadKeys, ReplicaRequest, ReplicaResult,
    Txn, TxnError, TxnId, TxnOutcome, Version,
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
    fn from(_error: ConvertError) -> Self {
        todo!()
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
pub fn txn_id(_bytes: Vec<u8>) -> Result<TxnId, ConvertError> {
    todo!()
}

impl TryFrom<pb::Version> for Version {
    type Error = ConvertError;
    fn try_from(_v: pb::Version) -> Result<Self, ConvertError> {
        todo!()
    }
}

impl TryFrom<pb::ReadConsistency> for ReadConsistency {
    type Error = ConvertError;
    fn try_from(_c: pb::ReadConsistency) -> Result<Self, ConvertError> {
        todo!()
    }
}

impl TryFrom<pb::LogletConfig> for LogletConfig {
    type Error = ConvertError;
    fn try_from(_c: pb::LogletConfig) -> Result<Self, ConvertError> {
        todo!()
    }
}

/// Checks the id, every op and every condition, then the transaction's own rules (1..=100 ops,
/// distinct keys).
impl TryFrom<pb::SubmitRequest> for Txn {
    type Error = ConvertError;
    fn try_from(_r: pb::SubmitRequest) -> Result<Self, ConvertError> {
        todo!()
    }
}

/// The request's 1..=100 keys, each a valid `Key`.
impl TryFrom<pb::TransactGetRequest> for ReadKeys {
    type Error = ConvertError;
    fn try_from(_r: pb::TransactGetRequest) -> Result<Self, ConvertError> {
        todo!()
    }
}

/// The four calls, as the request the replica takes.
impl TryFrom<pb::SubmitRequest> for ReplicaRequest {
    type Error = ConvertError;
    fn try_from(_r: pb::SubmitRequest) -> Result<Self, ConvertError> {
        todo!()
    }
}
impl TryFrom<pb::GetRequest> for ReplicaRequest {
    type Error = ConvertError;
    fn try_from(_r: pb::GetRequest) -> Result<Self, ConvertError> {
        todo!()
    }
}
impl TryFrom<pb::TransactGetRequest> for ReplicaRequest {
    type Error = ConvertError;
    fn try_from(_r: pb::TransactGetRequest) -> Result<Self, ConvertError> {
        todo!()
    }
}
impl TryFrom<pb::ExtendRequest> for ReplicaRequest {
    type Error = ConvertError;
    fn try_from(_r: pb::ExtendRequest) -> Result<Self, ConvertError> {
        todo!()
    }
}

// ----- core into protobuf -----

impl From<Version> for pb::Version {
    fn from(_v: Version) -> Self {
        todo!()
    }
}

impl From<TxnOutcome> for pb::SubmitResponse {
    fn from(_o: TxnOutcome) -> Self {
        todo!()
    }
}

// A refusal becomes a gRPC status: `Unavailable` is `UNAVAILABLE`, `TooLarge` is
// `INVALID_ARGUMENT`. A result of the wrong kind for the call is `INTERNAL`.
impl TryFrom<ReplicaResult> for pb::SubmitResponse {
    type Error = Status;
    fn try_from(_r: ReplicaResult) -> Result<Self, Status> {
        todo!()
    }
}
impl TryFrom<ReplicaResult> for pb::GetResponse {
    type Error = Status;
    fn try_from(_r: ReplicaResult) -> Result<Self, Status> {
        todo!()
    }
}
impl TryFrom<ReplicaResult> for pb::TransactGetResponse {
    type Error = Status;
    fn try_from(_r: ReplicaResult) -> Result<Self, Status> {
        todo!()
    }
}
impl TryFrom<ReplicaResult> for pb::ExtendResponse {
    type Error = Status;
    fn try_from(_r: ReplicaResult) -> Result<Self, Status> {
        todo!()
    }
}
