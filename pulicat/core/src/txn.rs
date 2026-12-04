//! Transactions and read consistency.
use crate::{Key, LogPos, TxnId, Value, Version};
use std::collections::BTreeSet;

pub const MAX_OPS_PER_TXN: usize = 100;

newtype!(
    /// Index of an op within its transaction (at most 99, so a `u8`).
    OpIndex(u8)
);

/// A precondition on one key, evaluated at the log position where the txn is applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Condition {
    Exists,
    NotExists,
    VersionEq(Version),
}

/// One operation. `Check` only reads, so its condition is mandatory *by type*:
/// ```compile_fail
/// use pulicat_core::{Key, Op};
/// let key = Key::try_from(vec![1]).unwrap();
/// let _ = Op::Check { key };
/// ```
/// ```compile_fail
/// use pulicat_core::{Key, Op};
/// let key = Key::try_from(vec![1]).unwrap();
/// let _ = Op::Check { key, cond: None };
/// ```
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Op {
    Put {
        key: Key,
        value: Value,
        cond: Option<Condition>,
    },
    Delete {
        key: Key,
        cond: Option<Condition>,
    },
    Check {
        key: Key,
        cond: Condition,
    },
}

impl Op {
    pub fn key(&self) -> &Key {
        match self {
            Self::Put { key, .. } | Self::Delete { key, .. } | Self::Check { key, .. } => key,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnError {
    NoOps,
    TooManyOps,
    DuplicateKey,
}

/// An atomic group of 1..=100 ops on distinct keys.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "TxnRaw")]
pub struct Txn {
    id: TxnId,
    ops: Vec<Op>,
}

display_as_debug!(TxnError);

/// Unvalidated wire form of [`Txn`]; decoding goes through [`Txn::new`].
#[derive(serde::Deserialize)]
struct TxnRaw {
    id: TxnId,
    ops: Vec<Op>,
}

impl TryFrom<TxnRaw> for Txn {
    type Error = TxnError;
    fn try_from(raw: TxnRaw) -> Result<Self, TxnError> {
        Self::new(raw.id, raw.ops)
    }
}

impl Txn {
    pub fn new(id: TxnId, ops: Vec<Op>) -> Result<Self, TxnError> {
        if ops.is_empty() {
            return Err(TxnError::NoOps);
        }
        if ops.len() > MAX_OPS_PER_TXN {
            return Err(TxnError::TooManyOps);
        }
        let mut seen = BTreeSet::new();
        if !ops.iter().all(|op| seen.insert(op.key())) {
            return Err(TxnError::DuplicateKey);
        }
        Ok(Self { id, ops })
    }
    pub fn id(&self) -> TxnId {
        self.id
    }
    pub fn ops(&self) -> &[Op] {
        &self.ops
    }
}

/// Why a transaction aborted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum AbortReason {
    KeyExists,
    KeyMissing,
    /// `actual` is the key's current version, or `None` if the key is absent.
    VersionMismatch {
        actual: Option<Version>,
    },
}

/// Result of applying a transaction. `Committed` carries the version given to every key it wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TxnOutcome {
    Committed(Version),
    Aborted {
        failed_op: OpIndex,
        reason: AbortReason,
    },
}

/// How fresh a read must be.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadConsistency {
    /// Read local state as is.
    Stale,
    /// Sync to the current tail, then read.
    Linearizable,
    /// Wait until the replica has applied at least this position (read-your-writes).
    AtLeast(LogPos),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(k: u8) -> Op {
        let key = Key::try_from(vec![k]).unwrap();
        Op::Put {
            key,
            value: Value::try_from(vec![]).unwrap(),
            cond: None,
        }
    }
    fn id() -> TxnId {
        TxnId::new([0; 16])
    }

    #[test]
    fn op_count_bounds() {
        assert_eq!(Txn::new(id(), vec![]), Err(TxnError::NoOps));
        assert!(Txn::new(id(), (0..100).map(put).collect()).is_ok());
        assert_eq!(
            Txn::new(id(), (0..101).map(put).collect()),
            Err(TxnError::TooManyOps)
        );
    }

    #[test]
    fn duplicate_keys_rejected() {
        assert_eq!(
            Txn::new(id(), vec![put(1), put(2), put(1)]),
            Err(TxnError::DuplicateKey)
        );
    }
}
