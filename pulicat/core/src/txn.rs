//! Transactions, read consistency and scans.
use crate::{BoundsError, Key, LogPos, TxnId, Value, Version, check_len};
use std::collections::BTreeSet;
use std::num::NonZeroU64;

pub const MAX_OPS_PER_TXN: usize = 100;

/// The bytes an Append adds after its key: `/` and 20 digits.
pub const COUNTER_SUFFIX_LEN: usize = 21;

/// The key of an Append: 1..=1,003 bytes, so the key with its suffix still fits in a [`Key`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "Key")]
pub struct CounterKey(Key);

impl TryFrom<Key> for CounterKey {
    type Error = BoundsError;
    fn try_from(key: Key) -> Result<Self, BoundsError> {
        check_len(key.as_bytes().len(), 1, Self::MAX_LEN)?;
        Ok(Self(key))
    }
}

impl TryFrom<Vec<u8>> for CounterKey {
    type Error = BoundsError;
    fn try_from(bytes: Vec<u8>) -> Result<Self, BoundsError> {
        Self::try_from(Key::try_from(bytes)?)
    }
}

impl CounterKey {
    /// The largest length allowed, in bytes.
    pub const MAX_LEN: usize = Key::MAX_LEN.saturating_sub(COUNTER_SUFFIX_LEN);
    pub fn as_key(&self) -> &Key {
        &self.0
    }
    /// The key of entry `counter`: this key, `/`, and `counter` as 20 zero-padded digits.
    pub fn entry_key(&self, counter: u64) -> Key {
        let _ = (self, counter);
        unimplemented!("building the entry key of a counter")
    }
}

/// A counter's stored value: `n` as 20 zero-padded ASCII digits.
pub fn counter_value(n: u64) -> Value {
    let _ = n;
    unimplemented!("encoding a counter value")
}

/// The counter `value` holds, or `None` if it is not exactly 20 ASCII digits.
pub fn parse_counter(value: &Value) -> Option<u64> {
    let _ = value;
    unimplemented!("parsing a counter value")
}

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
    /// Adds `n` to the counter at `key` (0 if missing) and stores `value` under the new
    /// counter's entry key.
    Append {
        key: CounterKey,
        value: Value,
        n: NonZeroU64,
    },
}

impl Op {
    pub fn key(&self) -> &Key {
        match self {
            Self::Put { key, .. } | Self::Delete { key, .. } | Self::Check { key, .. } => key,
            Self::Append { key, .. } => key.as_key(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnError {
    NoOps,
    TooManyOps,
    DuplicateKey,
    /// An op's key starts with an Append's key followed by `/`.
    AppendOverlap,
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
    /// An Append found a value at its key that is not a counter.
    NotACounter,
    /// An Append would take its counter past `u64::MAX`.
    CounterOverflow,
}

/// Result of applying a transaction. `Committed` carries the version given to every key it
/// wrote, and the new counter of each Append, in op order.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TxnOutcome {
    Committed {
        version: Version,
        counters: Vec<u64>,
    },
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

/// The most keys one scan page returns.
pub const MAX_SCAN_KEYS: usize = 1000;

/// The most bytes of keys plus values one scan page returns, unless its first key alone is more.
pub const MAX_SCAN_BYTES: usize = 1024 * 1024;

bounded_bytes!(
    /// The prefix a scan lists: 0..=1024 bytes. Empty lists every key.
    ScanPrefix, 0, 1024
);

/// Where a scan starts, inside its prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScanStart {
    /// At this key, inclusive.
    From(Key),
    /// After this key, exclusive.
    After(Key),
}

/// How many keys a scan page may return: 1..=1000.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScanLimit(u16);

impl TryFrom<u32> for ScanLimit {
    type Error = BoundsError;
    fn try_from(n: u32) -> Result<Self, BoundsError> {
        check_len(usize::try_from(n).unwrap_or(usize::MAX), 1, MAX_SCAN_KEYS)?;
        u16::try_from(n).map(Self).map_err(|_| BoundsError::TooLong)
    }
}

impl ScanLimit {
    pub fn get(self) -> usize {
        usize::from(self.0)
    }
}

/// A scan's start does not begin with its prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StartOutsidePrefix;

display_as_debug!(StartOutsidePrefix);

/// One page of the keys under a prefix, in ascending byte order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scan {
    prefix: ScanPrefix,
    start: Option<ScanStart>,
    limit: ScanLimit,
}

impl Scan {
    /// Refuses a start key that does not begin with `prefix`.
    pub fn new(
        prefix: ScanPrefix,
        start: Option<ScanStart>,
        limit: ScanLimit,
    ) -> Result<Self, StartOutsidePrefix> {
        let _ = (prefix, start, limit);
        unimplemented!("checking that the scan start lies under the prefix")
    }
    pub fn prefix(&self) -> &ScanPrefix {
        &self.prefix
    }
    pub fn start(&self) -> Option<&ScanStart> {
        self.start.as_ref()
    }
    pub fn limit(&self) -> ScanLimit {
        self.limit
    }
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
