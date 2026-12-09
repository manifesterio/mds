//! Transactions, read consistency and scans.
use crate::{BoundsError, Key, LogPos, TxnId, Value, Version, check_len, decimal, decimal20};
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
        let mut bytes = self.0.as_bytes().to_vec();
        bytes.push(b'/');
        bytes.extend_from_slice(&decimal20(counter));
        Key::try_from(bytes).unwrap_or_else(|_| self.0.clone())
    }
}

/// A counter's stored value: `n` as 20 zero-padded ASCII digits.
pub fn counter_value(n: u64) -> Value {
    Value::from_array(decimal20(n))
}

/// The counter `value` holds, or `None` if it is not exactly 20 ASCII digits.
pub fn parse_counter(value: &Value) -> Option<u64> {
    decimal(value.as_bytes())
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
        let under = |key: &Key, parent: &Key| {
            let rest = key.as_bytes().strip_prefix(parent.as_bytes());
            rest.is_some_and(|rest| rest.first() == Some(&b'/'))
        };
        let overlap = ops.iter().any(|op| match op {
            Op::Append { key, .. } => ops.iter().any(|other| under(other.key(), key.as_key())),
            _ => false,
        });
        if overlap {
            return Err(TxnError::AppendOverlap);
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
        let first = match &start {
            Some(ScanStart::From(key) | ScanStart::After(key)) => Some(key),
            None => None,
        };
        if first.is_some_and(|key| !key.as_bytes().starts_with(prefix.as_bytes())) {
            return Err(StartOutsidePrefix);
        }
        Ok(Self {
            prefix,
            start,
            limit,
        })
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

    fn bytes_key(b: &[u8]) -> Key {
        Key::try_from(b.to_vec()).unwrap()
    }
    fn append(k: &[u8]) -> Op {
        Op::Append {
            key: CounterKey::try_from(k.to_vec()).unwrap(),
            value: Value::try_from(vec![]).unwrap(),
            n: NonZeroU64::MIN,
        }
    }
    fn put_at(k: &[u8]) -> Op {
        Op::Put {
            key: bytes_key(k),
            value: Value::try_from(vec![]).unwrap(),
            cond: None,
        }
    }

    #[test]
    fn counters_are_exactly_twenty_digits() {
        let good = Value::try_from(b"00000000000000000003".to_vec()).unwrap();
        assert_eq!(parse_counter(&good), Some(3));
        assert_eq!(counter_value(3), good);
        let max = Value::try_from(b"18446744073709551615".to_vec()).unwrap();
        assert_eq!(parse_counter(&max), Some(u64::MAX));
        assert_eq!(counter_value(u64::MAX), max);
        for bad in [
            &b""[..],
            b"3",
            b"abc",
            b"0000000000000000000a",
            b"000000000000000000003",
            b"+0000000000000000003",
            b"18446744073709551616",
            b"99999999999999999999",
        ] {
            let value = Value::try_from(bad.to_vec()).unwrap();
            assert_eq!(parse_counter(&value), None, "{bad:?}");
        }
    }

    #[test]
    fn entry_key_is_the_key_a_slash_and_twenty_digits() {
        let key = CounterKey::try_from(b"k".to_vec()).unwrap();
        assert_eq!(key.entry_key(3).as_bytes(), b"k/00000000000000000003");
        let longest = CounterKey::try_from(vec![7; CounterKey::MAX_LEN]).unwrap();
        assert_eq!(longest.entry_key(1).as_bytes().len(), Key::MAX_LEN);
    }

    #[test]
    fn a_counter_key_of_1004_bytes_is_refused() {
        assert!(CounterKey::try_from(vec![1; 1003]).is_ok());
        assert!(CounterKey::try_from(vec![1; 1004]).is_err());
        assert!(CounterKey::try_from(vec![]).is_err());
    }

    #[test]
    fn an_op_under_an_append_key_is_refused() {
        let overlapping = [
            vec![append(b"k"), put_at(b"k/00000000000000000001")],
            vec![append(b"k"), put_at(b"k/x")],
            vec![put_at(b"k/x"), append(b"k")],
            vec![append(b"k"), append(b"k/a")],
            vec![append(b"k/a"), append(b"k")],
        ];
        for ops in overlapping {
            assert_eq!(Txn::new(id(), ops), Err(TxnError::AppendOverlap));
        }
    }

    #[test]
    fn keys_beside_an_append_key_are_not_overlap() {
        for other in [&b"kx"[..], b"k0", b"j/1", b"k-"] {
            assert!(Txn::new(id(), vec![append(b"k"), put_at(other)]).is_ok());
        }
        assert!(Txn::new(id(), vec![append(b"k"), append(b"m")]).is_ok());
    }

    #[test]
    fn two_appends_on_one_key_are_a_duplicate() {
        assert_eq!(
            Txn::new(id(), vec![append(b"k"), append(b"k")]),
            Err(TxnError::DuplicateKey)
        );
    }

    #[test]
    fn a_scan_start_outside_the_prefix_is_refused() {
        let prefix = ScanPrefix::try_from(b"a/".to_vec()).unwrap();
        let limit = ScanLimit::try_from(10).unwrap();
        for start in [
            ScanStart::From(bytes_key(b"b")),
            ScanStart::After(bytes_key(b"b")),
            ScanStart::From(bytes_key(b"a")),
        ] {
            assert_eq!(
                Scan::new(prefix.clone(), Some(start), limit),
                Err(StartOutsidePrefix)
            );
        }
        for start in [
            None,
            Some(ScanStart::From(bytes_key(b"a/"))),
            Some(ScanStart::After(bytes_key(b"a/2"))),
        ] {
            assert!(Scan::new(prefix.clone(), start, limit).is_ok());
        }
        let all = ScanPrefix::try_from(vec![]).unwrap();
        assert!(Scan::new(all, Some(ScanStart::From(bytes_key(b"z"))), limit).is_ok());
    }

    #[test]
    fn scan_limit_is_1_to_1000() {
        assert!(ScanLimit::try_from(0).is_err());
        assert_eq!(ScanLimit::try_from(1).map(ScanLimit::get), Ok(1));
        assert_eq!(ScanLimit::try_from(1000).map(ScanLimit::get), Ok(1000));
        assert!(ScanLimit::try_from(1001).is_err());
    }
}
