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
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(from = "OwnedOpWire")]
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
    /// counter's entry key. Each `(counter key, n)` in `also` adds its `n` to that counter
    /// (0 if missing) and stores no entry. Each item of `put_if` writes its value only if its
    /// condition holds.
    Append {
        key: CounterKey,
        value: Value,
        n: NonZeroU64,
        also: Vec<(CounterKey, NonZeroU64)>,
        put_if: Vec<PutIf>,
    },
}

/// A put that an Append makes only if `cond` holds.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PutIf {
    pub key: Key,
    pub cond: Condition,
    pub value: Value,
}

/// The stored form of an [`Op`]. An Append with no `also` and no `put_if` is stored as
/// `Append`, and one with either as `AppendWith`.
#[derive(serde::Serialize, serde::Deserialize)]
enum OpWire<K, C, V, A, P> {
    Put(K, V, Option<Condition>),
    Delete(K, Option<Condition>),
    Check(K, Condition),
    Append(C, V, NonZeroU64),
    AppendWith(C, V, NonZeroU64, A, P),
}

type OwnedOpWire = OpWire<Key, CounterKey, Value, Vec<(CounterKey, NonZeroU64)>, Vec<PutIf>>;

impl serde::Serialize for Op {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let wire = match self {
            Self::Put { key, value, cond } => OpWire::Put(key, value, *cond),
            Self::Delete { key, cond } => OpWire::Delete(key, *cond),
            Self::Check { key, cond } => OpWire::Check(key, *cond),
            Self::Append {
                key,
                value,
                n,
                also,
                put_if,
            } if also.is_empty() && put_if.is_empty() => OpWire::Append(key, value, *n),
            Self::Append {
                key,
                value,
                n,
                also,
                put_if,
            } => OpWire::AppendWith(key, value, *n, also, put_if),
        };
        serde::Serialize::serialize(&wire, s)
    }
}

impl From<OwnedOpWire> for Op {
    fn from(wire: OwnedOpWire) -> Self {
        match wire {
            OpWire::Put(key, value, cond) => Self::Put { key, value, cond },
            OpWire::Delete(key, cond) => Self::Delete { key, cond },
            OpWire::Check(key, cond) => Self::Check { key, cond },
            OpWire::Append(key, value, n) => {
                OpWire::AppendWith(key, value, n, vec![], vec![]).into()
            }
            OpWire::AppendWith(key, value, n, also, put_if) => Self::Append {
                key,
                value,
                n,
                also,
                put_if,
            },
        }
    }
}

impl Op {
    pub fn key(&self) -> &Key {
        match self {
            Self::Put { key, .. } | Self::Delete { key, .. } | Self::Check { key, .. } => key,
            Self::Append { key, .. } => key.as_key(),
        }
    }
    /// The op's key, then the counter keys of an Append's `also` list.
    fn named_keys(&self) -> impl Iterator<Item = &Key> {
        let extra: &[(CounterKey, NonZeroU64)] = match self {
            Self::Append { also, .. } => also,
            _ => &[],
        };
        std::iter::once(self.key()).chain(extra.iter().map(|(c, _)| c.as_key()))
    }
    /// The keys of an Append's conditional puts.
    fn put_if_keys(&self) -> impl Iterator<Item = &Key> {
        let items: &[PutIf] = match self {
            Self::Append { put_if, .. } => put_if,
            _ => &[],
        };
        items.iter().map(|p| &p.key)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnError {
    NoOps,
    TooManyOps,
    DuplicateKey,
    /// A key an op touches starts with an Append's counter followed by `/`, or a conditional
    /// put's key is touched by anything else in the transaction.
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
        if !ops
            .iter()
            .flat_map(Op::named_keys)
            .all(|key| seen.insert(key))
        {
            return Err(TxnError::DuplicateKey);
        }
        let counters: BTreeSet<&[u8]> = (ops.iter())
            .filter(|op| matches!(op, Op::Append { .. }))
            .flat_map(Op::named_keys)
            .map(Key::as_bytes)
            .collect();
        let under_counter = |key: &Key| {
            let bytes = key.as_bytes();
            let slashes = bytes.iter().enumerate().filter(|(_, b)| **b == b'/');
            let mut parents = slashes.filter_map(|(i, _)| bytes.get(..i));
            parents.any(|parent| counters.contains(parent))
        };
        let mut puts = BTreeSet::new();
        let overlap = ops
            .iter()
            .flat_map(Op::put_if_keys)
            .any(|key| seen.contains(key) || !puts.insert(key))
            || seen.iter().chain(puts.iter()).any(|key| under_counter(key));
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
            also: vec![],
            put_if: vec![],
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

    fn append_with(k: &[u8], also: &[&[u8]], put_if: &[&[u8]]) -> Op {
        Op::Append {
            key: CounterKey::try_from(k.to_vec()).unwrap(),
            value: Value::try_from(vec![]).unwrap(),
            n: NonZeroU64::MIN,
            also: also
                .iter()
                .map(|c| (CounterKey::try_from(c.to_vec()).unwrap(), NonZeroU64::MIN))
                .collect(),
            put_if: put_if
                .iter()
                .map(|k| PutIf {
                    key: bytes_key(k),
                    cond: Condition::NotExists,
                    value: Value::try_from(vec![]).unwrap(),
                })
                .collect(),
        }
    }
    fn delete_at(k: &[u8]) -> Op {
        Op::Delete {
            key: bytes_key(k),
            cond: None,
        }
    }
    fn check_at(k: &[u8]) -> Op {
        Op::Check {
            key: bytes_key(k),
            cond: Condition::Exists,
        }
    }

    #[test]
    fn an_op_under_an_extra_counter_is_refused() {
        let ops = vec![append_with(b"i", &[b"c"], &[]), put_at(b"c/5")];
        assert_eq!(Txn::new(id(), ops), Err(TxnError::AppendOverlap));
        let ops = vec![put_at(b"c/x"), append_with(b"i", &[b"c"], &[])];
        assert_eq!(Txn::new(id(), ops), Err(TxnError::AppendOverlap));
    }

    #[test]
    fn keys_beside_an_extra_counter_are_not_overlap() {
        for other in [&b"cx"[..], b"c0", b"c-", b"b/1"] {
            let ops = vec![append_with(b"i", &[b"c"], &[]), put_at(other)];
            assert!(Txn::new(id(), ops).is_ok(), "{other:?}");
        }
    }

    #[test]
    fn another_op_on_a_conditional_put_key_is_refused() {
        for other in [put_at(b"s"), delete_at(b"s"), check_at(b"s")] {
            let ops = vec![append_with(b"i", &[], &[b"s"]), other];
            assert_eq!(Txn::new(id(), ops), Err(TxnError::AppendOverlap));
        }
    }

    #[test]
    fn a_conditional_put_key_under_a_counter_is_refused() {
        let overlapping = [
            append_with(b"i", &[], &[b"i/7"]),
            append_with(b"i", &[b"c"], &[b"c/7"]),
        ];
        for op in overlapping {
            assert_eq!(Txn::new(id(), vec![op]), Err(TxnError::AppendOverlap));
        }
    }

    #[test]
    fn an_extra_counter_under_another_counter_is_refused() {
        let op = append_with(b"i", &[b"c", b"c/7"], &[]);
        assert_eq!(Txn::new(id(), vec![op]), Err(TxnError::AppendOverlap));
    }

    #[test]
    fn a_conditional_put_key_that_is_a_counter_or_repeats_is_refused() {
        let overlapping = [
            append_with(b"i", &[], &[b"i"]),
            append_with(b"i", &[b"c"], &[b"c"]),
            append_with(b"i", &[], &[b"s", b"s"]),
        ];
        for op in overlapping {
            assert_eq!(Txn::new(id(), vec![op]), Err(TxnError::AppendOverlap));
        }
    }

    #[test]
    fn a_repeated_counter_in_one_append_is_a_duplicate() {
        for op in [
            append_with(b"i", &[b"i"], &[]),
            append_with(b"i", &[b"c", b"c"], &[]),
        ] {
            assert_eq!(Txn::new(id(), vec![op]), Err(TxnError::DuplicateKey));
        }
    }

    #[test]
    fn an_extra_counter_equal_to_another_ops_key_is_a_duplicate() {
        let cases = [
            vec![append_with(b"i", &[b"c"], &[]), put_at(b"c")],
            vec![append_with(b"i", &[b"c"], &[]), append(b"c")],
            vec![
                append_with(b"i", &[b"c"], &[]),
                append_with(b"j", &[b"c"], &[]),
            ],
            vec![append_with(b"i", &[], &[]), append_with(b"j", &[b"i"], &[])],
        ];
        for ops in cases {
            assert_eq!(Txn::new(id(), ops), Err(TxnError::DuplicateKey));
        }
    }

    #[test]
    fn one_append_may_carry_many_extra_counters_and_conditional_puts() {
        let counters: Vec<Vec<u8>> = (0..300).map(|n| format!("c{n}").into_bytes()).collect();
        let also: Vec<&[u8]> = counters.iter().map(Vec::as_slice).collect();
        let op = append_with(b"i", &also, &[b"s1", b"s2", b"s3", b"s4", b"s5"]);
        assert!(Txn::new(id(), vec![op]).is_ok());
    }
}
