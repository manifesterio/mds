//! The storage contract: the only IO boundary. Requests and responses are plain data,
//! so the simulator can inject faults on any call without knowing the backend.
use crate::{LogPos, LogletId, WallTime, decimal};
use std::num::NonZeroU32;

bounded_bytes!(
    /// Backend key, 1..=1024 bytes.
    StoreKey, 1, 1024
);
bounded_bytes!(
    /// Backend value, up to 399 KiB. `DynamoDB`'s 400 KB item limit also counts keys and attribute
    /// names, which get the remaining 1 KiB; entries stay under 350 KiB.
    StoreValue, 0, 399 * 1024
);
bounded_bytes!(
    /// Opaque version token: an S3 entity tag, a Dynamo `version` attribute, a Postgres version column.
    StoreVersion, 1, 1024
);

impl StoreValue {
    /// A value from a fixed-size array. The length is checked when the code is compiled, so this
    /// cannot produce an out-of-bounds value.
    pub(crate) fn from_array<const N: usize>(bytes: [u8; N]) -> Self {
        const { assert!(N <= Self::MAX_LEN) };
        Self(bytes.to_vec())
    }
}

impl StoreKey {
    /// The key's group: its bytes up to and including the first `/`, or the whole key when it has
    /// none. All slot keys of one loglet share a group; the chain key is a group of its own.
    /// A listing never goes past the group of its start key.
    pub fn group(&self) -> &[u8] {
        let bytes = self.as_bytes();
        bytes
            .split_inclusive(|b| *b == b'/')
            .next()
            .unwrap_or(bytes)
    }

    /// The slot key of position `pos` in loglet `loglet`:
    /// `<loglet, 20 digits>/<position, 20 digits>`. Both parts are zero-padded decimal, so byte
    /// order equals numeric order, and different loglets never share a key.
    pub fn for_slot(loglet: LogletId, pos: LogPos) -> Self {
        let (loglet, pos) = (crate::decimal20(loglet.get()), pos.as_key());
        let mut key = [b'/'; 41];
        for (dst, src) in key
            .iter_mut()
            .zip(loglet.iter().chain(b"/").chain(pos.iter()))
        {
            *dst = *src;
        }
        Self::from_array(key)
    }

    /// The loglet and position of a slot key, or `None` for the chain key or any other shape.
    /// A slot key is exactly 20 ASCII digits, `/`, and 20 ASCII digits, each part within `u64`.
    pub fn slot(&self) -> Option<(LogletId, LogPos)> {
        let (loglet, rest) = self.as_bytes().split_at_checked(20)?;
        let pos = rest.strip_prefix(b"/")?;
        Some((LogletId::new(decimal(loglet)?), LogPos::new(decimal(pos)?)))
    }

    /// The slot key of the next position in the same loglet, or `None` for a key that is not a
    /// slot key or holds the last position.
    pub fn next_slot(&self) -> Option<Self> {
        let (loglet, pos) = self.slot()?;
        Some(Self::for_slot(loglet, pos.next()?))
    }

    /// A key from a fixed-size array. The length is checked when the code is compiled, so this
    /// cannot produce an out-of-bounds key.
    pub(crate) fn from_array<const N: usize>(bytes: [u8; N]) -> Self {
        const { assert!(N >= 1 && N <= 1024) };
        Self(bytes.to_vec())
    }
}

newtype!(
    /// Maximum number of items a `ListFrom` may return; always at least 1.
    ListLimit(NonZeroU32)
);

/// One reply to a listing: items in ascending key order, and whether the listing is finished.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    items: Vec<Stored>,
    exhausted: bool,
}

impl Page {
    /// `exhausted` says that the position after the last one in `items` (or the start position,
    /// when there are none) holds nothing, so the run has ended.
    /// A page with no items is always exhausted, so a caller that reads on while pages are not
    /// exhausted always ends.
    pub fn new(items: Vec<Stored>, exhausted: bool) -> Self {
        let exhausted = exhausted || items.is_empty();
        Self { items, exhausted }
    }
    pub fn items(&self) -> &[Stored] {
        &self.items
    }
    pub fn into_items(self) -> Vec<Stored> {
        self.items
    }
    pub const fn exhausted(&self) -> bool {
        self.exhausted
    }
}

/// A value as stored, with the version token the backend gave it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    key: StoreKey,
    value: StoreValue,
    version: StoreVersion,
}

impl Stored {
    pub fn new(key: StoreKey, value: StoreValue, version: StoreVersion) -> Self {
        Self {
            key,
            value,
            version,
        }
    }
    pub fn key(&self) -> &StoreKey {
        &self.key
    }
    pub fn value(&self) -> &StoreValue {
        &self.value
    }
    pub fn version(&self) -> &StoreVersion {
        &self.version
    }
}

/// One call to the backend, as data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreRequest {
    PutIfAbsent {
        key: StoreKey,
        value: StoreValue,
    },
    PutIfVersion {
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    },
    Get {
        key: StoreKey,
    },
    /// One page of the run of items at consecutive positions of `from`'s group, starting exactly
    /// at `from`; see [`CasStore::list_from`]. `exhausted` means the position after the last item
    /// in the page (or `from`, for an empty page) holds nothing.
    ListFrom {
        from: StoreKey,
        limit: ListLimit,
    },
}

/// Definite results of `PutIfAbsent`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutIfAbsentOutcome {
    Written(StoreVersion),
    AlreadyExists,
}

/// Definite results of `PutIfVersion`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutIfVersionOutcome {
    Written(StoreVersion),
    VersionMismatch,
}

/// Why a write produced no definite answer. Callers must match on every variant:
/// ```compile_fail
/// use pulicat_core::WriteError;
/// fn f(e: WriteError) { match e { WriteError::Unavailable => {}, WriteError::Throttled => {} } }
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteError {
    /// Definitely not applied; safe to retry.
    Unavailable,
    /// Definitely not applied; back off, then retry.
    Throttled,
    /// A write may or may not have been applied (timeout, connection loss). The caller must
    /// read back to find out; it must never treat this as a failure.
    Indeterminate,
}

/// Why a read failed. A read changes nothing, so it can never be indeterminate:
/// ```compile_fail
/// use pulicat_core::ReadError;
/// let _ = ReadError::Indeterminate;
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadError {
    /// The backend could not be reached; safe to retry.
    Unavailable,
    /// The backend asked us to slow down; back off, then retry.
    Throttled,
}

/// A store's answer and the time on the store's own clock when it gave it. `at` is `None` when
/// the answer names no time, as when no answer came and `value` is an error made here.
///
/// The time must come from the store, never from this process, whose clock can be wrong and
/// whose reading is late after a pause. When one answer takes several backend calls, it is the
/// latest time among those that decide `value`. The adapter must not add to it: a chain read whose
/// time is later than the read itself makes the chain look younger than it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timed<T> {
    pub value: T,
    pub at: Option<WallTime>,
}

impl<T> Timed<T> {
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Timed<U> {
        Timed {
            value: f(self.value),
            at: self.at,
        }
    }
}

/// A backend reply, one variant per request kind (used by the simulator's message layer).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreResponse {
    PutIfAbsent(Result<PutIfAbsentOutcome, WriteError>),
    PutIfVersion(Result<PutIfVersionOutcome, WriteError>),
    Get(Result<Option<Stored>, ReadError>),
    ListFrom(Result<Page, ReadError>),
}

impl StoreResponse {
    /// The error that says nothing is known, in place of an answer that must not be used; `None`
    /// if this already is an error.
    pub(crate) fn unusable(&self) -> Option<Self> {
        match self {
            Self::PutIfAbsent(Ok(_)) => Some(Self::PutIfAbsent(Err(WriteError::Indeterminate))),
            Self::PutIfVersion(Ok(_)) => Some(Self::PutIfVersion(Err(WriteError::Indeterminate))),
            Self::Get(Ok(_)) => Some(Self::Get(Err(ReadError::Unavailable))),
            Self::ListFrom(Ok(_)) => Some(Self::ListFrom(Err(ReadError::Unavailable))),
            _ => None,
        }
    }
}

/// What every backend adapter implements; the four methods mirror [`StoreRequest`]. Every
/// definite answer carries the store's time.
pub trait CasStore: Send + Sync {
    fn put_if_absent(
        &self,
        key: StoreKey,
        value: StoreValue,
    ) -> impl Future<Output = Timed<Result<PutIfAbsentOutcome, WriteError>>> + Send;
    /// Replaces the value of `key` when its current version is `expected`. Only the chain key is
    /// ever replaced; a log slot is written once, so a replace on a slot key answers
    /// `Unavailable` and changes nothing.
    fn put_if_version(
        &self,
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    ) -> impl Future<Output = Timed<Result<PutIfVersionOutcome, WriteError>>> + Send;
    fn get(
        &self,
        key: StoreKey,
    ) -> impl Future<Output = Timed<Result<Option<Stored>, ReadError>>> + Send;
    /// One bounded round of backend work (one query, or one fixed batch of reads made together)
    /// that returns one [`Page`]: the run of items at consecutive positions of the group of
    /// `from` (see [`StoreKey::group`]), starting exactly at `from`, ascending, at most `limit`.
    /// The run ends at the first missing position: no item after a missing position and no item
    /// of another group is ever returned, so a listing from a missing position is empty. A page
    /// may hold fewer than `limit` items while the run goes on; it is exhausted only when the
    /// position after its last item (or `from`, for an empty page) holds nothing. A caller that
    /// wants more reads on from the position after the last item while the page is not
    /// exhausted. For the chain key the page is the chain item or nothing, and exhausted.
    fn list_from(
        &self,
        from: StoreKey,
        limit: ListLimit,
    ) -> impl Future<Output = Timed<Result<Page, ReadError>>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(bytes: &[u8]) -> StoreKey {
        StoreKey::try_from(bytes.to_vec()).unwrap()
    }

    #[test]
    fn slot_key_group_is_its_loglet_prefix() {
        let k = key(b"00000000000000000007/00000000000000000042");
        assert_eq!(k.group(), b"00000000000000000007/");
        assert_eq!(k.group().len(), 21);
    }

    #[test]
    fn positions_of_one_loglet_share_a_group_and_loglets_differ() {
        let a = key(b"00000000000000000007/00000000000000000001");
        let b = key(b"00000000000000000007/00000000000000000002");
        let c = key(b"00000000000000000008/00000000000000000001");
        assert_eq!(a.group(), b.group());
        assert_ne!(a.group(), c.group());
    }

    #[test]
    fn a_key_without_a_slash_is_its_own_group() {
        assert_eq!(key(b"chain").group(), b"chain");
    }

    fn parts(loglet: u64, pos: u64) -> (LogletId, LogPos) {
        (LogletId::new(loglet), LogPos::new(pos))
    }

    #[test]
    fn a_slot_key_is_built_from_its_loglet_and_position() {
        assert_eq!(
            StoreKey::for_slot(LogletId::new(7), LogPos::new(42)),
            key(b"00000000000000000007/00000000000000000042")
        );
        assert_eq!(
            StoreKey::for_slot(LogletId::new(u64::MAX), LogPos::new(u64::MAX)),
            key(b"18446744073709551615/18446744073709551615")
        );
    }

    #[test]
    fn slot_keys_parse_back() {
        assert_eq!(
            key(b"00000000000000000007/00000000000000000042").slot(),
            Some(parts(7, 42))
        );
        assert_eq!(
            key(b"00000000000000000000/00000000000000000000").slot(),
            Some(parts(0, 0))
        );
        for (loglet, pos) in [(0, 0), (7, 42), (9, 10), (u64::MAX, u64::MAX)] {
            let k = StoreKey::for_slot(LogletId::new(loglet), LogPos::new(pos));
            assert_eq!(k.slot(), Some(parts(loglet, pos)));
        }
    }

    #[test]
    fn other_shapes_are_not_slot_keys() {
        for bad in [
            "chain",
            "/",
            "7/42",
            "00000000000000000007",
            "00000000000000000007/",
            "/00000000000000000042",
            "00000000000000000007/0000000000000000004",
            "0000000000000000007/00000000000000000042",
            "00000000000000000007/000000000000000000420",
            "000000000000000000070/00000000000000000042",
            "00000000000000000007/0000000000000000004x",
            "0000000000000000000a/00000000000000000042",
            "+0000000000000000007/00000000000000000042",
            "00000000000000000007/+0000000000000000042",
            "00000000000000000007/ 0000000000000000042",
            "00000000000000000007-00000000000000000042",
            "00000000000000000007/00000000000000000042/",
            "00000000000000000007/00000000000000000042/0",
            "00000000000000000007//00000000000000000042",
            "18446744073709551616/00000000000000000000",
            "00000000000000000000/18446744073709551616",
            "99999999999999999999/99999999999999999999",
        ] {
            assert_eq!(key(bad.as_bytes()).slot(), None, "{bad}");
            assert_eq!(key(bad.as_bytes()).next_slot(), None, "{bad}");
        }
        let non_utf8: Vec<u8> = b"00000000000000000007/00000000000000000042"
            .iter()
            .map(|b| if *b == b'7' { 0xff } else { *b })
            .collect();
        assert_eq!(key(&non_utf8).slot(), None);
        assert_eq!(key(&[0xff, 0xfe]).slot(), None);
        assert_eq!(key(&[0xff, 0xfe]).next_slot(), None);
    }

    #[test]
    fn the_next_slot_is_the_next_position_of_the_same_loglet() {
        assert_eq!(
            key(b"00000000000000000007/00000000000000000042").next_slot(),
            Some(key(b"00000000000000000007/00000000000000000043"))
        );
        assert_eq!(
            key(b"00000000000000000007/00000000000000000009").next_slot(),
            Some(key(b"00000000000000000007/00000000000000000010"))
        );
        let k = StoreKey::for_slot(LogletId::new(3), LogPos::new(99));
        let next = k.next_slot().unwrap();
        assert_eq!(next.slot(), Some(parts(3, 100)));
        assert_eq!(next.group(), k.group());
    }

    #[test]
    fn the_last_position_has_no_next_and_the_loglet_is_never_left() {
        let last = StoreKey::for_slot(LogletId::new(7), LogPos::new(u64::MAX));
        assert_eq!(last.next_slot(), None);
        let very_last = StoreKey::for_slot(LogletId::new(u64::MAX), LogPos::new(u64::MAX));
        assert_eq!(very_last.next_slot(), None);
        let below = StoreKey::for_slot(LogletId::new(7), LogPos::new(u64::MAX - 1));
        assert_eq!(below.next_slot(), Some(last));
    }

    #[test]
    fn the_chain_key_has_no_next() {
        assert_eq!(crate::chain_key().slot(), None);
        assert_eq!(crate::chain_key().next_slot(), None);
    }
}
