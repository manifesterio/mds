//! Identifiers, positions and time. Every one is its own type: none converts to another.

newtype!(
    /// Position of an entry in a virtual table's log.
    ///
    /// A `LogPos` is not a [`Version`]:
    /// ```compile_fail
    /// use pulicat_core::{LogPos, Version};
    /// fn takes_version(_: Version) {}
    /// takes_version(LogPos::new(1));
    /// ```
    LogPos(u64)
);
newtype!(
    /// Client-supplied idempotency id. Not a [`BatchId`]:
    /// ```compile_fail
    /// use pulicat_core::{BatchId, TxnId};
    /// fn takes_batch(_: BatchId) {}
    /// takes_batch(TxnId::new([0; 16]));
    /// ```
    TxnId([u8; 16])
);
newtype!(
    /// Random per-process id.
    ReplicaId(u128)
);
newtype!(
    /// Identifies one loglet within a virtual table.
    LogletId(u64)
);
newtype!(
    /// Version of the chain record in the chain store (compare-and-swap target).
    ChainVersion(u64)
);
newtype!(
    /// Simulated or driver-supplied time in nanoseconds. The only time type core uses.
    Instant(u64)
);
newtype!(
    /// Identifies one snapshot of a virtual table; unique within the table.
    SnapshotId(u64)
);
newtype!(
    /// A checksum of a snapshot's stored bytes: the CRC-64/NVME of the whole object.
    SnapshotChecksum(u64)
);
newtype!(
    /// Wall-clock time in milliseconds since the Unix epoch. The caller supplies it; core never
    /// reads a clock.
    WallTime(u64)
);

impl LogPos {
    /// The following position; `None` on overflow.
    pub fn next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }

    /// fixed-width, zero-padded decimal key, so lexicographic order equals numeric order.
    pub fn as_key(self) -> [u8; 20] {
        decimal20(self.0)
    }
}

/// `n` as 20 zero-padded decimal digits.
pub(crate) fn decimal20(mut n: u64) -> [u8; 20] {
    let mut out = [b'0'; 20];
    for slot in out.iter_mut().rev() {
        *slot = b'0'.saturating_add(u8::try_from(n % 10).unwrap_or(0));
        n /= 10;
    }
    out
}

/// The value of exactly 20 ASCII digits, or `None` for any other bytes or a value past `u64`.
pub(crate) fn decimal(digits: &[u8]) -> Option<u64> {
    if digits.len() != 20 {
        return None;
    }
    digits.iter().try_fold(0_u64, |n, b| {
        let digit = b.checked_sub(b'0').filter(|d| *d <= 9)?;
        n.checked_mul(10)?.checked_add(u64::from(digit))
    })
}

impl ChainVersion {
    /// The following version; `None` on overflow.
    pub fn next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

/// Identity of a committed transaction: the log position of its entry, plus its index in
/// that entry. Ordered by `(pos, idx)`. Fields are private:
/// ```compile_fail
/// use pulicat_core::{LogPos, Version};
/// let _ = Version { pos: LogPos::new(1), idx: 0 };
/// ```
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct Version {
    pos: LogPos,
    idx: u16,
}

impl Version {
    pub const fn new(pos: LogPos, idx: u16) -> Self {
        Self { pos, idx }
    }
    pub const fn pos(self) -> LogPos {
        self.pos
    }
    pub const fn idx(self) -> u16 {
        self.idx
    }
}

/// Identity of one batch of transactions written as one entry.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct BatchId {
    replica: ReplicaId,
    seq: u64,
}

impl BatchId {
    pub const fn new(replica: ReplicaId, seq: u64) -> Self {
        Self { replica, seq }
    }
    pub const fn replica(self) -> ReplicaId {
        self.replica
    }
    pub const fn seq(self) -> u64 {
        self.seq
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_pos_next_is_checked() {
        assert_eq!(LogPos::new(1).next(), Some(LogPos::new(2)));
        assert_eq!(LogPos::new(u64::MAX).next(), None);
        assert_eq!(ChainVersion::new(u64::MAX).next(), None);
    }

    #[test]
    fn as_key_sorts_like_numbers() {
        assert_eq!(&LogPos::new(42).as_key(), b"00000000000000000042");
        assert!(LogPos::new(9).as_key() < LogPos::new(10).as_key());
        assert_eq!(&LogPos::new(u64::MAX).as_key(), b"18446744073709551615");
    }

    #[test]
    fn version_orders_by_pos_then_idx() {
        let v = |p, i| Version::new(LogPos::new(p), i);
        assert!(v(1, 9) < v(2, 0));
        assert!(v(2, 0) < v(2, 1));
    }
}
