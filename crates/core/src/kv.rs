//! The replicated key-value state and the pure function that applies log entries to it.
//!
//! [`KvState`] is everything a replica must hold to give the same answers as every other
//! replica at the same position: the keys, the position applied so far, and the dedup table.
//! It reads no clock and sends no message, so replicas and tests drive it the same way.
use crate::{DataEntry, Key, LogPos, TxnId, TxnOutcome, Value, Version};
use std::collections::{BTreeMap, VecDeque};

/// How many log positions a transaction's outcome is remembered for. A transaction applied at
/// position `q` is remembered while the last applied position `p` satisfies `p - q < DEDUP_WINDOW`.
/// A retry that arrives later than that is applied as a new transaction.
pub const DEDUP_WINDOW: u64 = 8192;

/// The state after applying every entry below [`KvState::applied`], in log order.
///
/// Applying an entry:
/// - Its transactions apply one after another, in order. A transaction's version is
///   `Version { pos, idx }`, where `idx` is its index in the entry.
/// - All conditions of a transaction are checked against the state just before that
///   transaction, including the effects of earlier transactions in the same entry. If one
///   fails, nothing is written and the outcome is `Aborted` with the first failing op. If all
///   pass, every write applies and every written key gets the transaction's version.
/// - A transaction whose id is in the dedup table is not applied again; its recorded outcome
///   is returned instead. This includes a repeat inside the same entry.
/// - Every other transaction's outcome, committed or aborted, is recorded under its id.
/// - After the entry, records of transactions applied at positions `q` with
///   `q + DEDUP_WINDOW <= pos` are dropped.
///
/// The dedup table is part of the state, and it changes only through `apply_entry`, so every
/// replica at the same position holds the same table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvState {
    next: LogPos,
    map: BTreeMap<Key, (Version, Value)>,
    dedup: BTreeMap<TxnId, TxnOutcome>,
    /// Ids recorded per position, oldest first, so trimming does not scan the table.
    recorded: VecDeque<(LogPos, Vec<TxnId>)>,
}

impl KvState {
    /// The state before any entry.
    pub fn new() -> Self {
        Self {
            next: LogPos::new(0),
            map: BTreeMap::new(),
            dedup: BTreeMap::new(),
            recorded: VecDeque::new(),
        }
    }
    /// The first position not applied yet. Everything below it has been applied.
    pub const fn applied(&self) -> LogPos {
        self.next
    }
    /// The version and value of `key`, or `None` if it is absent.
    pub fn get(&self, key: &Key) -> Option<&(Version, Value)> {
        self.map.get(key)
    }
    /// Every key in order.
    pub fn iter(&self) -> impl Iterator<Item = (&Key, &(Version, Value))> {
        self.map.iter()
    }
    /// The recorded outcome of `id`, if it is inside the dedup window.
    pub fn outcome(&self, id: &TxnId) -> Option<TxnOutcome> {
        self.dedup.get(id).copied()
    }
    /// How many outcomes are remembered.
    pub fn dedup_len(&self) -> usize {
        self.dedup.len()
    }
    /// Applies the entry at `pos`, which must equal [`applied`](Self::applied); afterwards
    /// `applied` is `pos + 1`. Returns one outcome per transaction, in entry order. If `pos`
    /// is not the next position, nothing changes and the result is empty.
    pub fn apply_entry(&mut self, pos: LogPos, entry: &DataEntry) -> Vec<TxnOutcome> {
        todo!("apply {pos:?} {entry:?}")
    }
}

impl Default for KvState {
    fn default() -> Self {
        Self::new()
    }
}
