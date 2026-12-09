//! The replicated key-value state and the pure function that applies log entries to it.
//!
//! [`KvState`] is everything a replica must hold to give the same answers as every other
//! replica at the same position: the keys, the position applied so far, and the dedup table.
//! It reads no clock and sends no message, so replicas and tests drive it the same way.
use crate::{
    AbortReason, Condition, DataEntry, Key, LogPos, Op, OpIndex, Scan, Txn, TxnId, TxnOutcome,
    Value, Version,
};
use rpds::{QueueSync, RedBlackTreeMapSync};
use std::ops::Bound;
use std::sync::Arc;

/// The positions that recorded outcomes, oldest first, with the transaction ids of each.
pub(crate) type Groups = QueueSync<(LogPos, Arc<[TxnId]>)>;

/// The keys with their versions and values. Nodes are shared between copies, so cloning the
/// map copies no entry.
type KeyMap = RedBlackTreeMapSync<Arc<Key>, Arc<(Version, Value)>>;

/// The default number of log positions a transaction's outcome is remembered for. A
/// transaction applied at position `q` is remembered for entries at positions `p` with
/// `p - q < window`. A retry that arrives later is applied as a new transaction.
pub const DEDUP_WINDOW: u64 = 8192;

/// `apply_entry` was given a position other than the next one to apply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotNext {
    /// The position that must be applied next.
    pub expected: LogPos,
}

display_as_debug!(NotNext);

/// A defect to inject into apply, to show the checks catch it.
#[cfg(feature = "planted-bugs")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KvBug {
    /// Check conditions against the state at the start of the entry, ignoring the effects of
    /// earlier transactions in it.
    StaleConditions,
    /// An aborted transaction keeps the writes of the ops before the failing one.
    KeepPartialWrites,
    /// Never look a transaction id up, so a repeat is applied again.
    SkipDedup,
}

/// The state after applying every entry below [`KvState::applied`], in log order.
///
/// Applying an entry:
/// - Records of transactions applied at positions `q` with `q + window <= pos` are dropped
///   first, so a transaction is a repeat only if `pos - q < window`.
/// - Its transactions apply one after another, in order. A transaction's version is
///   `Version { pos, idx }`, where `idx` is its index in the entry.
/// - All conditions of a transaction are checked against the state just before that
///   transaction, including the effects of earlier transactions in the same entry. If one
///   fails, nothing is written and the outcome is `Aborted` with the first failing op. If all
///   pass, every write applies and every written key gets the transaction's version.
/// - A transaction whose id is in the dedup table is not applied again; its recorded outcome
///   is returned instead. This includes a repeat inside the same entry.
/// - Every other transaction's outcome, committed or aborted, is recorded under its id.
///
/// The dedup table is part of the state, and it changes only through `apply_entry`, so every
/// replica at the same position holds the same table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvState {
    window: u64,
    next: LogPos,
    map: KeyMap,
    dedup: RedBlackTreeMapSync<TxnId, TxnOutcome>,
    /// Ids recorded per position, oldest first, so trimming does not scan the table.
    recorded: Groups,
    #[cfg(feature = "planted-bugs")]
    bug: Option<KvBug>,
}

impl Default for KvState {
    fn default() -> Self {
        Self::new(DEDUP_WINDOW)
    }
}

/// The first failing condition of `ops` against `map`, if any.
fn first_failure(map: &KeyMap, ops: &[Op]) -> Option<(usize, AbortReason)> {
    ops.iter().enumerate().find_map(|(i, op)| {
        let (key, cond) = match op {
            Op::Put { key, cond, .. } | Op::Delete { key, cond } => (key, (*cond)?),
            Op::Check { key, cond } => (key, *cond),
            Op::Append { .. } => unimplemented!("checking an append against the state"),
        };
        let actual = map.get(key).map(|entry| entry.0);
        let reason = match cond {
            Condition::Exists => actual.is_none().then_some(AbortReason::KeyMissing),
            Condition::NotExists => actual.is_some().then_some(AbortReason::KeyExists),
            Condition::VersionEq(v) => {
                (actual != Some(v)).then_some(AbortReason::VersionMismatch { actual })
            }
        };
        reason.map(|r| (i, r))
    })
}

impl KvState {
    /// The state before any entry. A `window` of 0 is treated as 1.
    pub fn new(window: u64) -> Self {
        Self {
            window: window.max(1),
            next: LogPos::new(0),
            map: RedBlackTreeMapSync::new_sync(),
            dedup: RedBlackTreeMapSync::new_sync(),
            recorded: QueueSync::new_sync(),
            #[cfg(feature = "planted-bugs")]
            bug: None,
        }
    }
    #[cfg(feature = "planted-bugs")]
    #[must_use]
    pub fn with_bug(mut self, bug: KvBug) -> Self {
        self.bug = Some(bug);
        self
    }
    /// The first position not applied yet. Everything below it has been applied.
    pub const fn applied(&self) -> LogPos {
        self.next
    }
    /// The version and value of `key`, or `None` if it is absent.
    pub fn get(&self, key: &Key) -> Option<&(Version, Value)> {
        self.map.get(key).map(|entry| &**entry)
    }
    /// Every key in order.
    pub fn iter(&self) -> impl Iterator<Item = (&Key, &(Version, Value))> {
        self.map.iter().map(|(key, entry)| (&**key, &**entry))
    }
    /// The recorded outcome of `id`, if it is inside the dedup window.
    pub fn outcome(&self, id: &TxnId) -> Option<TxnOutcome> {
        self.dedup.get(id).cloned()
    }
    /// How many outcomes are remembered.
    pub fn dedup_len(&self) -> usize {
        self.dedup.size()
    }
    /// The dedup window, the number of keys, and a copy of the position groups, oldest first.
    pub(crate) fn shape(&self) -> (u64, u64, Groups) {
        (self.window, self.map.size() as u64, self.recorded.clone())
    }
    /// One page of `scan`: the keys, versions and values, and the last key returned if more
    /// keys under the prefix may follow.
    pub fn scan(&self, scan: &Scan) -> (Vec<(Key, Version, Value)>, Option<Key>) {
        let _ = (self, scan);
        unimplemented!("reading one page of a scan")
    }
    /// The keys after `after` (all keys if `None`), in order.
    pub(crate) fn entries_after(
        &self,
        after: Option<&Key>,
    ) -> impl Iterator<Item = (&Key, &(Version, Value))> {
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        let range = self.map.range::<Key, _>((from, Bound::Unbounded));
        range.map(|(key, entry)| (&**key, &**entry))
    }
    /// An empty state that has applied every position below `applied`, to be filled with
    /// `restore_key` and `restore_group`.
    pub(crate) fn restoring(window: u64, applied: LogPos) -> Self {
        Self {
            next: applied,
            ..Self::new(window)
        }
    }
    pub(crate) fn restore_key(&mut self, key: Key, version: Version, value: Value) {
        self.map
            .insert_mut(Arc::new(key), Arc::new((version, value)));
    }
    /// Remembers the outcomes of the transactions applied at `pos`; call oldest group first.
    pub(crate) fn restore_group(&mut self, pos: LogPos, group: Vec<(TxnId, TxnOutcome)>) {
        self.recorded
            .enqueue_mut((pos, group.iter().map(|(id, _)| *id).collect()));
        for (id, outcome) in group {
            self.dedup.insert_mut(id, outcome);
        }
    }
    /// Applies the entry at `pos`, which must equal [`applied`](Self::applied); afterwards
    /// `applied` is `pos + 1`. Returns one outcome per transaction, in entry order. At any
    /// other position nothing changes and the error names the expected one.
    pub fn apply_entry(
        &mut self,
        pos: LogPos,
        entry: &DataEntry,
    ) -> Result<Vec<TxnOutcome>, NotNext> {
        if pos != self.next {
            return Err(NotNext {
                expected: self.next,
            });
        }
        while let Some((q, ids)) = self.recorded.peek() {
            if q.get().saturating_add(self.window) > pos.get() {
                break;
            }
            for id in ids.iter() {
                self.dedup.remove_mut(id);
            }
            self.recorded.dequeue_mut();
        }
        let start = self.stale_conditions().then(|| self.map.clone());
        let mut fresh = Vec::new();
        let mut outcomes = Vec::new();
        for (i, txn) in entry.txns().iter().enumerate() {
            let known = if self.skip_dedup() {
                None
            } else {
                self.dedup.get(&txn.id()).cloned()
            };
            let outcome = known.unwrap_or_else(|| {
                let version = Version::new(pos, u16::try_from(i).unwrap_or(u16::MAX));
                let outcome = self.apply_txn(txn, version, start.as_ref());
                self.dedup.insert_mut(txn.id(), outcome.clone());
                fresh.push(txn.id());
                outcome
            });
            outcomes.push(outcome);
        }
        if !fresh.is_empty() {
            self.recorded.enqueue_mut((pos, fresh.into()));
        }
        self.next = LogPos::new(pos.get().saturating_add(1));
        Ok(outcomes)
    }

    /// Checks `txn` against `start` (or the current map) and writes it if every condition holds.
    fn apply_txn(&mut self, txn: &Txn, version: Version, start: Option<&KeyMap>) -> TxnOutcome {
        let failure = first_failure(start.unwrap_or(&self.map), txn.ops());
        let keep = failure.map_or(txn.ops().len(), |(i, _)| {
            if self.keep_partial_writes() { i } else { 0 }
        });
        for op in txn.ops().iter().take(keep) {
            match op {
                Op::Put { key, value, .. } => {
                    self.map
                        .insert_mut(Arc::new(key.clone()), Arc::new((version, value.clone())));
                }
                Op::Delete { key, .. } => {
                    self.map.remove_mut(key);
                }
                Op::Check { .. } => {}
                Op::Append { .. } => unimplemented!("applying an append"),
            }
        }
        match failure {
            None => TxnOutcome::Committed {
                version,
                counters: Vec::new(),
            },
            Some((i, reason)) => TxnOutcome::Aborted {
                failed_op: OpIndex::new(u8::try_from(i).unwrap_or(u8::MAX)),
                reason,
            },
        }
    }
}

#[cfg(feature = "planted-bugs")]
impl KvState {
    fn stale_conditions(&self) -> bool {
        self.bug == Some(KvBug::StaleConditions)
    }
    fn keep_partial_writes(&self) -> bool {
        self.bug == Some(KvBug::KeepPartialWrites)
    }
    fn skip_dedup(&self) -> bool {
        self.bug == Some(KvBug::SkipDedup)
    }
}

#[cfg(not(feature = "planted-bugs"))]
#[allow(clippy::unused_self)]
impl KvState {
    const fn stale_conditions(&self) -> bool {
        false
    }
    const fn keep_partial_writes(&self) -> bool {
        false
    }
    const fn skip_dedup(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BatchId, ReplicaId};

    fn key(k: u8) -> Key {
        Key::try_from(vec![k]).unwrap()
    }
    fn val(v: u8) -> Value {
        Value::try_from(vec![v]).unwrap()
    }
    fn put(k: u8, v: u8, cond: Option<Condition>) -> Op {
        Op::Put {
            key: key(k),
            value: val(v),
            cond,
        }
    }
    fn txn(id: u8, ops: Vec<Op>) -> Txn {
        Txn::new(TxnId::new([id; 16]), ops).unwrap()
    }
    fn entry(pos: u64, txns: Vec<Txn>) -> DataEntry {
        DataEntry::new(BatchId::new(ReplicaId::new(1), pos), txns).unwrap()
    }
    fn apply(kv: &mut KvState, pos: u64, txns: Vec<Txn>) -> Vec<TxnOutcome> {
        kv.apply_entry(LogPos::new(pos), &entry(pos, txns)).unwrap()
    }
    fn v(pos: u64, idx: u16) -> Version {
        Version::new(LogPos::new(pos), idx)
    }
    fn committed(version: Version) -> TxnOutcome {
        TxnOutcome::Committed {
            version,
            counters: vec![],
        }
    }
    fn aborted(i: u8, reason: AbortReason) -> TxnOutcome {
        TxnOutcome::Aborted {
            failed_op: OpIndex::new(i),
            reason,
        }
    }

    #[test]
    fn versions_are_pos_and_index() {
        let mut kv = KvState::new(8);
        let out = apply(
            &mut kv,
            0,
            vec![txn(1, vec![put(1, 1, None)]), txn(2, vec![put(2, 2, None)])],
        );
        assert_eq!(out, vec![committed(v(0, 0)), committed(v(0, 1))]);
        assert_eq!(kv.get(&key(2)), Some(&(v(0, 1), val(2))));
        assert_eq!(kv.applied(), LogPos::new(1));
    }

    #[test]
    fn each_abort_reason() {
        let mut kv = KvState::new(8);
        apply(&mut kv, 0, vec![txn(1, vec![put(1, 1, None)])]);
        let out = apply(
            &mut kv,
            1,
            vec![
                txn(2, vec![put(1, 2, Some(Condition::NotExists))]),
                txn(3, vec![put(9, 2, None), put(2, 2, Some(Condition::Exists))]),
                txn(
                    4,
                    vec![Op::Check {
                        key: key(1),
                        cond: Condition::VersionEq(v(5, 5)),
                    }],
                ),
            ],
        );
        assert_eq!(
            out,
            vec![
                aborted(0, AbortReason::KeyExists),
                aborted(1, AbortReason::KeyMissing),
                aborted(
                    0,
                    AbortReason::VersionMismatch {
                        actual: Some(v(0, 0))
                    }
                ),
            ]
        );
        assert_eq!(kv.get(&key(9)), None, "aborted txn wrote nothing");
        assert_eq!(kv.get(&key(1)), Some(&(v(0, 0), val(1))));
    }

    #[test]
    fn conditions_see_earlier_txns_in_the_entry() {
        let mut kv = KvState::new(8);
        let out = apply(
            &mut kv,
            0,
            vec![
                txn(1, vec![put(1, 1, None)]),
                txn(2, vec![put(1, 2, Some(Condition::VersionEq(v(0, 0))))]),
                txn(3, vec![put(1, 3, Some(Condition::NotExists))]),
            ],
        );
        assert_eq!(
            out.iter().skip(1).cloned().collect::<Vec<_>>(),
            vec![committed(v(0, 1)), aborted(0, AbortReason::KeyExists)]
        );
    }

    #[test]
    fn delete_of_missing_key_commits() {
        let mut kv = KvState::new(8);
        let del = Op::Delete {
            key: key(1),
            cond: None,
        };
        assert_eq!(
            apply(&mut kv, 0, vec![txn(1, vec![del])]),
            vec![committed(v(0, 0))]
        );
    }

    #[test]
    fn repeat_returns_recorded_outcome_until_the_window_passes() {
        let mut kv = KvState::new(3);
        let first = apply(&mut kv, 0, vec![txn(1, vec![put(1, 1, None)])]);
        // Same entry, and entries 1 and 2 (distance 0, 1, 2 < 3): not applied again.
        let out = apply(
            &mut kv,
            1,
            vec![txn(1, vec![put(1, 9, None)]), txn(1, vec![put(1, 9, None)])],
        );
        assert_eq!(out, [first.clone(), first.clone()].concat());
        let out = apply(&mut kv, 2, vec![txn(1, vec![put(1, 9, None)])]);
        assert_eq!(out, first);
        assert_eq!(kv.get(&key(1)), Some(&(v(0, 0), val(1))));
        // Distance 3: the record is gone and the txn applies as new.
        let out = apply(&mut kv, 3, vec![txn(1, vec![put(1, 9, None)])]);
        assert_eq!(out, vec![committed(v(3, 0))]);
    }

    #[test]
    fn records_are_trimmed() {
        let mut kv = KvState::new(2);
        apply(&mut kv, 0, vec![txn(1, vec![put(1, 1, None)])]);
        apply(&mut kv, 1, vec![txn(2, vec![put(2, 1, None)])]);
        assert_eq!(kv.dedup_len(), 2);
        apply(&mut kv, 2, vec![txn(3, vec![put(3, 1, None)])]);
        assert_eq!(kv.outcome(&TxnId::new([1; 16])), None);
        assert_eq!(kv.dedup_len(), 2);
    }

    #[test]
    fn wrong_position_is_refused() {
        let mut kv = KvState::new(8);
        let e = entry(5, vec![txn(1, vec![put(1, 1, None)])]);
        let err = NotNext {
            expected: LogPos::new(0),
        };
        assert_eq!(kv.apply_entry(LogPos::new(5), &e), Err(err));
        assert_eq!(kv, KvState::new(8));
    }
}
