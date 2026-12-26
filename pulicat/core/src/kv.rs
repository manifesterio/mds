//! The replicated key-value state and the pure function that applies log entries to it.
//!
//! [`KvState`] is everything a replica must hold to give the same answers as every other
//! replica at the same position: the keys, the position applied so far, and the dedup table.
//! It reads no clock and sends no message, so replicas and tests drive it the same way.
use crate::{
    AbortReason, Condition, CounterKey, DataEntry, Key, LogPos, MAX_SCAN_BYTES, Op, OpIndex, Scan,
    ScanStart, Txn, TxnId, TxnOutcome, Value, Version, counter_value, parse_counter,
};
use rpds::{QueueSync, RedBlackTreeMapSync};
use std::num::NonZeroU64;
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
    /// An Append of a very large `n` advances its counter by 1.
    AppendStepsOne,
    /// An Append onto an entry key that exists overwrites it, when the counter is very large.
    AppendOverwrites,
    /// A scan page cut by the byte limit drops its last item but keeps the cursor on it.
    ScanDropsCut,
    /// An `also` counter with a very large amount keeps its old value.
    AlsoSkipsAdd,
    /// A `put_if` of a `VersionEq` with a very high position is written whatever the version is.
    PutIfIgnoresVersion,
    /// An abort moves the first `also` counter that has a very large amount.
    AbortMovesAlso,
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

/// The counter an Append of `n` to `key` would reach in `map`, or why it cannot.
fn next_counter(
    map: &KeyMap,
    key: &CounterKey,
    n: NonZeroU64,
    skips_entry_check: impl Fn(u64) -> bool,
) -> Result<u64, AbortReason> {
    let old = match map.get(key.as_key()) {
        None => 0,
        Some(entry) => parse_counter(&entry.1).ok_or(AbortReason::NotACounter)?,
    };
    let next = old
        .checked_add(n.get())
        .ok_or(AbortReason::CounterOverflow)?;
    if !skips_entry_check(next) && map.contains_key(&key.entry_key(next)) {
        Err(AbortReason::KeyExists)
    } else {
        Ok(next)
    }
}

/// The reason `cond` fails for `key` in `map`, if it does.
fn condition_failure(map: &KeyMap, key: &Key, cond: Condition) -> Option<AbortReason> {
    let actual = map.get(key).map(|entry| entry.0);
    match cond {
        Condition::Exists => actual.is_none().then_some(AbortReason::KeyMissing),
        Condition::NotExists => actual.is_some().then_some(AbortReason::KeyExists),
        Condition::VersionEq(v) => {
            (actual != Some(v)).then_some(AbortReason::VersionMismatch { actual })
        }
    }
}

/// The first failing condition of `ops` against `map`, if any.
fn first_failure(
    map: &KeyMap,
    ops: &[Op],
    skips_entry_check: impl Fn(u64) -> bool,
    ignores: impl Fn(Condition) -> bool,
) -> Option<(usize, AbortReason)> {
    ops.iter().enumerate().find_map(|(i, op)| {
        let (key, cond) = match op {
            Op::Put { key, cond, .. } | Op::Delete { key, cond } => (key, (*cond)?),
            Op::Check { key, cond } => (key, *cond),
            Op::Append {
                key,
                n,
                also,
                put_if,
                ..
            } => {
                let failure = next_counter(map, key, *n, &skips_entry_check)
                    .err()
                    .or_else(|| {
                        also.iter()
                            .find_map(|(c, m)| next_counter(map, c, *m, |_| true).err())
                    })
                    .or_else(|| {
                        (put_if.iter().filter(|p| !ignores(p.cond)))
                            .find_map(|p| condition_failure(map, &p.key, p.cond))
                    });
                return failure.map(|reason| (i, reason));
            }
        };
        condition_failure(map, key, cond).map(|reason| (i, reason))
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
    /// The first position at which an outcome recorded at [`applied`](Self::applied) is
    /// forgotten. An entry below it still finds every outcome recorded from now on.
    pub(crate) fn dedup_horizon(&self) -> LogPos {
        LogPos::new(self.next.get().saturating_add(self.window))
    }
    /// The version and value of `key`, or `None` if it is absent.
    pub fn get(&self, key: &Key) -> Option<&(Version, Value)> {
        self.map.get(key).map(|entry| &**entry)
    }
    /// Every key in order.
    pub fn iter(&self) -> impl Iterator<Item = (&Key, &(Version, Value))> {
        self.map.iter().map(|(key, entry)| (&**key, &**entry))
    }
    /// How many keys the state holds.
    pub fn key_count(&self) -> usize {
        self.map.size()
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
        let prefix = scan.prefix().as_bytes();
        let first = Key::try_from(prefix.to_vec()).ok();
        let from = match scan.start() {
            Some(ScanStart::From(key)) => Bound::Included(key),
            Some(ScanStart::After(key)) => Bound::Excluded(key),
            None => first.as_ref().map_or(Bound::Unbounded, Bound::Included),
        };
        let mut rest = (self.map.range::<Key, _>((from, Bound::Unbounded)))
            .map(|(key, entry)| (&**key, &**entry))
            .take_while(|(key, _)| key.as_bytes().starts_with(prefix))
            .peekable();
        let (mut items, mut bytes) = (Vec::new(), 0_usize);
        while let Some(&(key, (version, value))) = rest.peek() {
            let total =
                (bytes.saturating_add(key.as_bytes().len())).saturating_add(value.as_bytes().len());
            if items.len() >= scan.limit().get() || (!items.is_empty() && total > MAX_SCAN_BYTES) {
                break;
            }
            bytes = total;
            items.push((key.clone(), *version, value.clone()));
            rest.next();
        }
        let cursor = rest.peek().and(items.last()).map(|(key, ..)| key.clone());
        let by_bytes = items.len() < scan.limit().get() && cursor.is_some();
        if by_bytes && self.drops_cut_item() {
            items.pop();
        }
        (items, cursor)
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
        let failure = first_failure(
            start.unwrap_or(&self.map),
            txn.ops(),
            |c| self.skips_entry_check(c),
            |cond| self.ignores_version(cond),
        );
        let keep = failure.map_or(txn.ops().len(), |(i, _)| {
            if self.keep_partial_writes() { i } else { 0 }
        });
        let mut counters = Vec::new();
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
                Op::Append {
                    key,
                    value,
                    n,
                    also,
                    put_if,
                } => {
                    let step = self.append_step(*n);
                    if let Ok(next) =
                        next_counter(&self.map, key, step, |c| self.skips_entry_check(c))
                    {
                        counters.push(next);
                        self.restore_key(key.as_key().clone(), version, counter_value(next));
                        self.restore_key(key.entry_key(next), version, value.clone());
                    }
                    for (extra, m) in also {
                        if let Ok(next) = next_counter(&self.map, extra, *m, |_| true) {
                            counters.push(next);
                            if !self.skips_add(*m) {
                                let value = counter_value(next);
                                self.restore_key(extra.as_key().clone(), version, value);
                            }
                        }
                    }
                    for p in put_if {
                        self.restore_key(p.key.clone(), version, p.value.clone());
                    }
                }
            }
        }
        match failure {
            None => TxnOutcome::Committed { version, counters },
            Some((i, reason)) => {
                self.moves_also(txn, version);
                TxnOutcome::Aborted {
                    failed_op: OpIndex::new(u8::try_from(i).unwrap_or(u8::MAX)),
                    reason,
                }
            }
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
    fn append_step(&self, n: NonZeroU64) -> NonZeroU64 {
        if self.bug == Some(KvBug::AppendStepsOne) && n.get() > 1000 {
            NonZeroU64::MIN
        } else {
            n
        }
    }
    fn skips_entry_check(&self, counter: u64) -> bool {
        self.bug == Some(KvBug::AppendOverwrites) && counter > u64::from(u32::MAX)
    }
    fn drops_cut_item(&self) -> bool {
        self.bug == Some(KvBug::ScanDropsCut)
    }
    fn skips_add(&self, m: NonZeroU64) -> bool {
        self.bug == Some(KvBug::AlsoSkipsAdd) && m.get() > 1000
    }
    fn ignores_version(&self, cond: Condition) -> bool {
        let far = |v: Version| v.pos().get() > u64::from(u32::MAX);
        self.bug == Some(KvBug::PutIfIgnoresVersion)
            && matches!(cond, Condition::VersionEq(v) if far(v))
    }
    fn moves_also(&mut self, txn: &Txn, version: Version) {
        let big = txn.ops().iter().find_map(|op| match op {
            Op::Append { also, .. } if self.bug == Some(KvBug::AbortMovesAlso) => {
                also.iter().find(|(_, m)| m.get() > 1000)
            }
            _ => None,
        });
        if let Some((c, m)) = big
            && let Ok(next) = next_counter(&self.map, c, *m, |_| true)
        {
            self.restore_key(c.as_key().clone(), version, counter_value(next));
        }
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
    const fn append_step(&self, n: NonZeroU64) -> NonZeroU64 {
        n
    }
    const fn skips_entry_check(&self, _counter: u64) -> bool {
        false
    }
    const fn drops_cut_item(&self) -> bool {
        false
    }
    const fn skips_add(&self, _m: NonZeroU64) -> bool {
        false
    }
    const fn ignores_version(&self, _cond: Condition) -> bool {
        false
    }
    const fn moves_also(&self, _txn: &Txn, _version: Version) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BatchId, ReplicaId, ScanStart};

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

    fn kb(k: &[u8]) -> Key {
        Key::try_from(k.to_vec()).unwrap()
    }
    fn vb(v: &[u8]) -> Value {
        Value::try_from(v.to_vec()).unwrap()
    }
    fn ctr(n: u64) -> Value {
        vb(format!("{n:020}").as_bytes())
    }
    fn entry_of(k: &[u8], n: u64) -> Key {
        kb(format!("{}/{n:020}", String::from_utf8_lossy(k)).as_bytes())
    }
    fn app(k: &[u8], v: &[u8], n: u64) -> Op {
        Op::Append {
            key: crate::CounterKey::try_from(k.to_vec()).unwrap(),
            value: vb(v),
            n: std::num::NonZeroU64::new(n).unwrap(),
            also: vec![],
            put_if: vec![],
        }
    }
    fn put_raw(k: &[u8], v: &[u8]) -> Op {
        Op::Put {
            key: kb(k),
            value: vb(v),
            cond: None,
        }
    }
    fn counters(version: Version, counters: Vec<u64>) -> TxnOutcome {
        TxnOutcome::Committed { version, counters }
    }
    fn value_of(kv: &KvState, k: &Key) -> Option<Value> {
        kv.get(k).map(|(_, v)| v.clone())
    }
    fn state_with(ops: Vec<Op>) -> KvState {
        let mut kv = KvState::new(8);
        apply(&mut kv, 0, vec![txn(200, ops)]);
        kv
    }

    #[test]
    fn append_starts_a_missing_counter_at_n() {
        let mut kv = KvState::new(8);
        let out = apply(&mut kv, 0, vec![txn(1, vec![app(b"k", b"a", 3)])]);
        assert_eq!(out, vec![counters(v(0, 0), vec![3])]);
        assert_eq!(kv.get(&kb(b"k")), Some(&(v(0, 0), ctr(3))));
        assert_eq!(kv.get(&entry_of(b"k", 3)), Some(&(v(0, 0), vb(b"a"))));
    }

    #[test]
    fn append_adds_to_an_existing_counter() {
        let mut kv = state_with(vec![app(b"k", b"a", 3)]);
        let out = apply(&mut kv, 1, vec![txn(1, vec![app(b"k", b"b", 1)])]);
        assert_eq!(out, vec![counters(v(1, 0), vec![4])]);
        assert_eq!(value_of(&kv, &kb(b"k")), Some(ctr(4)));
        assert_eq!(kv.get(&entry_of(b"k", 4)), Some(&(v(1, 0), vb(b"b"))));
        assert_eq!(value_of(&kv, &entry_of(b"k", 3)), Some(vb(b"a")));
    }

    #[test]
    fn append_aborts_on_a_value_that_is_not_a_counter() {
        for bad in [&b"abc"[..], b"3", b"0000000000000000000a", b""] {
            let mut kv = state_with(vec![put_raw(b"k", bad)]);
            let before = kv.clone();
            let out = apply(&mut kv, 1, vec![txn(1, vec![app(b"k", b"c", 1)])]);
            assert_eq!(out, vec![aborted(0, AbortReason::NotACounter)], "{bad:?}");
            assert_eq!(kv.get(&kb(b"k")), before.get(&kb(b"k")));
            assert_eq!(kv.iter().count(), before.iter().count());
        }
    }

    #[test]
    fn append_aborts_when_the_counter_would_pass_u64() {
        let mut kv = state_with(vec![put_raw(b"k", format!("{:020}", u64::MAX).as_bytes())]);
        let out = apply(&mut kv, 1, vec![txn(1, vec![app(b"k", b"d", 1)])]);
        assert_eq!(out, vec![aborted(0, AbortReason::CounterOverflow)]);
        assert_eq!(value_of(&kv, &kb(b"k")), Some(ctr(u64::MAX)));
        assert_eq!(kv.iter().count(), 1);
    }

    #[test]
    fn append_may_reach_u64_max_exactly() {
        let mut kv = state_with(vec![put_raw(
            b"k",
            format!("{:020}", u64::MAX - 2).as_bytes(),
        )]);
        let out = apply(&mut kv, 1, vec![txn(1, vec![app(b"k", b"d", 2)])]);
        assert_eq!(out, vec![counters(v(1, 0), vec![u64::MAX])]);
        let out = apply(&mut kv, 2, vec![txn(2, vec![app(b"k", b"e", u64::MAX)])]);
        assert_eq!(out, vec![aborted(0, AbortReason::CounterOverflow)]);
    }

    #[test]
    fn append_never_overwrites_an_existing_entry() {
        let mut kv = state_with(vec![put_raw(entry_of(b"k", 1).as_bytes(), b"x")]);
        let out = apply(&mut kv, 1, vec![txn(1, vec![app(b"k", b"e", 1)])]);
        assert_eq!(out, vec![aborted(0, AbortReason::KeyExists)]);
        assert_eq!(value_of(&kv, &entry_of(b"k", 1)), Some(vb(b"x")));
        assert_eq!(kv.get(&kb(b"k")), None);
    }

    #[test]
    fn a_deleted_counter_cannot_reuse_its_entries() {
        let mut kv = state_with(vec![app(b"k", b"a", 1)]);
        let delete = Op::Delete {
            key: kb(b"k"),
            cond: None,
        };
        apply(&mut kv, 1, vec![txn(1, vec![delete])]);
        assert_eq!(kv.get(&kb(b"k")), None);
        let out = apply(&mut kv, 2, vec![txn(2, vec![app(b"k", b"z", 1)])]);
        assert_eq!(out, vec![aborted(0, AbortReason::KeyExists)]);
        assert_eq!(value_of(&kv, &entry_of(b"k", 1)), Some(vb(b"a")));
        assert_eq!(kv.get(&kb(b"k")), None);
    }

    #[test]
    fn append_continues_from_a_counter_set_by_put() {
        let mut kv = state_with(vec![put_raw(b"k", ctr(100).as_bytes())]);
        let out = apply(&mut kv, 1, vec![txn(1, vec![app(b"k", b"y", 1)])]);
        assert_eq!(out, vec![counters(v(1, 0), vec![101])]);
        assert_eq!(value_of(&kv, &kb(b"k")), Some(ctr(101)));
        assert_eq!(value_of(&kv, &entry_of(b"k", 101)), Some(vb(b"y")));
    }

    #[test]
    fn every_key_a_transaction_writes_carries_its_version() {
        let mut kv = KvState::new(8);
        let ops = vec![put_raw(b"j", b"1"), app(b"k", b"f", 2)];
        let out = apply(
            &mut kv,
            0,
            vec![txn(1, vec![put_raw(b"x", b"x")]), txn(2, ops)],
        );
        assert_eq!(out.get(1), Some(&counters(v(0, 1), vec![2])));
        for k in [kb(b"j"), kb(b"k"), entry_of(b"k", 2)] {
            assert_eq!(kv.get(&k).map(|(ver, _)| *ver), Some(v(0, 1)));
        }
    }

    #[test]
    fn counters_come_back_in_op_order() {
        let mut kv = KvState::new(8);
        let ops = vec![app(b"k", b"g", 1), app(b"m", b"h", 5)];
        let out = apply(&mut kv, 0, vec![txn(1, ops)]);
        assert_eq!(out, vec![counters(v(0, 0), vec![1, 5])]);
        assert_eq!(value_of(&kv, &entry_of(b"k", 1)), Some(vb(b"g")));
        assert_eq!(value_of(&kv, &entry_of(b"m", 5)), Some(vb(b"h")));
        let ops = vec![app(b"m", b"i", 1), app(b"k", b"j", 1)];
        let out = apply(&mut kv, 1, vec![txn(2, ops)]);
        assert_eq!(out, vec![counters(v(1, 0), vec![6, 2])]);
    }

    #[test]
    fn a_failed_check_aborts_a_transaction_with_an_append() {
        let mut kv = KvState::new(8);
        let check = Op::Check {
            key: kb(b"j"),
            cond: Condition::Exists,
        };
        let out = apply(&mut kv, 0, vec![txn(1, vec![check, app(b"k", b"i", 1)])]);
        assert_eq!(out, vec![aborted(0, AbortReason::KeyMissing)]);
        assert_eq!(kv.iter().count(), 0);
    }

    #[test]
    fn the_first_failing_op_wins_among_appends() {
        let mut kv = state_with(vec![put_raw(b"m", b"bad")]);
        let ops = vec![put_raw(b"j", b"1"), app(b"k", b"a", 1), app(b"m", b"b", 1)];
        let out = apply(&mut kv, 1, vec![txn(1, ops)]);
        assert_eq!(out, vec![aborted(2, AbortReason::NotACounter)]);
        assert_eq!(kv.get(&kb(b"j")), None);
        assert_eq!(kv.get(&kb(b"k")), None);
    }

    #[test]
    fn appends_in_one_entry_see_each_other() {
        let mut kv = KvState::new(8);
        let out = apply(
            &mut kv,
            0,
            vec![
                txn(1, vec![app(b"k", b"a", 1)]),
                txn(2, vec![app(b"k", b"b", 1)]),
            ],
        );
        assert_eq!(
            out,
            vec![counters(v(0, 0), vec![1]), counters(v(0, 1), vec![2])]
        );
        assert_eq!(value_of(&kv, &kb(b"k")), Some(ctr(2)));
    }

    #[test]
    fn a_retried_append_returns_the_same_counters_and_applies_once() {
        let mut kv = KvState::new(8);
        let first = apply(&mut kv, 0, vec![txn(1, vec![app(b"k", b"a", 3)])]);
        let again = apply(&mut kv, 1, vec![txn(1, vec![app(b"k", b"a", 3)])]);
        assert_eq!(first, vec![counters(v(0, 0), vec![3])]);
        assert_eq!(again, first);
        assert_eq!(value_of(&kv, &kb(b"k")), Some(ctr(3)));
        assert_eq!(kv.iter().count(), 2);
        assert_eq!(kv.outcome(&TxnId::new([1; 16])), first.first().cloned());
    }

    fn scan_state() -> KvState {
        let keys: [&[u8]; 8] = [
            b"a",
            b"a/1",
            b"a/2",
            b"a/3",
            b"b",
            b"b/1",
            &[0xFF],
            &[0xFF, 0xFF],
        ];
        let mut kv = KvState::new(8);
        let ops = keys.iter().map(|k| put_raw(k, b"v")).collect();
        apply(&mut kv, 0, vec![txn(1, ops)]);
        kv
    }
    fn scan_of(prefix: &[u8], start: Option<ScanStart>, limit: u32) -> Scan {
        let prefix = crate::ScanPrefix::try_from(prefix.to_vec()).unwrap();
        let limit = crate::ScanLimit::try_from(limit).unwrap();
        Scan::new(prefix, start, limit).unwrap()
    }
    fn page(kv: &KvState, scan: &Scan) -> (Vec<Vec<u8>>, Option<Vec<u8>>) {
        let (items, cursor) = kv.scan(scan);
        let keys = items.iter().map(|(k, ..)| k.as_bytes().to_vec());
        (keys.collect(), cursor.map(|k| k.as_bytes().to_vec()))
    }
    fn keys_of(keys: &[&[u8]]) -> Vec<Vec<u8>> {
        keys.iter().map(|k| k.to_vec()).collect()
    }

    #[test]
    fn scan_lists_a_prefix_in_byte_order() {
        let kv = scan_state();
        let got = page(&kv, &scan_of(b"a/", None, 10));
        assert_eq!(got, (keys_of(&[b"a/1", b"a/2", b"a/3"]), None));
    }

    #[test]
    fn scan_stops_at_the_limit_and_gives_a_cursor() {
        let kv = scan_state();
        let got = page(&kv, &scan_of(b"a/", None, 2));
        assert_eq!(got, (keys_of(&[b"a/1", b"a/2"]), Some(b"a/2".to_vec())));
    }

    #[test]
    fn scan_after_the_cursor_gives_the_rest() {
        let kv = scan_state();
        let after = Some(ScanStart::After(kb(b"a/2")));
        let got = page(&kv, &scan_of(b"a/", after, 2));
        assert_eq!(got, (keys_of(&[b"a/3"]), None));
    }

    #[test]
    fn a_page_that_ends_exactly_at_the_last_key_has_no_cursor() {
        let kv = scan_state();
        let got = page(&kv, &scan_of(b"a/", None, 3));
        assert_eq!(got, (keys_of(&[b"a/1", b"a/2", b"a/3"]), None));
    }

    #[test]
    fn scan_includes_a_key_equal_to_the_prefix() {
        let kv = scan_state();
        let got = page(&kv, &scan_of(b"a", None, 10));
        assert_eq!(got, (keys_of(&[b"a", b"a/1", b"a/2", b"a/3"]), None));
    }

    #[test]
    fn an_empty_prefix_scans_every_key() {
        let kv = scan_state();
        let got = page(&kv, &scan_of(b"", None, 10));
        let all: Vec<_> = kv.iter().map(|(k, _)| k.as_bytes().to_vec()).collect();
        assert_eq!(all.len(), 8);
        assert_eq!(got, (all, None));
    }

    #[test]
    fn scan_from_is_inclusive() {
        let kv = scan_state();
        let from = Some(ScanStart::From(kb(b"a/2")));
        let got = page(&kv, &scan_of(b"a/", from, 10));
        assert_eq!(got, (keys_of(&[b"a/2", b"a/3"]), None));
    }

    #[test]
    fn scan_of_an_absent_prefix_is_empty() {
        let kv = scan_state();
        assert_eq!(page(&kv, &scan_of(b"c", None, 10)), (vec![], None));
    }

    #[test]
    fn scan_handles_0xff_bytes() {
        let kv = scan_state();
        let got = page(&kv, &scan_of(&[0xFF], None, 10));
        assert_eq!(got, (keys_of(&[&[0xFF], &[0xFF, 0xFF]]), None));
        let got = page(&kv, &scan_of(&[0xFF], None, 1));
        assert_eq!(got, (keys_of(&[&[0xFF]]), Some(vec![0xFF])));
    }

    #[test]
    fn a_page_stops_before_its_bytes_pass_one_mebibyte() {
        let mut kv = KvState::new(8);
        let big = vec![0_u8; 64 * 1024];
        for i in 0..20_u8 {
            let op = put_raw(&[b'p', i], &big);
            apply(&mut kv, u64::from(i), vec![txn(i, vec![op])]);
        }
        let (items, cursor) = kv.scan(&scan_of(b"p", None, 1000));
        assert_eq!(items.len(), 15);
        assert_eq!(cursor, Some(kb(&[b'p', 14])));
        let after = Some(ScanStart::After(kb(&[b'p', 14])));
        let (items, cursor) = kv.scan(&scan_of(b"p", after, 1000));
        assert_eq!(items.len(), 5);
        assert_eq!(cursor, None);
    }

    #[test]
    fn a_page_holds_one_key_even_when_it_alone_is_over_the_byte_cap() {
        let mut kv = KvState::new(8);
        let big = vec![0_u8; 64 * 1024];
        let op = put_raw(b"p", &big);
        apply(&mut kv, 0, vec![txn(1, vec![op])]);
        assert!(crate::MAX_SCAN_BYTES > big.len());
        let (items, cursor) = kv.scan(&scan_of(b"p", None, 1));
        assert_eq!((items.len(), cursor), (1, None));
    }

    #[test]
    fn scan_shows_the_entries_an_append_wrote_with_its_version() {
        let mut kv = KvState::new(8);
        apply(&mut kv, 0, vec![txn(1, vec![app(b"k", b"a", 3)])]);
        let (items, cursor) = kv.scan(&scan_of(b"k/", None, 10));
        assert_eq!(items, vec![(entry_of(b"k", 3), v(0, 0), vb(b"a"))]);
        assert_eq!(cursor, None);
    }

    fn app_with(
        k: &[u8],
        val: &[u8],
        n: u64,
        also: &[(&[u8], u64)],
        put_if: Vec<crate::PutIf>,
    ) -> Op {
        Op::Append {
            key: crate::CounterKey::try_from(k.to_vec()).unwrap(),
            value: vb(val),
            n: NonZeroU64::new(n).unwrap(),
            also: also
                .iter()
                .map(|(c, m)| {
                    (
                        crate::CounterKey::try_from(c.to_vec()).unwrap(),
                        NonZeroU64::new(*m).unwrap(),
                    )
                })
                .collect(),
            put_if,
        }
    }
    fn put_if(k: &[u8], cond: Condition, val: &[u8]) -> crate::PutIf {
        crate::PutIf {
            key: kb(k),
            cond,
            value: vb(val),
        }
    }
    fn counter_put(k: &[u8], n: u64) -> Op {
        put_raw(k, ctr(n).as_bytes())
    }
    fn with_extras(put_if: Vec<crate::PutIf>) -> Op {
        app_with(b"i", b"rec", 1, &[(b"x", 50), (b"y", 30)], put_if)
    }
    fn base_ops() -> Vec<Op> {
        vec![counter_put(b"i", 9000), counter_put(b"x", 1200)]
    }
    fn assert_untouched(kv: &KvState) {
        assert_eq!(value_of(kv, &kb(b"i")), Some(ctr(9000)));
        assert_eq!(value_of(kv, &kb(b"x")), Some(ctr(1200)));
        assert_eq!(kv.get(&kb(b"y")), None);
        assert_eq!(kv.get(&entry_of(b"i", 9001)), None);
    }

    #[test]
    fn append_moves_its_extra_counters_and_stores_no_entry_for_them() {
        let mut kv = state_with(base_ops());
        let out = apply(&mut kv, 1, vec![txn(1, vec![with_extras(vec![])])]);
        assert_eq!(out, vec![counters(v(1, 0), vec![9001, 1250, 30])]);
        assert_eq!(value_of(&kv, &kb(b"i")), Some(ctr(9001)));
        assert_eq!(value_of(&kv, &entry_of(b"i", 9001)), Some(vb(b"rec")));
        assert_eq!(value_of(&kv, &kb(b"x")), Some(ctr(1250)));
        assert_eq!(value_of(&kv, &kb(b"y")), Some(ctr(30)));
        assert!(
            kv.iter()
                .all(|(k, _)| !k.as_bytes().starts_with(b"x/") && !k.as_bytes().starts_with(b"y/"))
        );
        for k in [kb(b"i"), entry_of(b"i", 9001), kb(b"x"), kb(b"y")] {
            assert_eq!(kv.get(&k).map(|(ver, _)| *ver), Some(v(1, 0)), "{k:?}");
        }
    }

    #[test]
    fn append_writes_a_conditional_put_when_its_condition_holds() {
        let mut ops = base_ops();
        ops.push(put_raw(b"s", b"old"));
        let mut kv = state_with(ops);
        let cond = put_if(b"s", Condition::VersionEq(v(0, 0)), b"new");
        let out = apply(&mut kv, 1, vec![txn(1, vec![with_extras(vec![cond])])]);
        assert_eq!(out, vec![counters(v(1, 0), vec![9001, 1250, 30])]);
        assert_eq!(kv.get(&kb(b"s")), Some(&(v(1, 0), vb(b"new"))));
    }

    fn stale_version_state() -> KvState {
        let mut ops = base_ops();
        ops.push(put_raw(b"s", b"old"));
        let mut kv = state_with(ops);
        apply(&mut kv, 1, vec![txn(2, vec![put_raw(b"s", b"newer")])]);
        kv
    }

    #[test]
    fn append_aborts_everything_when_a_conditional_put_has_a_stale_version() {
        let mut kv = stale_version_state();
        let stale = put_if(b"s", Condition::VersionEq(v(0, 0)), b"new");
        let out = apply(&mut kv, 2, vec![txn(3, vec![with_extras(vec![stale])])]);
        let reason = AbortReason::VersionMismatch {
            actual: Some(v(1, 0)),
        };
        assert_eq!(out, vec![aborted(0, reason)]);
        assert_untouched(&kv);
        assert_eq!(kv.get(&kb(b"s")), Some(&(v(1, 0), vb(b"newer"))));
    }

    #[test]
    fn append_after_another_op_reports_its_own_index_and_undoes_that_op() {
        let mut kv = stale_version_state();
        let stale = put_if(b"s", Condition::VersionEq(v(0, 0)), b"new");
        let ops = vec![put_raw(b"j", b"1"), with_extras(vec![stale])];
        let out = apply(&mut kv, 2, vec![txn(3, ops)]);
        let reason = AbortReason::VersionMismatch {
            actual: Some(v(1, 0)),
        };
        assert_eq!(out, vec![aborted(1, reason)]);
        assert_untouched(&kv);
        assert_eq!(kv.get(&kb(b"j")), None);
        assert_eq!(kv.get(&kb(b"s")), Some(&(v(1, 0), vb(b"newer"))));
    }

    #[test]
    fn append_aborts_when_an_extra_counter_is_not_a_counter() {
        let mut ops = base_ops();
        ops.push(put_raw(b"y", b"abc"));
        let mut kv = state_with(ops);
        let out = apply(&mut kv, 1, vec![txn(1, vec![with_extras(vec![])])]);
        assert_eq!(out, vec![aborted(0, AbortReason::NotACounter)]);
        assert_eq!(value_of(&kv, &kb(b"i")), Some(ctr(9000)));
        assert_eq!(value_of(&kv, &kb(b"x")), Some(ctr(1200)));
        assert_eq!(value_of(&kv, &kb(b"y")), Some(vb(b"abc")));
        assert_eq!(kv.get(&entry_of(b"i", 9001)), None);
    }

    #[test]
    fn append_aborts_when_an_extra_counter_would_pass_u64() {
        let mut kv = state_with(vec![counter_put(b"i", 9000), counter_put(b"x", u64::MAX)]);
        let out = apply(&mut kv, 1, vec![txn(1, vec![with_extras(vec![])])]);
        assert_eq!(out, vec![aborted(0, AbortReason::CounterOverflow)]);
        assert_eq!(value_of(&kv, &kb(b"i")), Some(ctr(9000)));
        assert_eq!(value_of(&kv, &kb(b"x")), Some(ctr(u64::MAX)));
        assert_eq!(kv.get(&kb(b"y")), None);
        assert_eq!(kv.get(&entry_of(b"i", 9001)), None);
    }

    #[test]
    fn append_may_move_an_extra_counter_to_u64_max_exactly() {
        let mut kv = state_with(vec![
            counter_put(b"i", 9000),
            counter_put(b"x", u64::MAX - 50),
        ]);
        let out = apply(&mut kv, 1, vec![txn(1, vec![with_extras(vec![])])]);
        assert_eq!(out, vec![counters(v(1, 0), vec![9001, u64::MAX, 30])]);
        assert_eq!(value_of(&kv, &kb(b"x")), Some(ctr(u64::MAX)));
    }

    #[test]
    fn append_conditional_put_not_exists_aborts_when_the_key_exists() {
        let mut ops = base_ops();
        ops.push(put_raw(b"s", b"old"));
        let mut kv = state_with(ops);
        let cond = put_if(b"s", Condition::NotExists, b"v");
        let out = apply(&mut kv, 1, vec![txn(1, vec![with_extras(vec![cond])])]);
        assert_eq!(out, vec![aborted(0, AbortReason::KeyExists)]);
        assert_eq!(kv.get(&kb(b"s")), Some(&(v(0, 0), vb(b"old"))));
        assert_eq!(value_of(&kv, &kb(b"i")), Some(ctr(9000)));
        assert_eq!(value_of(&kv, &kb(b"x")), Some(ctr(1200)));
        assert_eq!(kv.get(&kb(b"y")), None);
    }

    #[test]
    fn append_conditional_put_not_exists_writes_when_the_key_is_missing() {
        let mut kv = state_with(base_ops());
        let cond = put_if(b"s", Condition::NotExists, b"v");
        let out = apply(&mut kv, 1, vec![txn(1, vec![with_extras(vec![cond])])]);
        assert_eq!(out, vec![counters(v(1, 0), vec![9001, 1250, 30])]);
        assert_eq!(kv.get(&kb(b"s")), Some(&(v(1, 0), vb(b"v"))));
    }

    #[test]
    fn append_conditional_put_exists_aborts_when_the_key_is_missing() {
        let mut kv = state_with(base_ops());
        let cond = put_if(b"s", Condition::Exists, b"v");
        let out = apply(&mut kv, 1, vec![txn(1, vec![with_extras(vec![cond])])]);
        assert_eq!(out, vec![aborted(0, AbortReason::KeyMissing)]);
        assert_untouched(&kv);
        assert_eq!(kv.get(&kb(b"s")), None);
    }

    #[test]
    fn a_retried_append_with_extras_returns_the_first_counters_and_changes_nothing() {
        let mut kv = state_with(base_ops());
        let first = apply(&mut kv, 1, vec![txn(1, vec![with_extras(vec![])])]);
        assert_eq!(first, vec![counters(v(1, 0), vec![9001, 1250, 30])]);
        let out = apply(&mut kv, 2, vec![txn(1, vec![with_extras(vec![])])]);
        assert_eq!(out, first);
        assert_eq!(value_of(&kv, &kb(b"i")), Some(ctr(9001)));
        assert_eq!(value_of(&kv, &kb(b"x")), Some(ctr(1250)));
        assert_eq!(value_of(&kv, &kb(b"y")), Some(ctr(30)));
        assert_eq!(kv.get(&entry_of(b"i", 9002)), None);
    }

    #[test]
    fn append_checks_its_own_counter_before_the_extras_and_the_conditional_puts() {
        let failing = || put_if(b"s", Condition::Exists, b"v");
        let mut kv = state_with(vec![put_raw(b"i", b"abc"), counter_put(b"x", u64::MAX)]);
        let out = apply(&mut kv, 1, vec![txn(1, vec![with_extras(vec![failing()])])]);
        assert_eq!(out, vec![aborted(0, AbortReason::NotACounter)]);

        let mut kv = state_with(vec![counter_put(b"i", 9000), counter_put(b"x", u64::MAX)]);
        let out = apply(&mut kv, 1, vec![txn(1, vec![with_extras(vec![failing()])])]);
        assert_eq!(out, vec![aborted(0, AbortReason::CounterOverflow)]);
    }

    #[test]
    fn append_checks_its_extra_counters_in_the_order_given() {
        let mut kv = state_with(vec![put_raw(b"x", b"abc"), counter_put(b"y", u64::MAX)]);
        let op = app_with(b"i", b"rec", 1, &[(b"x", 1), (b"y", 1)], vec![]);
        let out = apply(&mut kv, 1, vec![txn(1, vec![op])]);
        assert_eq!(out, vec![aborted(0, AbortReason::NotACounter)]);
    }

    #[test]
    fn extra_counters_count_on_across_transactions_in_one_entry() {
        let mut kv = KvState::new(8);
        let a = app_with(b"i", b"a", 1, &[(b"x", 5)], vec![]);
        let b = app_with(b"j", b"b", 1, &[(b"x", 5)], vec![]);
        let out = apply(&mut kv, 0, vec![txn(1, vec![a]), txn(2, vec![b])]);
        assert_eq!(
            out,
            vec![
                counters(v(0, 0), vec![1, 5]),
                counters(v(0, 1), vec![1, 10])
            ]
        );
        assert_eq!(value_of(&kv, &kb(b"x")), Some(ctr(10)));
    }

    #[test]
    fn two_appends_with_extras_in_one_transaction_report_each_own_then_its_extras() {
        let mut kv = KvState::new(8);
        let first = app_with(b"i", b"a", 2, &[(b"x", 7)], vec![]);
        let second = app_with(b"j", b"b", 3, &[(b"y", 9)], vec![]);
        let out = apply(&mut kv, 0, vec![txn(1, vec![first, second])]);
        assert_eq!(out, vec![counters(v(0, 0), vec![2, 7, 3, 9])]);
    }
}
