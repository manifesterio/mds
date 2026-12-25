//! The reference model and the paths a sweep counts.
use super::ScanRow;
use super::scan::{
    COUNTER_DIGITS, ScanPage, counter_text, entry_key_of, in_scan, page_of, read_counter,
};
use pulicat_core::{
    AbortReason, Condition, DataEntry, Key, KvState, LogPos, Op, OpIndex, ReadConsistency, Scan,
    ScanStart, Txn, TxnId, TxnOutcome, Value, Version,
};
use std::collections::{BTreeMap, BTreeSet};

/// Why `cond` fails against a key whose version is `actual`, if it does.
fn condition_fails(cond: Condition, actual: Option<Version>) -> Option<AbortReason> {
    match cond {
        Condition::Exists if actual.is_none() => Some(AbortReason::KeyMissing),
        Condition::NotExists if actual.is_some() => Some(AbortReason::KeyExists),
        Condition::VersionEq(v) if actual != Some(v) => {
            Some(AbortReason::VersionMismatch { actual })
        }
        _ => None,
    }
}

/// The counter an add of `n` to `key` reaches, or why it aborts, reading keys with `held`. An
/// Append's own counter also needs its entry key to be free (`check_entry`); an `also` counter
/// has no entry.
fn append_counter(
    held: &impl Fn(&Key) -> Option<(Version, Value)>,
    key: &Key,
    n: u64,
    check_entry: bool,
) -> Result<u64, AbortReason> {
    let old = match held(key) {
        None => 0,
        Some((_, value)) => read_counter(&value).ok_or(AbortReason::NotACounter)?,
    };
    let next = old.checked_add(n).ok_or(AbortReason::CounterOverflow)?;
    match held(&entry_key_of(key, next)) {
        Some(_) if check_entry => Err(AbortReason::KeyExists),
        _ => Ok(next),
    }
}

/// What kind of op part made a transaction abort.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cause {
    /// A Put, Delete or Check.
    Op,
    /// An Append's own counter.
    Own,
    /// One of an Append's `also` counters.
    Also,
    /// A condition of an Append's `put_if`.
    PutIf,
}

/// Keys written by the ops so far, held aside until the transaction commits.
type Staged = BTreeMap<Key, Option<(Version, Value)>>;

/// The counters an Append `op` reaches, reading keys with `held`: its own, then one per `also`
/// item; or why it aborts. Checks run in that order, then each `put_if` condition.
fn plan_append(
    held: &impl Fn(&Key) -> Option<(Version, Value)>,
    op: &Op,
) -> Result<Vec<u64>, (AbortReason, Cause)> {
    let Op::Append {
        key,
        n,
        also,
        put_if,
        ..
    } = op
    else {
        return Ok(Vec::new());
    };
    let own = append_counter(held, key.as_key(), n.get(), true).map_err(|r| (r, Cause::Own))?;
    let mut counters = vec![own];
    for (extra, m) in also {
        let next = append_counter(held, extra.as_key(), m.get(), false);
        counters.push(next.map_err(|r| (r, Cause::Also))?);
    }
    let failed = put_if
        .iter()
        .find_map(|p| condition_fails(p.cond, held(&p.key).map(|(v, _)| v)));
    failed.map_or(Ok(counters), |r| Err((r, Cause::PutIf)))
}

/// Holds aside the writes of the Append `op`, which reached `counters`.
fn stage_append(staged: &mut Staged, version: Version, op: &Op, counters: &[u64]) {
    let Op::Append {
        key,
        value,
        also,
        put_if,
        ..
    } = op
    else {
        return;
    };
    let own = counters.first().copied().unwrap_or(0);
    staged.insert(key.as_key().clone(), Some((version, counter_text(own))));
    staged.insert(
        entry_key_of(key.as_key(), own),
        Some((version, value.clone())),
    );
    for ((extra, _), next) in also.iter().zip(counters.iter().skip(1)) {
        staged.insert(extra.as_key().clone(), Some((version, counter_text(*next))));
    }
    for p in put_if {
        staged.insert(p.key.clone(), Some((version, p.value.clone())));
    }
}

/// A path the reference model can take, counted in `RefStats`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefCase {
    Commits,
    KeyExists,
    KeyMissing,
    VersionMismatch,
    /// A transaction answered from a record made earlier in the same entry.
    DupSameEntry,
    /// A transaction answered from a record made in an earlier entry.
    DupEarlierEntry,
    /// An id applied again because its earlier record had left the window.
    ReappliedAfterExpiry,
    /// A committed `Delete` of a key that was absent.
    DeleteMissing,
    /// `Check` ops evaluated.
    Checks,
    /// `Append` ops committed.
    Appends,
    /// Committed transactions with two or more `Append` ops.
    MultiAppend,
    /// An `Append` committed to a counter another committed `Append` of the same entry used.
    SameEntryAppends,
    /// A transaction with an `Append` answered from an earlier record.
    AppendRetry,
    /// An `Append` that found a value that is not a counter.
    NotACounter,
    /// Of those, a value of 20 digits that is above `u64::MAX`.
    DigitsAboveMax,
    /// An `Append` that would pass `u64::MAX`.
    CounterOverflow,
    /// An `Append` that reached `u64::MAX` exactly.
    CounterAtMax,
    /// An `Append` whose entry key exists.
    EntryExists,
    /// Of those, with no counter present.
    EntryExistsNoCounter,
    /// Committed `Append` ops with `also` counters.
    AlsoCommits,
    /// Committed `Append` ops with `put_if` writes.
    PutIfCommits,
    /// Transactions aborted by an `also` counter.
    AlsoAborts,
    /// Transactions aborted by a `put_if` condition.
    PutIfAborts,
    /// Scans answered with stale consistency.
    ScansStale,
    /// Scans answered with linearizable consistency.
    ScansLinearizable,
    /// Scans answered with at-least consistency.
    ScansAtLeast,
    /// Scans with an empty prefix.
    ScanEmptyPrefix,
    /// Scans that started with `From`.
    ScanFrom,
    /// Scans that started with `After`.
    ScanAfter,
    /// Pages with a cursor.
    ScanCursor,
    /// Pages that hold exactly `limit` rows and end the listing.
    ScanLimitExact,
    /// Pages cut by the byte limit.
    ScanByteCut,
    /// Pages with no rows.
    ScanEmpty,
}

impl RefCase {
    /// Every case, in the order `RefStats` prints them.
    pub const ALL: [RefCase; 33] = [
        RefCase::Commits,
        RefCase::KeyExists,
        RefCase::KeyMissing,
        RefCase::VersionMismatch,
        RefCase::DupSameEntry,
        RefCase::DupEarlierEntry,
        RefCase::ReappliedAfterExpiry,
        RefCase::DeleteMissing,
        RefCase::Checks,
        RefCase::Appends,
        RefCase::MultiAppend,
        RefCase::SameEntryAppends,
        RefCase::AppendRetry,
        RefCase::NotACounter,
        RefCase::DigitsAboveMax,
        RefCase::CounterOverflow,
        RefCase::CounterAtMax,
        RefCase::EntryExists,
        RefCase::EntryExistsNoCounter,
        RefCase::AlsoCommits,
        RefCase::PutIfCommits,
        RefCase::AlsoAborts,
        RefCase::PutIfAborts,
        RefCase::ScansStale,
        RefCase::ScansLinearizable,
        RefCase::ScansAtLeast,
        RefCase::ScanEmptyPrefix,
        RefCase::ScanFrom,
        RefCase::ScanAfter,
        RefCase::ScanCursor,
        RefCase::ScanLimitExact,
        RefCase::ScanByteCut,
        RefCase::ScanEmpty,
    ];
    /// The name a coverage check prints for this case.
    pub fn label(self) -> &'static str {
        match self {
            Self::Commits => "commits",
            Self::KeyExists => "key exists",
            Self::KeyMissing => "key missing",
            Self::VersionMismatch => "version mismatch",
            Self::DupSameEntry => "dup_same_entry",
            Self::DupEarlierEntry => "dup_earlier_entry",
            Self::ReappliedAfterExpiry => "reapplied_after_expiry",
            Self::DeleteMissing => "delete_missing",
            Self::Checks => "checks",
            Self::Appends => "appends",
            Self::MultiAppend => "multi append",
            Self::SameEntryAppends => "same entry appends",
            Self::AppendRetry => "append retry",
            Self::NotACounter => "not a counter",
            Self::DigitsAboveMax => "digits above max",
            Self::CounterOverflow => "counter overflow",
            Self::CounterAtMax => "counter at max",
            Self::EntryExists => "entry exists",
            Self::EntryExistsNoCounter => "entry exists, no counter",
            Self::AlsoCommits => "append with also",
            Self::PutIfCommits => "append with put_if",
            Self::AlsoAborts => "abort by an also counter",
            Self::PutIfAborts => "abort by a put_if condition",
            Self::ScansStale => "stale scans",
            Self::ScansLinearizable => "linearizable scans",
            Self::ScansAtLeast => "at-least scans",
            Self::ScanEmptyPrefix => "scan empty prefix",
            Self::ScanFrom => "scan from",
            Self::ScanAfter => "scan after",
            Self::ScanCursor => "scan cursor",
            Self::ScanLimitExact => "scan limit exact",
            Self::ScanByteCut => "scan byte cut",
            Self::ScanEmpty => "scan empty",
        }
    }
    /// The case's name in snake case, such as `dup_same_entry`.
    fn snake_name(self) -> String {
        let mut name = String::new();
        for c in format!("{self:?}").chars() {
            if c.is_ascii_uppercase() && !name.is_empty() {
                name.push('_');
            }
            name.push(c.to_ascii_lowercase());
        }
        name
    }
}

/// How often the reference model took each path; a sweep uses it to show its inputs reached
/// every case.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RefStats {
    /// One count per case, indexed by the case.
    counts: [u64; RefCase::ALL.len()],
}

/// Written out because the standard library derives `Default` only for arrays of up to 32 items.
impl Default for RefStats {
    fn default() -> Self {
        Self {
            counts: [0; RefCase::ALL.len()],
        }
    }
}

impl RefStats {
    /// Counts `case` once.
    pub fn note(&mut self, case: RefCase) {
        self.note_n(case, 1);
    }
    /// Counts `case` `n` times.
    pub fn note_n(&mut self, case: RefCase, n: u64) {
        if let Some(count) = self.counts.get_mut(case as usize) {
            *count = count.saturating_add(n);
        }
    }
    pub fn get(&self, case: RefCase) -> u64 {
        self.counts.get(case as usize).copied().unwrap_or(0)
    }
    /// Adds `other`'s counts to these.
    pub fn add(&mut self, other: &Self) {
        for (count, more) in self.counts.iter_mut().zip(other.counts) {
            *count = count.saturating_add(more);
        }
    }
    /// Counts one scan page that was answered under `consistency`.
    pub fn note_scan(&mut self, consistency: ReadConsistency, page: &ScanPage) {
        self.note(match consistency {
            ReadConsistency::Stale => RefCase::ScansStale,
            ReadConsistency::Linearizable => RefCase::ScansLinearizable,
            ReadConsistency::AtLeast(_) => RefCase::ScansAtLeast,
        });
        let full = page.items.len() >= page.scan.limit().get();
        let start = page.scan.start();
        let seen = [
            (
                RefCase::ScanEmptyPrefix,
                page.scan.prefix().as_bytes().is_empty(),
            ),
            (RefCase::ScanFrom, matches!(start, Some(ScanStart::From(_)))),
            (
                RefCase::ScanAfter,
                matches!(start, Some(ScanStart::After(_))),
            ),
            (RefCase::ScanByteCut, page.cursor.is_some() && !full),
            (RefCase::ScanLimitExact, page.cursor.is_none() && full),
            (RefCase::ScanCursor, page.cursor.is_some()),
            (RefCase::ScanEmpty, page.items.is_empty()),
        ];
        for (case, hit) in seen {
            self.note_n(case, u64::from(hit));
        }
    }
}

/// Prints each count under its case's snake-case name, like a struct with one field per case.
impl std::fmt::Debug for RefStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut out = f.debug_struct("RefStats");
        for case in RefCase::ALL {
            out.field(&case.snake_name(), &self.get(case));
        }
        out.finish()
    }
}

/// The naive reference: the log replayed one transaction at a time over a plain map, with the
/// full history of applied transactions kept and scanned to find repeats. A transaction at
/// position `p` is a repeat when the history holds the same id applied at `q` with
/// `q + window > p`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefModel {
    window: u64,
    next: LogPos,
    state: BTreeMap<Key, (Version, Value)>,
    /// Every transaction applied (not answered from a record), in log order.
    history: Vec<(LogPos, TxnId, TxnOutcome)>,
    /// The records in `history`, by id, oldest first: the same records, found without a scan.
    by_id: BTreeMap<TxnId, Vec<(LogPos, TxnOutcome)>>,
    stats: RefStats,
}

/// What `RefModel::apply` did with one entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Applied {
    /// The outcome of each transaction, in the entry's order.
    pub outcomes: Vec<TxnOutcome>,
    /// What the entry wrote, in no particular order: the version of the writing transaction,
    /// the key, and the new value, or `None` for a delete. Transactions that aborted wrote
    /// nothing.
    pub writes: Vec<(Version, Key, Option<Value>)>,
}

impl RefModel {
    pub fn new(window: u64) -> Self {
        Self {
            window: window.max(1),
            next: LogPos::new(0),
            state: BTreeMap::new(),
            history: Vec::new(),
            by_id: BTreeMap::new(),
            stats: RefStats::default(),
        }
    }
    /// Replays the entries of `log` below `upto`.
    pub fn replay(log: &[(LogPos, DataEntry)], upto: LogPos, window: u64) -> Self {
        let mut model = Self::new(window);
        for (pos, entry) in log.iter().take_while(|(p, _)| *p < upto) {
            model.apply(*pos, entry);
        }
        model
    }
    /// Applies the entry at `pos`, which the caller keeps consecutive, and returns its outcomes
    /// and writes.
    pub fn apply(&mut self, pos: LogPos, entry: &DataEntry) -> Applied {
        let mut outcomes = Vec::new();
        let mut writes = Vec::new();
        let mut appended = BTreeSet::new();
        for (i, txn) in entry.txns().iter().enumerate() {
            let id = txn.id();
            let repeat = self
                .by_id
                .get(&id)
                .and_then(|records| records.last())
                .filter(|(q, _)| q.get().saturating_add(self.window) > pos.get())
                .cloned();
            if let Some((q, outcome)) = repeat {
                self.stats.note(if q == pos {
                    RefCase::DupSameEntry
                } else {
                    RefCase::DupEarlierEntry
                });
                if txn.ops().iter().any(|op| matches!(op, Op::Append { .. })) {
                    self.stats.note(RefCase::AppendRetry);
                }
                outcomes.push(outcome);
                continue;
            }
            if self.by_id.contains_key(&id) {
                self.stats.note(RefCase::ReappliedAfterExpiry);
            }
            let version = Version::new(pos, u16::try_from(i).unwrap_or(u16::MAX));
            let outcome = self.apply_txn(txn, version, &mut appended, &mut writes);
            self.history.push((pos, id, outcome.clone()));
            self.by_id
                .entry(id)
                .or_default()
                .push((pos, outcome.clone()));
            outcomes.push(outcome);
        }
        self.next = LogPos::new(pos.get().saturating_add(1));
        Applied { outcomes, writes }
    }
    /// Writes what a committed transaction held aside into the state, adding each write to
    /// `writes`.
    fn commit_writes(
        &mut self,
        version: Version,
        staged: BTreeMap<Key, Option<(Version, Value)>>,
        writes: &mut Vec<(Version, Key, Option<Value>)>,
    ) {
        for (key, write) in staged {
            writes.push((version, key.clone(), write.clone().map(|(_, v)| v)));
            match write {
                Some(entry) => {
                    self.state.insert(key, entry);
                }
                None => {
                    self.state.remove(&key);
                }
            }
        }
    }
    /// Counts an abort by its reason, and what caused it. `counter` is the value at an Append's
    /// own counter key, if there is one.
    fn note_abort(&mut self, reason: AbortReason, cause: Cause, counter: Option<&Value>) {
        match cause {
            Cause::Also => self.stats.note(RefCase::AlsoAborts),
            Cause::PutIf => self.stats.note(RefCase::PutIfAborts),
            Cause::Own | Cause::Op => {}
        }
        let digits = |v: &Value| {
            v.as_bytes().len() == COUNTER_DIGITS && v.as_bytes().iter().all(u8::is_ascii_digit)
        };
        if cause == Cause::Own {
            if reason == AbortReason::NotACounter && counter.is_some_and(digits) {
                self.stats.note(RefCase::DigitsAboveMax);
            }
            if reason == AbortReason::KeyExists && counter.is_none() {
                self.stats.note(RefCase::EntryExistsNoCounter);
            }
        }
        self.stats.note(match reason {
            AbortReason::KeyExists if cause == Cause::Own => RefCase::EntryExists,
            AbortReason::KeyExists => RefCase::KeyExists,
            AbortReason::KeyMissing => RefCase::KeyMissing,
            AbortReason::VersionMismatch { .. } => RefCase::VersionMismatch,
            AbortReason::NotACounter => RefCase::NotACounter,
            AbortReason::CounterOverflow => RefCase::CounterOverflow,
        });
    }
    /// Runs the ops in order, holding their writes aside; they reach the state only if no op
    /// failed. A key written earlier in the transaction is read from the writes held aside.
    /// `appended` holds the counters that Appends of the same entry already used; the writes
    /// that reach the state are added to `writes`.
    fn apply_txn(
        &mut self,
        txn: &Txn,
        version: Version,
        appended: &mut BTreeSet<Key>,
        writes: &mut Vec<(Version, Key, Option<Value>)>,
    ) -> TxnOutcome {
        let mut staged = Staged::new();
        let mut counters = Vec::new();
        let mut missing_deletes = 0_u64;
        let mut at_max = 0_u64;
        let (mut appends, mut with_also, mut with_put_if) = (0_u64, 0_u64, 0_u64);
        for (i, op) in txn.ops().iter().enumerate() {
            let (mut new_counters, mut counter) = (Vec::new(), None);
            let held = |key: &Key| match staged.get(key) {
                Some(held) => held.clone(),
                None => self.state.get(key).cloned(),
            };
            let failed = match op {
                Op::Put { key, cond, .. } | Op::Delete { key, cond } => cond
                    .and_then(|c| condition_fails(c, held(key).map(|(v, _)| v)))
                    .map(|reason| (reason, Cause::Op)),
                Op::Check { key, cond } => {
                    self.stats.note(RefCase::Checks);
                    condition_fails(*cond, held(key).map(|(v, _)| v))
                        .map(|reason| (reason, Cause::Op))
                }
                Op::Append { key, .. } => {
                    counter = held(key.as_key()).map(|(_, v)| v);
                    plan_append(&held, op).map(|next| new_counters = next).err()
                }
            };
            if let Some((reason, cause)) = failed {
                self.note_abort(reason, cause, counter.as_ref());
                return TxnOutcome::Aborted {
                    failed_op: OpIndex::new(u8::try_from(i).unwrap_or(u8::MAX)),
                    reason,
                };
            }
            match op {
                Op::Put { key, value, .. } => {
                    staged.insert(key.clone(), Some((version, value.clone())));
                }
                Op::Delete { key, .. } => {
                    if held(key).is_none() {
                        missing_deletes = missing_deletes.saturating_add(1);
                    }
                    staged.insert(key.clone(), None);
                }
                Op::Check { .. } => {}
                Op::Append { also, put_if, .. } => {
                    stage_append(&mut staged, version, op, &new_counters);
                    counters.extend(&new_counters);
                    let own = new_counters.first().copied().unwrap_or(0);
                    at_max = at_max.saturating_add(u64::from(own == u64::MAX));
                    appends = appends.saturating_add(1);
                    with_also = with_also.saturating_add(u64::from(!also.is_empty()));
                    with_put_if = with_put_if.saturating_add(u64::from(!put_if.is_empty()));
                }
            }
        }
        self.commit_writes(version, staged, writes);
        for op in txn.ops() {
            if let Op::Append { key, .. } = op
                && !appended.insert(key.as_key().clone())
            {
                self.stats.note(RefCase::SameEntryAppends);
            }
        }
        let stats = &mut self.stats;
        stats.note(RefCase::Commits);
        stats.note_n(RefCase::DeleteMissing, missing_deletes);
        stats.note_n(RefCase::Appends, appends);
        stats.note_n(RefCase::MultiAppend, u64::from(appends >= 2));
        stats.note_n(RefCase::CounterAtMax, at_max);
        stats.note_n(RefCase::AlsoCommits, with_also);
        stats.note_n(RefCase::PutIfCommits, with_put_if);
        TxnOutcome::Committed { version, counters }
    }
    pub fn stats(&self) -> RefStats {
        self.stats
    }
    /// The page `scan` gets from the model's state.
    pub fn scan(&self, scan: &Scan) -> (Vec<ScanRow>, Option<Key>) {
        let rows = (self.state.iter())
            .filter(|(key, _)| in_scan(scan, key))
            .map(|(key, (version, value))| (key.clone(), *version, value.clone()));
        page_of(rows, scan.limit().get())
    }
    /// The first position not applied.
    pub fn next(&self) -> LogPos {
        self.next
    }
    /// The version and value of `key` in the model's state, if it is present.
    pub fn get(&self, key: &Key) -> Option<&(Version, Value)> {
        self.state.get(key)
    }
    /// Every outcome the model gave `id` by applying it, oldest first.
    pub fn applied_outcomes(&self, id: &TxnId) -> impl Iterator<Item = TxnOutcome> + '_ {
        self.by_id
            .get(id)
            .into_iter()
            .flatten()
            .map(|(_, o)| o.clone())
    }
    /// Records still inside the window for the next entry: those applied at `q` with
    /// `q + window >= next`, newest first.
    fn live(&self) -> impl Iterator<Item = &(LogPos, TxnId, TxnOutcome)> {
        let (next, window) = (self.next.get(), self.window);
        self.history
            .iter()
            .rev()
            .take_while(move |(q, _, _)| q.get().saturating_add(window) >= next)
    }
    /// True if `kv` holds this state and these dedup records. Records the model still keeps
    /// are compared one by one, and the count must match, so the tables are equal.
    pub fn agrees(&self, kv: &KvState) -> bool {
        kv.applied() == self.next
            && kv.iter().eq(self.state.iter())
            && kv.dedup_len() == self.live().count()
            && self
                .live()
                .all(|(_, id, o)| kv.outcome(id).as_ref() == Some(o))
    }
}
