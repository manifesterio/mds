//! Invariant checks for replicas: plain functions of what every replica holds, the committed
//! log, and a ledger of what clients were told. The reference model replays the log the
//! slowest, simplest way, so it can be trusted more than the code it checks.
use pulicat_core::{
    AbortReason, Condition, DataEntry, Instant, Key, KvState, LogPos, Op, OpIndex, ReadConsistency,
    ReplicaId, Txn, TxnId, TxnOutcome, Value, Version,
};
use std::collections::BTreeMap;

/// One answer to a client's read, with when the read started.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadTold {
    pub replica: ReplicaId,
    pub consistency: ReadConsistency,
    /// When the client sent the read.
    pub started: Instant,
    /// The applied position the answer reflects (the first position not applied).
    pub at: LogPos,
    pub keys: Vec<Key>,
    pub found: Vec<Option<(Version, Value)>>,
}

/// One transaction outcome as told to a client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnTold {
    pub replica: ReplicaId,
    pub txn: TxnId,
    pub outcome: TxnOutcome,
    /// When the client received the answer.
    pub at: Instant,
}

/// What clients have been told. It lives outside every node, so a crash loses none of it.
#[derive(Clone, Debug, Default)]
pub struct ReplicaLedger {
    txns: Vec<TxnTold>,
    reads: Vec<ReadTold>,
}

impl ReplicaLedger {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn txn_told(&mut self, told: TxnTold) {
        self.txns.push(told);
    }
    pub fn read_told(&mut self, told: ReadTold) {
        self.reads.push(told);
    }
    pub fn txns(&self) -> &[TxnTold] {
        &self.txns
    }
    pub fn reads(&self) -> &[ReadTold] {
        &self.reads
    }
    /// How many answers have been recorded; it changes whenever the ledger does.
    pub fn records(&self) -> usize {
        self.txns.len().saturating_add(self.reads.len())
    }
}

/// A replica's applied state at one moment.
#[derive(Clone, Debug)]
pub struct ReplicaView {
    pub replica: ReplicaId,
    pub state: KvState,
}

/// Every replica's state, and the log they apply, at one moment of a run.
#[derive(Clone, Debug)]
pub struct ReplicaSnapshot {
    window: u64,
    views: Vec<ReplicaView>,
    log: Vec<(LogPos, DataEntry)>,
}

impl ReplicaSnapshot {
    /// `window` is the dedup window the replicas use.
    pub fn new(log: Vec<(LogPos, DataEntry)>, window: u64) -> Self {
        Self {
            window,
            views: Vec::new(),
            log,
        }
    }
    pub fn add_view(&mut self, view: ReplicaView) {
        self.views.push(view);
    }
    pub fn views(&self) -> &[ReplicaView] {
        &self.views
    }
    /// The committed entries in position order, with no gaps from the first position.
    pub fn log(&self) -> &[(LogPos, DataEntry)] {
        &self.log
    }
}

/// How often the reference model took each path; a sweep uses it to show its inputs reached
/// every case.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RefStats {
    pub commits: u64,
    pub key_exists: u64,
    pub key_missing: u64,
    pub version_mismatch: u64,
    /// A transaction answered from a record made earlier in the same entry.
    pub dup_same_entry: u64,
    /// A transaction answered from a record made in an earlier entry.
    pub dup_earlier_entry: u64,
    /// An id applied again because its earlier record had left the window.
    pub reapplied_after_expiry: u64,
    /// A committed `Delete` of a key that was absent.
    pub delete_missing: u64,
    /// `Check` ops evaluated.
    pub checks: u64,
}

impl RefStats {
    /// Adds `other`'s counts to these.
    pub fn add(&mut self, other: &Self) {
        let f = |a: &mut u64, b: u64| *a = a.saturating_add(b);
        f(&mut self.commits, other.commits);
        f(&mut self.key_exists, other.key_exists);
        f(&mut self.key_missing, other.key_missing);
        f(&mut self.version_mismatch, other.version_mismatch);
        f(&mut self.dup_same_entry, other.dup_same_entry);
        f(&mut self.dup_earlier_entry, other.dup_earlier_entry);
        f(
            &mut self.reapplied_after_expiry,
            other.reapplied_after_expiry,
        );
        f(&mut self.delete_missing, other.delete_missing);
        f(&mut self.checks, other.checks);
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
    stats: RefStats,
}

impl RefModel {
    pub fn new(window: u64) -> Self {
        Self {
            window: window.max(1),
            next: LogPos::new(0),
            state: BTreeMap::new(),
            history: Vec::new(),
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
    /// Applies the entry at `pos`, which the caller keeps consecutive, and returns its outcomes.
    pub fn apply(&mut self, pos: LogPos, entry: &DataEntry) -> Vec<TxnOutcome> {
        let mut outcomes = Vec::new();
        for (i, txn) in entry.txns().iter().enumerate() {
            let id = txn.id();
            let repeat = self
                .history
                .iter()
                .rev()
                .take_while(|(q, _, _)| q.get().saturating_add(self.window) > pos.get())
                .find(|(_, t, _)| *t == id)
                .copied();
            if let Some((q, _, outcome)) = repeat {
                if q == pos {
                    self.stats.dup_same_entry = self.stats.dup_same_entry.saturating_add(1);
                } else {
                    self.stats.dup_earlier_entry = self.stats.dup_earlier_entry.saturating_add(1);
                }
                outcomes.push(outcome);
                continue;
            }
            if self.history.iter().any(|(_, t, _)| *t == id) {
                self.stats.reapplied_after_expiry =
                    self.stats.reapplied_after_expiry.saturating_add(1);
            }
            let outcome =
                self.apply_txn(txn, Version::new(pos, u16::try_from(i).unwrap_or(u16::MAX)));
            self.history.push((pos, id, outcome));
            outcomes.push(outcome);
        }
        self.next = LogPos::new(pos.get().saturating_add(1));
        outcomes
    }
    /// Runs the ops in order on a copy of the state; the copy replaces the state only if no
    /// op failed.
    fn apply_txn(&mut self, txn: &Txn, version: Version) -> TxnOutcome {
        let mut scratch = self.state.clone();
        let mut missing_deletes = 0_u64;
        for (i, op) in txn.ops().iter().enumerate() {
            let (key, cond) = match op {
                Op::Put { key, cond, .. } | Op::Delete { key, cond } => (key, *cond),
                Op::Check { key, cond } => (key, Some(*cond)),
            };
            if matches!(op, Op::Check { .. }) {
                self.stats.checks = self.stats.checks.saturating_add(1);
            }
            let actual = scratch.get(key).map(|(v, _)| *v);
            let reason = match cond {
                Some(Condition::Exists) if actual.is_none() => Some(AbortReason::KeyMissing),
                Some(Condition::NotExists) if actual.is_some() => Some(AbortReason::KeyExists),
                Some(Condition::VersionEq(v)) if actual != Some(v) => {
                    Some(AbortReason::VersionMismatch { actual })
                }
                _ => None,
            };
            if let Some(reason) = reason {
                let count = match reason {
                    AbortReason::KeyExists => &mut self.stats.key_exists,
                    AbortReason::KeyMissing => &mut self.stats.key_missing,
                    AbortReason::VersionMismatch { .. } => &mut self.stats.version_mismatch,
                };
                *count = count.saturating_add(1);
                return TxnOutcome::Aborted {
                    failed_op: OpIndex::new(u8::try_from(i).unwrap_or(u8::MAX)),
                    reason,
                };
            }
            match op {
                Op::Put { key, value, .. } => {
                    scratch.insert(key.clone(), (version, value.clone()));
                }
                Op::Delete { key, .. } => {
                    if scratch.remove(key).is_none() {
                        missing_deletes = missing_deletes.saturating_add(1);
                    }
                }
                Op::Check { .. } => {}
            }
        }
        self.state = scratch;
        self.stats.commits = self.stats.commits.saturating_add(1);
        self.stats.delete_missing = self.stats.delete_missing.saturating_add(missing_deletes);
        TxnOutcome::Committed(version)
    }
    pub fn stats(&self) -> RefStats {
        self.stats
    }
    /// The first position not applied.
    pub fn next(&self) -> LogPos {
        self.next
    }
    pub fn state(&self) -> &BTreeMap<Key, (Version, Value)> {
        &self.state
    }
    /// Every outcome the model gave `id` by applying it, oldest first.
    pub fn applied_outcomes<'a>(&'a self, id: &'a TxnId) -> impl Iterator<Item = TxnOutcome> + 'a {
        self.history
            .iter()
            .filter(move |(_, t, _)| t == id)
            .map(|(_, _, o)| *o)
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
            && self.live().all(|(_, id, o)| kv.outcome(id) == Some(*o))
    }
}

/// Which invariant a check found broken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaViolationKind {
    /// Two replicas at the same applied position hold different state.
    Diverged,
    /// Two clients were told different outcomes for one transaction id.
    OutcomeDisagrees,
    /// A replica's state, or an outcome told to a client, differs from the reference model.
    ModelMismatch,
    /// A transaction id was applied twice, or told committed at two versions.
    AppliedTwice,
    /// A linearizable read missed a transaction acknowledged before it started.
    MissedAck,
    /// An at-least read reflects a position below the one it asked for.
    BehindRequested,
    /// A stale read reflects a lower position than an earlier read of the same replica.
    WentBackwards,
}

/// A failed check: what broke, at which replica and position, when known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicaViolation {
    pub kind: ReplicaViolationKind,
    pub replica: Option<ReplicaId>,
    pub pos: Option<LogPos>,
}

type ReplicaCheck = Result<(), ReplicaViolation>;

fn violation(
    kind: ReplicaViolationKind,
    replica: Option<ReplicaId>,
    pos: Option<LogPos>,
) -> ReplicaViolation {
    ReplicaViolation { kind, replica, pos }
}

/// Replicas that have applied up to the same position hold equal state, dedup table included.
pub fn replicas_converge(snapshot: &ReplicaSnapshot) -> ReplicaCheck {
    todo!("{snapshot:?}")
}

/// Every answer told for one transaction id, through any replica, is the same outcome.
pub fn outcomes_agree(ledger: &ReplicaLedger) -> ReplicaCheck {
    todo!("{ledger:?}")
}

/// Each replica's state equals the reference model's at the replica's applied position, and
/// every outcome told to a client is one the model gave that transaction.
pub fn matches_reference(snapshot: &ReplicaSnapshot, ledger: &ReplicaLedger) -> ReplicaCheck {
    for view in &snapshot.views {
        let model = RefModel::replay(&snapshot.log, view.state.applied(), snapshot.window);
        if !model.agrees(&view.state) {
            return Err(violation(
                ReplicaViolationKind::ModelMismatch,
                Some(view.replica),
                Some(view.state.applied()),
            ));
        }
    }
    let end = snapshot.log.last().map_or(LogPos::new(0), |(p, _)| {
        LogPos::new(p.get().saturating_add(1))
    });
    let model = RefModel::replay(&snapshot.log, end, snapshot.window);
    match ledger
        .txns
        .iter()
        .find(|t| !model.applied_outcomes(&t.txn).any(|o| o == t.outcome))
    {
        Some(t) => Err(violation(
            ReplicaViolationKind::ModelMismatch,
            Some(t.replica),
            None,
        )),
        None => Ok(()),
    }
}

/// A transaction id is never committed twice inside the window: two different versions told
/// as committed for one id are at least a window of positions apart.
pub fn commits_at_most_once(snapshot: &ReplicaSnapshot, ledger: &ReplicaLedger) -> ReplicaCheck {
    let mut seen: BTreeMap<TxnId, Vec<Version>> = BTreeMap::new();
    for told in &ledger.txns {
        if let TxnOutcome::Committed(version) = told.outcome {
            let versions = seen.entry(told.txn).or_default();
            let close = versions.iter().any(|v| {
                *v != version
                    && v.pos().get().abs_diff(version.pos().get()) < snapshot.window.max(1)
            });
            if close {
                return Err(violation(
                    ReplicaViolationKind::AppliedTwice,
                    Some(told.replica),
                    Some(version.pos()),
                ));
            }
            versions.push(version);
        }
    }
    Ok(())
}

/// A linearizable read reflects every transaction acknowledged before the read started: its
/// position is above the version of each such commit.
pub fn linearizable_reads_fresh(ledger: &ReplicaLedger) -> ReplicaCheck {
    todo!("{ledger:?}")
}

/// An at-least read reflects a state at a position of at least the one it asked for, and the
/// values it returned are the model's at that position.
pub fn at_least_reads_fresh(snapshot: &ReplicaSnapshot, ledger: &ReplicaLedger) -> ReplicaCheck {
    todo!("{snapshot:?} {ledger:?}")
}

/// Stale reads of one replica, in the order they were told, never reflect a lower position.
pub fn stale_reads_monotonic(ledger: &ReplicaLedger) -> ReplicaCheck {
    todo!("{ledger:?}")
}
