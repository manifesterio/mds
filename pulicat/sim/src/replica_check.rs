//! Invariant checks for replicas: plain functions of what every replica holds, the committed
//! log, and a ledger of what clients were told. The reference model replays the log the
//! slowest, simplest way, so it can be trusted more than the code it checks.
use pulicat_core::{
    AbortReason, CallId, Condition, DEDUP_WINDOW, DataEntry, Instant, Key, KvState, LogPos, Op,
    OpIndex, ReadConsistency, ReplicaId, Txn, TxnId, TxnOutcome, Value, Version,
};
use std::collections::{BTreeMap, BTreeSet};

/// One answer to a client's read, with when the read started.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadTold {
    pub replica: ReplicaId,
    pub consistency: ReadConsistency,
    /// When the client sent the call that was answered.
    pub started: Instant,
    /// When the client received the answer.
    pub told: Instant,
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
    /// Calls a replica incarnation has accepted and not answered yet, as seen from outside.
    waiting: BTreeSet<(ReplicaId, u32, CallId)>,
    /// The first call answered more than once for one acceptance.
    resent: Option<ReplicaViolation>,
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
    /// Notes that `call` reached `replica`, in its `incarnation`, and whether the replica
    /// answered it in the same step. A call that is not answered at once is waiting until its
    /// answer comes. A call that arrives while waiting must not be answered again, except a
    /// transaction submit, which a client's retry under a new call id may have taken over.
    pub fn call_delivered(
        &mut self,
        replica: ReplicaId,
        incarnation: u32,
        call: CallId,
        submit: bool,
        answered: bool,
    ) {
        let key = (replica, incarnation, call);
        if !answered {
            self.waiting.insert(key);
        } else if self.waiting.remove(&key) && !submit {
            self.answered_twice(replica);
        }
    }
    /// Notes an answer to `call` that `replica` sent in a step that did not deliver that call.
    /// The call must be waiting.
    pub fn answer_sent_later(&mut self, replica: ReplicaId, incarnation: u32, call: CallId) {
        if !self.waiting.remove(&(replica, incarnation, call)) {
            self.answered_twice(replica);
        }
    }
    fn answered_twice(&mut self, replica: ReplicaId) {
        if self.resent.is_none() {
            self.resent = Some(violation(
                ReplicaViolationKind::AnsweredTwice,
                Some(replica),
                None,
            ));
        }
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
#[derive(Clone, Copy, Debug)]
pub struct ReplicaView<'a> {
    pub replica: ReplicaId,
    pub state: &'a KvState,
}

/// Every replica's state, and the log they apply, at one moment of a run.
#[derive(Clone, Debug)]
pub struct ReplicaSnapshot<'a> {
    window: u64,
    views: Vec<ReplicaView<'a>>,
    log: &'a [(LogPos, DataEntry)],
}

impl<'a> ReplicaSnapshot<'a> {
    /// `window` is the dedup window the replicas use.
    pub fn new(log: &'a [(LogPos, DataEntry)], window: u64) -> Self {
        Self {
            window,
            views: Vec::new(),
            log,
        }
    }
    pub fn add_view(&mut self, view: ReplicaView<'a>) {
        self.views.push(view);
    }
    pub fn views(&self) -> &[ReplicaView<'a>] {
        &self.views
    }
    /// The committed entries in position order, with no gaps from the first position.
    pub fn log(&self) -> &[(LogPos, DataEntry)] {
        self.log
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
    /// The records in `history`, by id, oldest first: the same records, found without a scan.
    by_id: BTreeMap<TxnId, Vec<(LogPos, TxnOutcome)>>,
    stats: RefStats,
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
    /// Applies the entry at `pos`, which the caller keeps consecutive, and returns its outcomes.
    pub fn apply(&mut self, pos: LogPos, entry: &DataEntry) -> Vec<TxnOutcome> {
        let mut outcomes = Vec::new();
        for (i, txn) in entry.txns().iter().enumerate() {
            let id = txn.id();
            let repeat = self
                .by_id
                .get(&id)
                .and_then(|records| records.last())
                .filter(|(q, _)| q.get().saturating_add(self.window) > pos.get())
                .cloned();
            if let Some((q, outcome)) = repeat {
                if q == pos {
                    self.stats.dup_same_entry = self.stats.dup_same_entry.saturating_add(1);
                } else {
                    self.stats.dup_earlier_entry = self.stats.dup_earlier_entry.saturating_add(1);
                }
                outcomes.push(outcome);
                continue;
            }
            if self.by_id.contains_key(&id) {
                self.stats.reapplied_after_expiry =
                    self.stats.reapplied_after_expiry.saturating_add(1);
            }
            let outcome =
                self.apply_txn(txn, Version::new(pos, u16::try_from(i).unwrap_or(u16::MAX)));
            self.history.push((pos, id, outcome.clone()));
            self.by_id
                .entry(id)
                .or_default()
                .push((pos, outcome.clone()));
            outcomes.push(outcome);
        }
        self.next = LogPos::new(pos.get().saturating_add(1));
        outcomes
    }
    /// Runs the ops in order, holding their writes aside; they reach the state only if no op
    /// failed. A key written earlier in the transaction is read from the writes held aside.
    fn apply_txn(&mut self, txn: &Txn, version: Version) -> TxnOutcome {
        let mut staged: BTreeMap<&Key, Option<(Version, Value)>> = BTreeMap::new();
        let mut missing_deletes = 0_u64;
        for (i, op) in txn.ops().iter().enumerate() {
            let (key, cond) = match op {
                Op::Put { key, cond, .. } | Op::Delete { key, cond } => (key, *cond),
                Op::Check { key, cond } => (key, Some(*cond)),
                Op::Append { .. } => unimplemented!("the model does not apply appends yet"),
            };
            if matches!(op, Op::Check { .. }) {
                self.stats.checks = self.stats.checks.saturating_add(1);
            }
            let current = match staged.get(key) {
                Some(held) => held.as_ref(),
                None => self.state.get(key),
            };
            let actual = current.map(|(v, _)| *v);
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
                    AbortReason::NotACounter | AbortReason::CounterOverflow => {
                        unimplemented!("the model does not apply appends yet")
                    }
                };
                *count = count.saturating_add(1);
                return TxnOutcome::Aborted {
                    failed_op: OpIndex::new(u8::try_from(i).unwrap_or(u8::MAX)),
                    reason,
                };
            }
            match op {
                Op::Put { key, value, .. } => {
                    staged.insert(key, Some((version, value.clone())));
                }
                Op::Delete { key, .. } => {
                    if actual.is_none() {
                        missing_deletes = missing_deletes.saturating_add(1);
                    }
                    staged.insert(key, None);
                }
                Op::Check { .. } => {}
                Op::Append { .. } => unimplemented!("the model does not apply appends yet"),
            }
        }
        for (key, write) in staged {
            match write {
                Some(entry) => {
                    self.state.insert(key.clone(), entry);
                }
                None => {
                    self.state.remove(key);
                }
            }
        }
        self.stats.commits = self.stats.commits.saturating_add(1);
        self.stats.delete_missing = self.stats.delete_missing.saturating_add(missing_deletes);
        TxnOutcome::Committed {
            version,
            counters: Vec::new(),
        }
    }
    pub fn stats(&self) -> RefStats {
        self.stats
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
    /// A replica answered one accepted call twice, or answered a call that was not waiting.
    AnsweredTwice,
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
    let mut at: BTreeMap<LogPos, &KvState> = BTreeMap::new();
    for view in &snapshot.views {
        match at.get(&view.state.applied()) {
            Some(other) if *other != view.state => {
                return Err(violation(
                    ReplicaViolationKind::Diverged,
                    Some(view.replica),
                    Some(view.state.applied()),
                ));
            }
            Some(_) => {}
            None => {
                at.insert(view.state.applied(), view.state);
            }
        }
    }
    Ok(())
}

/// A replica answers each call it accepts exactly once, whatever the kind of request. A call
/// that reaches a replica while still waiting there (a duplicate) draws no answer, and a call
/// is answered later only if it was waiting. A copy that arrives after the answer is a new
/// call to the replica and may be answered again.
pub fn answered_once(ledger: &ReplicaLedger) -> ReplicaCheck {
    ledger.resent.map_or(Ok(()), Err)
}

/// Every answer told for one transaction id, through any replica, is the same outcome.
pub fn outcomes_agree(ledger: &ReplicaLedger) -> ReplicaCheck {
    ReplicaWatch::new(DEDUP_WINDOW).outcomes(ledger)
}

/// Each replica's state equals the reference model's at the replica's applied position, and
/// every outcome told to a client is one the model gave that transaction.
pub fn matches_reference(snapshot: &ReplicaSnapshot, ledger: &ReplicaLedger) -> ReplicaCheck {
    for view in &snapshot.views {
        let model = RefModel::replay(snapshot.log, view.state.applied(), snapshot.window);
        if !model.agrees(view.state) {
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
    let model = RefModel::replay(snapshot.log, end, snapshot.window);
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
        if let TxnOutcome::Committed { version, .. } = told.outcome {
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

/// A linearizable read reflects every transaction acknowledged before the read started.
///
/// For a read started at `t`, take every transaction told `Committed` at a time before `t`. The
/// read's position must be above the position of each one's version, so the read's state
/// includes it. Each key's answer is also checked against the reference model's state at that
/// position, so for every key read the answer is the value of the last write to it that had been
/// acknowledged before `t`, or of a later one. The rule is about acknowledgements, not about
/// which keys the transaction wrote, so a read of other keys is held to it too.
pub fn linearizable_reads_fresh(ledger: &ReplicaLedger) -> ReplicaCheck {
    ReplicaWatch::new(DEDUP_WINDOW).linearizable(ledger)
}

/// An at-least read reflects a state at a position above the one it asked for.
pub fn at_least_reads_fresh(ledger: &ReplicaLedger) -> ReplicaCheck {
    ReplicaWatch::new(DEDUP_WINDOW).at_least(ledger)
}

/// A stale read of one replica incarnation never reflects a lower position than a stale read
/// of the same replica that was told before it started.
pub fn stale_reads_monotonic(ledger: &ReplicaLedger) -> ReplicaCheck {
    ReplicaWatch::new(DEDUP_WINDOW).stale(ledger)
}

/// How many answers of each kind a watch has already looked at.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    outcomes: usize,
    commits: usize,
    linearizable: usize,
    at_least: usize,
    stale: usize,
    model_txns: usize,
    model_reads: usize,
}

type KeyState = Option<(Version, Value)>;

/// The same checks as the functions above, done incrementally: every method looks only at
/// what was added to the ledger and the log since its last call, and keeps what it needs from
/// before. Ledger entries must be appended in time order.
#[derive(Clone, Debug)]
pub struct ReplicaWatch {
    window: u64,
    seen: Seen,
    first: BTreeMap<TxnId, TxnOutcome>,
    /// Running maximum of committed positions, with the time each commit was told.
    commits: Vec<(Instant, LogPos)>,
    /// Per replica: running maximum of the positions its stale reads reflected, by time told.
    stale: BTreeMap<ReplicaId, Vec<(Instant, LogPos)>>,
    global: RefModel,
    /// For each key, its state after each entry that changed it, in log order.
    keys: BTreeMap<Key, Vec<(LogPos, KeyState)>>,
    /// Per replica: its reference model, and the position at which the state last agreed.
    views: BTreeMap<ReplicaId, (RefModel, Option<LogPos>)>,
}

impl ReplicaWatch {
    pub fn new(window: u64) -> Self {
        Self {
            window,
            seen: Seen::default(),
            first: BTreeMap::new(),
            commits: Vec::new(),
            stale: BTreeMap::new(),
            global: RefModel::new(window),
            keys: BTreeMap::new(),
            views: BTreeMap::new(),
        }
    }
    /// The reference model over the whole log seen so far.
    pub fn model(&self) -> &RefModel {
        &self.global
    }

    pub fn outcomes(&mut self, ledger: &ReplicaLedger) -> ReplicaCheck {
        for t in ledger.txns.iter().skip(self.seen.outcomes) {
            match self.first.get(&t.txn) {
                Some(first) if *first != t.outcome => {
                    return Err(violation(
                        ReplicaViolationKind::OutcomeDisagrees,
                        Some(t.replica),
                        None,
                    ));
                }
                Some(_) => {}
                None => {
                    self.first.insert(t.txn, t.outcome.clone());
                }
            }
        }
        self.seen.outcomes = ledger.txns.len();
        Ok(())
    }

    pub fn linearizable(&mut self, ledger: &ReplicaLedger) -> ReplicaCheck {
        for t in ledger.txns.iter().skip(self.seen.commits) {
            if let TxnOutcome::Committed { version: v, .. } = t.outcome {
                let high = self.commits.last().map_or(v.pos(), |c| c.1.max(v.pos()));
                self.commits.push((t.at, high));
            }
        }
        self.seen.commits = ledger.txns.len();
        for r in ledger.reads.iter().skip(self.seen.linearizable) {
            if r.consistency != ReadConsistency::Linearizable {
                continue;
            }
            let n = self.commits.partition_point(|(at, _)| *at < r.started);
            let acked = n.checked_sub(1).and_then(|i| self.commits.get(i));
            if let Some((_, pos)) = acked
                && r.at <= *pos
            {
                return Err(violation(
                    ReplicaViolationKind::MissedAck,
                    Some(r.replica),
                    Some(*pos),
                ));
            }
        }
        self.seen.linearizable = ledger.reads.len();
        Ok(())
    }

    pub fn at_least(&mut self, ledger: &ReplicaLedger) -> ReplicaCheck {
        for r in ledger.reads.iter().skip(self.seen.at_least) {
            if let ReadConsistency::AtLeast(pos) = r.consistency
                && r.at <= pos
            {
                return Err(violation(
                    ReplicaViolationKind::BehindRequested,
                    Some(r.replica),
                    Some(pos),
                ));
            }
        }
        self.seen.at_least = ledger.reads.len();
        Ok(())
    }

    pub fn stale(&mut self, ledger: &ReplicaLedger) -> ReplicaCheck {
        for r in ledger.reads.iter().skip(self.seen.stale) {
            if r.consistency != ReadConsistency::Stale {
                continue;
            }
            let earlier = self.stale.entry(r.replica).or_default();
            let n = earlier.partition_point(|(told, _)| *told < r.started);
            let high = n.checked_sub(1).and_then(|i| earlier.get(i));
            if let Some((_, pos)) = high
                && r.at < *pos
            {
                return Err(violation(
                    ReplicaViolationKind::WentBackwards,
                    Some(r.replica),
                    Some(r.at),
                ));
            }
            let top = earlier.last().map_or(r.at, |e| e.1.max(r.at));
            earlier.push((r.told, top));
        }
        self.seen.stale = ledger.reads.len();
        Ok(())
    }

    /// The state of `key` with every entry below `at` applied.
    fn key_at(&self, key: &Key, at: LogPos) -> KeyState {
        let history = self.keys.get(key)?;
        let n = history.partition_point(|(pos, _)| *pos < at);
        n.checked_sub(1)
            .and_then(|i| history.get(i))
            .and_then(|(_, state)| state.clone())
    }

    /// Takes the log's new entries into the reference model.
    fn advance(&mut self, log: &[(LogPos, DataEntry)]) {
        while let Some((pos, entry)) = usize::try_from(self.global.next().get())
            .ok()
            .and_then(|i| log.get(i))
        {
            self.global.apply(*pos, entry);
            for key in entry.txns().iter().flat_map(Txn::ops).map(Op::key) {
                let state = self.global.get(key).cloned();
                let history = self.keys.entry(key.clone()).or_default();
                if history.last().is_none_or(|(_, last)| *last != state) {
                    history.push((*pos, state));
                }
            }
        }
    }

    /// Compares every replica, and every answer told so far, with the reference model of
    /// `log`, which must hold the whole committed log. Replicas and answers are compared
    /// only if they are new or changed.
    pub fn against_model(
        &mut self,
        log: &[(LogPos, DataEntry)],
        views: &[ReplicaView],
        ledger: &ReplicaLedger,
    ) -> ReplicaCheck {
        self.advance(log);
        self.views
            .retain(|id, _| views.iter().any(|v| v.replica == *id));
        for view in views {
            let applied = view.state.applied();
            let (model, agreed) = self
                .views
                .entry(view.replica)
                .or_insert_with(|| (RefModel::new(self.window), None));
            while model.next() < applied {
                let entry = usize::try_from(model.next().get())
                    .ok()
                    .and_then(|i| log.get(i));
                let Some((pos, entry)) = entry else {
                    break;
                };
                model.apply(*pos, entry);
            }
            if *agreed != Some(applied) {
                if model.next() != applied || !model.agrees(view.state) {
                    return Err(violation(
                        ReplicaViolationKind::ModelMismatch,
                        Some(view.replica),
                        Some(applied),
                    ));
                }
                *agreed = Some(applied);
            }
        }
        for t in ledger.txns.iter().skip(self.seen.model_txns) {
            if !self.global.applied_outcomes(&t.txn).any(|o| o == t.outcome) {
                return Err(violation(
                    ReplicaViolationKind::ModelMismatch,
                    Some(t.replica),
                    None,
                ));
            }
        }
        self.seen.model_txns = ledger.txns.len();
        for r in ledger.reads.iter().skip(self.seen.model_reads) {
            let wrong = r.at > self.global.next()
                || r.keys.len() != r.found.len()
                || r.keys
                    .iter()
                    .zip(&r.found)
                    .any(|(k, f)| self.key_at(k, r.at) != *f);
            if wrong {
                return Err(violation(
                    ReplicaViolationKind::ModelMismatch,
                    Some(r.replica),
                    Some(r.at),
                ));
            }
        }
        self.seen.model_reads = ledger.reads.len();
        Ok(())
    }
}
