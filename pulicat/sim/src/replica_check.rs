//! Invariant checks for replicas: plain functions of what every replica holds, the committed
//! log, and a ledger of what clients were told. The reference model replays the log the
//! slowest, simplest way, so it can be trusted more than the code it checks.
use pulicat_core::{DataEntry, Key, KvState, LogPos, ReplicaId, TxnId, TxnOutcome, Value, Version};
use std::collections::BTreeMap;

mod ledger;
mod model;
mod scan;
mod watch;

pub use ledger::{Mark, ReadTold, ReplicaLedger, Told, TxnTold};
pub use model::{Applied, RefCase, RefModel, RefStats};
pub use scan::{ScanPage, random_scan};
pub use watch::{ReplicaWatch, TxnIds};

/// One row of a scan: key, version and value.
pub type ScanRow = (Key, Version, Value);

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
    /// A committed Append's counter, entry or version is wrong, or a counter was returned to
    /// two transactions.
    BadCounter,
}

/// A failed check: what broke, at which replica and position, when known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicaViolation {
    pub kind: ReplicaViolationKind,
    pub replica: Option<ReplicaId>,
    pub pos: Option<LogPos>,
}

pub(in crate::replica_check) type ReplicaCheck = Result<(), ReplicaViolation>;

pub(in crate::replica_check) fn violation(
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
    match (ledger.since(Mark::default()).txns.iter())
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
    for told in ledger.since(Mark::default()).txns {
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
