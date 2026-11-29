//! Invariant checks for replicas: plain functions of what every replica holds, the committed
//! log, and a ledger of what clients were told. The reference model replays the log the
//! slowest, simplest way, so it can be trusted more than the code it checks.
use pulicat_core::{
    DataEntry, Instant, Key, KvState, LogPos, ReadConsistency, ReplicaId, TxnId, TxnOutcome, Value,
    Version,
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
#[derive(Clone, Debug, Default)]
pub struct ReplicaSnapshot {
    views: Vec<ReplicaView>,
    log: Vec<(LogPos, DataEntry)>,
}

impl ReplicaSnapshot {
    pub fn new(log: Vec<(LogPos, DataEntry)>) -> Self {
        Self {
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

/// The naive reference: the log replayed one transaction at a time over a plain map, with a
/// dedup record kept forever and found by scanning. It has no window and no batching.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RefModel {
    state: BTreeMap<Key, (Version, Value)>,
    /// Every transaction applied or deduplicated, in log order.
    outcomes: Vec<(TxnId, TxnOutcome)>,
    /// How many times each id was applied rather than answered from an earlier record.
    applications: BTreeMap<TxnId, u32>,
}

impl RefModel {
    /// Replays `log` below `upto`.
    pub fn replay(log: &[(LogPos, DataEntry)], upto: LogPos) -> Self {
        todo!("replay {} entries below {upto:?}", log.len())
    }
    pub fn state(&self) -> &BTreeMap<Key, (Version, Value)> {
        &self.state
    }
    /// The outcome the model gives `id`, or `None` if it never appeared.
    pub fn outcome(&self, id: &TxnId) -> Option<TxnOutcome> {
        self.outcomes.iter().find(|(t, _)| t == id).map(|(_, o)| *o)
    }
    pub fn applications(&self, id: &TxnId) -> u32 {
        self.applications.get(id).copied().unwrap_or(0)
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

/// Replicas that have applied up to the same position hold equal state, dedup table included.
pub fn replicas_converge(snapshot: &ReplicaSnapshot) -> ReplicaCheck {
    todo!("{snapshot:?}")
}

/// Every answer told for one transaction id, through any replica, is the same outcome.
pub fn outcomes_agree(ledger: &ReplicaLedger) -> ReplicaCheck {
    todo!("{ledger:?}")
}

/// Each replica's state equals the reference model's at the replica's applied position, and
/// every outcome told to a client equals the model's outcome for that transaction.
pub fn matches_reference(snapshot: &ReplicaSnapshot, ledger: &ReplicaLedger) -> ReplicaCheck {
    todo!("{snapshot:?} {ledger:?}")
}

/// Each transaction id is applied at most once by the reference model over the committed
/// log, and every commit told for it carries one version.
pub fn commits_at_most_once(snapshot: &ReplicaSnapshot, ledger: &ReplicaLedger) -> ReplicaCheck {
    todo!("{snapshot:?} {ledger:?}")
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
