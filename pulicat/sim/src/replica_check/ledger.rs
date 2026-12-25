//! What clients were told, kept outside every replica.
use super::scan::ScanPage;
use super::{ReplicaCheck, ReplicaViolation, ReplicaViolationKind, violation};
use pulicat_core::{
    CallId, Instant, Key, LogPos, ReadConsistency, ReplicaId, TxnId, TxnOutcome, Value, Version,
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
    /// The pages of the reads that were scans, by index in `reads`. A scan's read has no keys.
    pages: BTreeMap<usize, ScanPage>,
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
    /// Records the answer to a scan: a read with no keys, and the page it returned. The usual
    /// freshness rules apply to it as to any read.
    pub fn scan_told(&mut self, told: ReadTold, page: ScanPage) {
        self.pages.insert(self.reads.len(), page);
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
    /// How many answers have been recorded; it changes whenever the ledger does.
    pub fn records(&self) -> usize {
        self.txns.len().saturating_add(self.reads.len())
    }
    /// The end of what has been recorded so far.
    pub fn mark(&self) -> Mark {
        Mark {
            txns: self.txns.len(),
            reads: self.reads.len(),
        }
    }
    /// The answers recorded after `mark`, in the order they were told.
    pub fn since(&self, mark: Mark) -> Told<'_> {
        let reads = (self.reads.iter().enumerate().skip(mark.reads))
            .map(|(i, read)| (read, self.pages.get(&i)))
            .collect();
        Told {
            txns: self.txns.get(mark.txns..).unwrap_or_default(),
            reads,
        }
    }
    /// A replica answers each call it accepts exactly once, whatever the kind of request. A call
    /// that reaches a replica while still waiting there (a duplicate) draws no answer, and a call
    /// is answered later only if it was waiting. A copy that arrives after the answer is a new
    /// call to the replica and may be answered again.
    pub fn answered_once(&self) -> ReplicaCheck {
        self.resent.map_or(Ok(()), Err)
    }
}

/// A point in a ledger: how many transaction answers and read answers it held then. The
/// default is the start, before any answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Mark {
    txns: usize,
    reads: usize,
}

/// The answers a ledger recorded after a mark, in the order they were told.
#[derive(Clone, Debug)]
pub struct Told<'a> {
    pub txns: &'a [TxnTold],
    /// Each read, with the page it returned if it was a scan.
    pub reads: Vec<(&'a ReadTold, Option<&'a ScanPage>)>,
}
