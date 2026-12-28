//! The replica: one process's view of a table. It wraps a [`VirtualLog`] as a nested state
//! machine, applies the log to a [`KvState`], batches submitted transactions into log
//! entries, and answers reads.
//!
//! Message flow: a client sends [`ReplicaMsg::Call`] and gets [`ReplicaMsg::Done`] with the
//! same call id. The replica drives its `VirtualLog` by direct calls; whatever that log sends
//! to the chain store or a loglet store leaves as [`ReplicaMsg::Log`] to
//! [`ReplicaDest::Log`], and the stores' replies come back the same way.
use crate::{
    BatchId, BoundsError, CallId, DataEntry, EncodedEntry, EntrySize, ExtendResult, Instant, Key,
    KvState, ListLimit, LogPos, LogletConfig, LogletId, MAX_ENTRY_BYTES, MAX_OPS_PER_TXN,
    MAX_TXNS_PER_ENTRY, Outbox, ReadConsistency, ReplicaId, Scan, StateMachine, Txn, TxnId,
    TxnOutcome, Value, Version, VirtualDest, VirtualLog, VirtualMsg, VirtualRead, VirtualRequest,
    VirtualResult, check_len,
};
use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroU32;

/// The most transactions waiting to be batched. A submit that finds the queue full is
/// refused with [`Refusal::Unavailable`].
pub const MAX_QUEUED_TXNS: usize = 4096;

/// The most reads held at once, whether waiting for a tail check or for a position.
pub const MAX_WAITING_READS: usize = 4096;

/// How long a read may wait, in nanoseconds, before it is answered [`Refusal::Unavailable`].
pub const READ_WAIT_NANOS: u64 = 10_000_000_000;

/// 1..=100 keys for one consistent multi-key read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadKeys(Vec<Key>);

impl TryFrom<Vec<Key>> for ReadKeys {
    type Error = BoundsError;
    fn try_from(keys: Vec<Key>) -> Result<Self, BoundsError> {
        check_len(keys.len(), 1, MAX_OPS_PER_TXN)?;
        Ok(Self(keys))
    }
}

impl ReadKeys {
    pub fn as_slice(&self) -> &[Key] {
        &self.0
    }
}

/// What a client asks of a replica.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplicaRequest {
    /// Apply the transaction at most once, however many times it is submitted.
    Submit(Txn),
    /// Read one key.
    Get {
        key: Key,
        consistency: ReadConsistency,
    },
    /// Read every key at one applied position.
    TransactGet {
        keys: ReadKeys,
        consistency: ReadConsistency,
    },
    /// Read one page of the keys under a prefix, at one applied position.
    Scan {
        scan: Scan,
        consistency: ReadConsistency,
    },
    /// Admin: extend the log's chain; passed to the nested log unchanged.
    Extend { after: LogletId, new: LogletConfig },
    /// Admin: a copy of the state once the applied position reaches `at_least`.
    Capture { at_least: LogPos },
}

/// A key's version and value, or `None` if the key is absent.
pub type Found = Option<(Version, Value)>;

/// Why a request was not served. Neither refusal changes any state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The replica cannot take the request now: the queue or the set of waiting reads is
    /// full, a read waited too long, or the nested log is busy. The client may retry, with
    /// the same transaction id for a submit.
    Unavailable,
    /// The transaction does not fit in one entry even on its own. Retrying cannot help.
    TooLarge,
}

/// The answer to one request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplicaResult {
    /// The transaction was applied locally, with this outcome.
    Txn(TxnOutcome),
    /// The key's state at the replica's applied position `at`, the first position not yet
    /// applied when the read was served.
    Got {
        at: LogPos,
        found: Found,
    },
    /// One entry per requested key, in request order, all read at the same position `at`.
    GotMany {
        at: LogPos,
        found: Vec<Found>,
    },
    /// One scan page read at position `at`. `cursor` is the last key returned, given only when
    /// more keys under the prefix may follow.
    Scanned {
        at: LogPos,
        items: Vec<(Key, Version, Value)>,
        cursor: Option<Key>,
    },
    Extend(ExtendResult),
    /// Answers [`ReplicaRequest::Capture`] once the applied position is at least `at_least`:
    /// an O(1) copy of the state.
    Captured(KvState),
    Refused(Refusal),
}

/// Every message a [`Replica`] receives or sends; the variants are directional.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplicaMsg {
    /// In, from a client. `call` is chosen by the client and echoed in the matching `Done`.
    Call { call: CallId, req: ReplicaRequest },
    /// Out, to [`ReplicaDest::Caller`].
    Done { call: CallId, result: ReplicaResult },
    /// In: a store's reply for the nested log. Out: a store request from it, to
    /// [`ReplicaDest::Log`].
    Log(VirtualMsg),
}

/// Logical destination of an outgoing message.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReplicaDest {
    /// Whoever issued the request being answered.
    Caller,
    /// A store of the nested log, named as the log names it.
    Log(VirtualDest),
}

/// A defect to inject into the replica, to show the checks catch it.
#[cfg(feature = "planted-bugs")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaBug {
    /// Answer a transaction `Committed` as soon as its entry is appended, before it is
    /// applied, even if it would abort.
    EarlyCommit,
    /// Serve a linearizable read from local state without checking the tail.
    SkipTailCheck,
    /// Serve `AtLeast(pos)` once `applied() >= pos` instead of `applied() > pos`.
    AtLeastOffByOne,
}

/// Group commit: transactions queue while an append is in flight, and the next entry takes as
/// many as fit under the entry limits. The first queued transaction always goes in.
#[derive(Debug)]
struct Batcher {
    next_seq: u64,
    queue: VecDeque<Txn>,
    /// The entry being appended.
    in_flight: Option<InFlight>,
    /// Every transaction that has been accepted and not yet answered, with the caller to
    /// answer. A retry with the same id replaces the caller, so the answer goes to the newest
    /// asker and the transaction is never queued twice. The earlier caller is not answered by
    /// this replica.
    waiters: BTreeMap<TxnId, CallId>,
}

/// An entry handed to the log and not yet acknowledged.
#[derive(Debug)]
struct InFlight {
    /// The ids in the entry, in entry order.
    ids: Vec<TxnId>,
    entry: EncodedEntry,
    /// The call to the log that carries the entry.
    call: CallId,
    /// The log refused the call as busy; the next flush sends the entry again.
    refused: bool,
}

/// What a waiting read needs before it can be served.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Gate {
    /// A tail check has not been sent yet.
    Tail,
    /// The tail check that was sent after the read arrived has not answered yet.
    Checking,
    /// The applied position must reach this one.
    Applied(LogPos),
}

/// A read held until its gate opens.
#[derive(Clone, Debug)]
struct HeldRead {
    call: CallId,
    keys: Vec<Key>,
    /// `Get` answers `Got`; `TransactGet` answers `GotMany`.
    single: bool,
    /// Answers `Captured` with the state instead of reading keys.
    capture: bool,
    /// Answers `Scanned` with this page instead of reading keys.
    scan: Option<Scan>,
    gate: Gate,
    expires: Instant,
}

/// What the nested log's single reading role is doing. Applying the log and checking the tail
/// both use it, so they take turns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadRole {
    Idle,
    Applying,
    CheckingTail,
}

/// How many entries one read of the log asks for.
const READ_PAGE: u32 = 64;

fn done(call: CallId, result: ReplicaResult, out: &mut Outbox<ReplicaMsg, ReplicaDest>) {
    out.push((ReplicaMsg::Done { call, result }, ReplicaDest::Caller));
}

/// One replica of a table. A fresh value is the whole state after a crash: it knows nothing
/// but the stores and starts applying from the first position.
#[derive(Debug)]
pub struct Replica {
    log: VirtualLog,
    kv: KvState,
    batcher: Batcher,
    /// Reads waiting for the tail check or for a position, oldest first. At most
    /// [`MAX_WAITING_READS`]; each one is dropped with `Unavailable` after [`READ_WAIT_NANOS`].
    held: VecDeque<HeldRead>,
    role: ReadRole,
    next_call: u64,
    /// The extend in progress: the id used with the log, and the client's call to answer.
    extend: Option<(CallId, CallId)>,
    /// Calls to the log's append or read role that it answered busy.
    busy_retries: u64,
    /// Client calls ignored because the same call id was already waiting for its answer.
    ignored_calls: u64,
    /// Entries the log refused to write at their bound.
    past_bound: u64,
    /// The log reported the replica's position trimmed: it refuses everything and makes no log
    /// calls until it is rebuilt from the snapshot.
    lost: bool,
    #[cfg(feature = "planted-bugs")]
    bug: Option<ReplicaBug>,
}

impl Replica {
    /// A replica over `log` that starts from `kv`, a state captured earlier, instead of from
    /// an empty state; its id is the log's.
    pub fn from_state(log: VirtualLog, kv: KvState) -> Self {
        Self {
            log,
            kv,
            batcher: Batcher {
                next_seq: 0,
                queue: VecDeque::new(),
                in_flight: None,
                waiters: BTreeMap::new(),
            },
            held: VecDeque::new(),
            role: ReadRole::Idle,
            next_call: 0,
            extend: None,
            busy_retries: 0,
            ignored_calls: 0,
            past_bound: 0,
            lost: false,
            #[cfg(feature = "planted-bugs")]
            bug: None,
        }
    }

    /// True once the log reports the replica's position trimmed, so it must reload its state
    /// from the snapshot.
    pub const fn needs_reload(&self) -> bool {
        self.lost
    }

    /// A replica over `log` that starts from an empty state.
    pub fn new(log: VirtualLog) -> Self {
        Self::from_state(log, KvState::default())
    }
    #[cfg(feature = "planted-bugs")]
    #[must_use]
    pub fn with_bug(mut self, bug: ReplicaBug) -> Self {
        self.bug = Some(bug);
        self
    }
    /// Runs the nested log with `bug`.
    #[cfg(feature = "planted-bugs")]
    #[must_use]
    pub fn with_virtual_bug(mut self, bug: crate::VirtualBug) -> Self {
        self.log = self.log.with_bug(bug);
        self
    }
    /// Runs the nested loglets with `bug`.
    #[cfg(feature = "planted-bugs")]
    #[must_use]
    pub fn with_loglet_bug(mut self, bug: crate::Bug) -> Self {
        self.log = self.log.with_loglet_bug(bug);
        self
    }
    pub const fn id(&self) -> ReplicaId {
        self.log.replica()
    }
    /// The state applied so far.
    pub const fn state(&self) -> &KvState {
        &self.kv
    }
    /// The nested log, for its counters.
    pub const fn log(&self) -> &VirtualLog {
        &self.log
    }
    /// Transactions queued and not yet in an entry.
    pub fn queued(&self) -> usize {
        self.batcher.queue.len()
    }
    /// Entries refused at their bound since this replica was made.
    pub const fn past_bound(&self) -> u64 {
        self.past_bound
    }
    /// Reads waiting for a tail check or a position.
    pub fn waiting_reads(&self) -> usize {
        self.held.len()
    }
    /// Keys in the applied state.
    pub fn key_count(&self) -> usize {
        self.kv.key_count()
    }
    /// Entries applied since the snapshot that the cached chain publishes, or since the first
    /// position if it publishes none.
    pub fn applied_since_snapshot(&self) -> u64 {
        let snapshot = self
            .log
            .cached_chain()
            .and_then(|(chain, _)| chain.snapshot());
        let covers = snapshot.map_or(0, |s| s.covers().get());
        self.kv.applied().get().saturating_sub(covers)
    }
    /// Nanoseconds since the read that obtained the cached chain was sent, at `now`; counted
    /// from 0 before any chain was read.
    pub fn chain_age(&self, now: Instant) -> u64 {
        let read_at = self.log.cached_chain().map_or(0, |(_, at)| at.get());
        now.get().saturating_sub(read_at)
    }
    /// Transactions accepted and not yet answered.
    pub fn pending_txns(&self) -> usize {
        self.batcher.waiters.len()
    }

    /// Calls to the nested log's append or read role that it answered busy; each is tried again
    /// on a later tick.
    pub const fn busy_retries(&self) -> u64 {
        self.busy_retries
    }
    /// Client calls ignored because the same call id was still waiting for its answer.
    pub const fn ignored_calls(&self) -> u64 {
        self.ignored_calls
    }
    /// True if `call` is a client call that has been accepted and not yet answered.
    fn is_pending(&self, call: CallId) -> bool {
        self.batcher.waiters.values().any(|c| *c == call)
            || self.held.iter().any(|h| h.call == call)
            || self.extend.is_some_and(|(_, client)| client == call)
    }

    /// Calls the nested log and handles everything it sends back.
    fn call_log(
        &mut self,
        req: VirtualRequest,
        now: Instant,
        out: &mut Outbox<ReplicaMsg, ReplicaDest>,
    ) -> CallId {
        let call = CallId::new(self.next_call);
        self.next_call = self.next_call.saturating_add(1);
        let sent = self.log.receive(VirtualMsg::Call { call, req }, now);
        self.dispatch(sent, now, out);
        call
    }

    /// Store requests of the log leave the replica; its answers are handled here.
    fn dispatch(
        &mut self,
        sent: Outbox<VirtualMsg, VirtualDest>,
        now: Instant,
        out: &mut Outbox<ReplicaMsg, ReplicaDest>,
    ) {
        for (msg, dest) in sent {
            match msg {
                VirtualMsg::Done { call, result } => self.on_done(call, result, now, out),
                msg @ (VirtualMsg::ToMeta { .. } | VirtualMsg::ToLoglet { .. }) => {
                    out.push((ReplicaMsg::Log(msg), ReplicaDest::Log(dest)));
                }
                VirtualMsg::Call { .. }
                | VirtualMsg::FromMeta { .. }
                | VirtualMsg::FromLoglet { .. } => {}
            }
        }
    }

    fn on_done(
        &mut self,
        call: CallId,
        result: VirtualResult,
        now: Instant,
        out: &mut Outbox<ReplicaMsg, ReplicaDest>,
    ) {
        match result {
            VirtualResult::Appended(pos) => self.on_appended(pos, now, out),
            VirtualResult::PastBound => self.requeue(),
            VirtualResult::Read(read) => self.on_read(read, now, out),
            VirtualResult::Tail(tail) => self.on_tail(tail, now, out),
            // The entries below the seal are committed, so applying them goes on meanwhile.
            VirtualResult::TailSealed => {
                self.read_refused();
                self.drive(true, now, out);
            }
            VirtualResult::Extend(result) => {
                if let Some((_, client)) = self.extend.take() {
                    done(client, ReplicaResult::Extend(result), out);
                }
            }
            // Each role gets one call at a time, so a busy answer means the log still holds an
            // earlier call of ours. The call had no effect: an extend is refused to its
            // client, and an append or a read is sent again on a later tick.
            VirtualResult::Trimmed => self.lose(out),
            VirtualResult::Busy => match self.extend.take() {
                Some((ours, client)) if ours == call => {
                    done(client, ReplicaResult::Refused(Refusal::Unavailable), out);
                }
                other => {
                    self.extend = other;
                    self.busy_retries = self.busy_retries.saturating_add(1);
                    match self.batcher.in_flight.as_mut() {
                        Some(flight) if flight.call == call => flight.refused = true,
                        _ => self.read_refused(),
                    }
                }
            },
        }
    }

    /// The position is trimmed: answer everything waiting, and from now on refuse and call nothing.
    fn lose(&mut self, out: &mut Outbox<ReplicaMsg, ReplicaDest>) {
        self.lost = true;
        self.batcher.queue.clear();
        self.batcher.in_flight = None;
        let waiting = std::mem::take(&mut self.batcher.waiters).into_values();
        let held = std::mem::take(&mut self.held).into_iter().map(|h| h.call);
        for call in waiting.chain(held) {
            done(call, ReplicaResult::Refused(Refusal::Unavailable), out);
        }
    }

    /// The in-flight entry was refused at its bound: its transactions go back to the front of
    /// the queue, in order, and their callers keep waiting. The next tick or submit builds a new
    /// entry. This does not flush, because it can run inside the flush that sent the entry.
    fn requeue(&mut self) {
        if let Some(flight) = self.batcher.in_flight.take() {
            self.past_bound = self.past_bound.saturating_add(1);
            for txn in flight.entry.entry().txns().iter().rev() {
                self.batcher.queue.push_front(txn.clone());
            }
        }
    }

    /// The reading role's call was refused, or its tail check found no end: free the role, and
    /// let reads that were waiting on that tail check ask for a new one.
    fn read_refused(&mut self) {
        for h in self.held.iter_mut().filter(|h| h.gate == Gate::Checking) {
            h.gate = Gate::Tail;
        }
        self.role = ReadRole::Idle;
    }

    /// Starts the next append if none is in flight: as many queued transactions as fit. An
    /// entry the log refused as busy is sent again first, with the bound it was built with.
    fn flush(&mut self, now: Instant, out: &mut Outbox<ReplicaMsg, ReplicaDest>) {
        if self.lost {
            return;
        }
        if let Some(flight) = self.batcher.in_flight.as_mut()
            && flight.refused
        {
            flight.refused = false;
            flight.call = CallId::new(self.next_call);
            let entry = flight.entry.clone();
            self.call_log(VirtualRequest::Append(entry), now, out);
            return;
        }
        if self.batcher.in_flight.is_none() {
            let batch = BatchId::new(self.log.replica(), self.batcher.next_seq);
            let mut txns = Vec::new();
            let mut size = EntrySize::new(batch);
            while txns.len() < MAX_TXNS_PER_ENTRY {
                let Some(next) = self.batcher.queue.front() else {
                    break;
                };
                if !self.batcher.waiters.contains_key(&next.id()) {
                    self.batcher.queue.pop_front();
                    continue;
                }
                let mut grown = size;
                grown.push(next);
                if grown.len() > MAX_ENTRY_BYTES {
                    if txns.is_empty() {
                        if let Some(txn) = self.batcher.queue.pop_front()
                            && let Some(call) = self.batcher.waiters.remove(&txn.id())
                        {
                            done(call, ReplicaResult::Refused(Refusal::TooLarge), out);
                        }
                        continue;
                    }
                    break;
                }
                size = grown;
                txns.extend(self.batcher.queue.pop_front());
            }
            let ids: Vec<TxnId> = txns.iter().map(Txn::id).collect();
            // A transaction with a waiter is not applied here yet, so another replica's copy of
            // it can only be at `applied()` or later, and is remembered below this bound. The
            // bound must not move while the entry is in flight: that copy may be applied by then.
            let before = self.kv.dedup_horizon();
            let built = DataEntry::new(batch, txns)
                .ok()
                .and_then(|entry| EncodedEntry::new(entry, before).ok());
            let Some(entry) = built else {
                // Not reachable while the size is exact; the transactions are answered, not lost.
                for id in ids {
                    if let Some(call) = self.batcher.waiters.remove(&id) {
                        done(call, ReplicaResult::Refused(Refusal::TooLarge), out);
                    }
                }
                return;
            };
            self.batcher.next_seq = self.batcher.next_seq.saturating_add(1);
            self.batcher.in_flight = Some(InFlight {
                ids,
                entry: entry.clone(),
                call: CallId::new(self.next_call),
                refused: false,
            });
            self.call_log(VirtualRequest::Append(entry), now, out);
        }
    }

    fn on_appended(
        &mut self,
        pos: LogPos,
        now: Instant,
        out: &mut Outbox<ReplicaMsg, ReplicaDest>,
    ) {
        let flight = self.batcher.in_flight.take();
        if self.planted_early_commit() {
            let ids = flight.map(|f| f.ids).unwrap_or_default();
            for (idx, id) in ids.iter().enumerate() {
                let version = Version::new(pos, u16::try_from(idx).unwrap_or(u16::MAX));
                if let Some(call) = self.batcher.waiters.remove(id) {
                    let outcome = TxnOutcome::Committed {
                        version,
                        counters: Vec::new(),
                    };
                    done(call, ReplicaResult::Txn(outcome), out);
                }
            }
        } else if let Some(flight) = flight
            && self.apply_own(pos, flight.entry.entry(), out)
        {
            // Every entry below this one is applied, so the state is right without a read.
            // Other replicas' entries are found by the tick's read, or by the read that the
            // next append makes when it lands above an entry that is not applied here.
            self.serve(out);
            self.flush(now, out);
            self.drive(false, now, out);
            return;
        }
        self.flush(now, out);
        self.drive(true, now, out);
    }

    /// Applies the entry this replica just appended at `pos`, and answers its transactions, if
    /// every earlier position is applied. The entry is the one that was encoded and written, so
    /// the state and the answers are what reading the slot back would give.
    fn apply_own(
        &mut self,
        pos: LogPos,
        entry: &DataEntry,
        out: &mut Outbox<ReplicaMsg, ReplicaDest>,
    ) -> bool {
        let Ok(outcomes) = self.kv.apply_entry(pos, entry) else {
            return false;
        };
        for (txn, outcome) in entry.txns().iter().zip(outcomes) {
            if let Some(call) = self.batcher.waiters.remove(&txn.id()) {
                done(call, ReplicaResult::Txn(outcome), out);
            }
        }
        true
    }

    /// Starts the log's reading role on something useful if it is idle. `poll` asks for a
    /// read of the log from the applied position; otherwise only a pending tail check starts.
    fn drive(&mut self, poll: bool, now: Instant, out: &mut Outbox<ReplicaMsg, ReplicaDest>) {
        if self.lost || self.role != ReadRole::Idle {
            return;
        }
        if poll {
            self.role = ReadRole::Applying;
            let limit = ListLimit::new(NonZeroU32::MIN.saturating_add(READ_PAGE.saturating_sub(1)));
            let from = self.kv.applied();
            self.call_log(VirtualRequest::ReadNext { from, limit }, now, out);
        } else if self.held.iter().any(|h| h.gate == Gate::Tail) {
            self.role = ReadRole::CheckingTail;
            for h in self.held.iter_mut().filter(|h| h.gate == Gate::Tail) {
                h.gate = Gate::Checking;
            }
            self.call_log(VirtualRequest::CheckTail, now, out);
        }
    }

    fn on_read(
        &mut self,
        read: VirtualRead,
        now: Instant,
        out: &mut Outbox<ReplicaMsg, ReplicaDest>,
    ) {
        self.role = ReadRole::Idle;
        if read == VirtualRead::Trimmed {
            return self.lose(out);
        }
        let VirtualRead::Entries(entries) = read else {
            // The log is refreshing its chain; the next read starts from the applied position,
            // which is where the next segment begins.
            return self.drive(true, now, out);
        };
        let mut more = false;
        for (pos, entry) in entries {
            // An entry already applied, such as this replica's own that was applied when it
            // was appended, is skipped.
            if pos < self.kv.applied() {
                continue;
            }
            // An entry past the next one means the read and the state disagree; stop and
            // read again from the applied position.
            let Ok(outcomes) = self.kv.apply_entry(pos, &entry) else {
                break;
            };
            more = true;
            for (txn, outcome) in entry.txns().iter().zip(outcomes) {
                if let Some(call) = self.batcher.waiters.remove(&txn.id()) {
                    done(call, ReplicaResult::Txn(outcome), out);
                }
            }
        }
        self.serve(out);
        // A waiting tail check goes first, so a run of polls that keep finding entries cannot
        // keep it from starting. `on_tail` polls again if the check shows the replica behind.
        self.drive(false, now, out);
        self.drive(more, now, out);
    }

    fn on_tail(&mut self, tail: LogPos, now: Instant, out: &mut Outbox<ReplicaMsg, ReplicaDest>) {
        self.role = ReadRole::Idle;
        for h in self.held.iter_mut().filter(|h| h.gate == Gate::Checking) {
            h.gate = Gate::Applied(tail);
        }
        self.serve(out);
        self.drive(self.kv.applied() < tail, now, out);
        self.drive(false, now, out);
    }

    fn answer(&self, h: &HeldRead) -> ReplicaResult {
        let at = self.kv.applied();
        if h.capture {
            return ReplicaResult::Captured(self.kv.clone());
        }
        if let Some(scan) = &h.scan {
            let (items, cursor) = self.kv.scan(scan);
            return ReplicaResult::Scanned { at, items, cursor };
        }
        let mut found = h.keys.iter().map(|k| self.kv.get(k).cloned());
        match (h.single, found.next()) {
            (true, Some(found)) => ReplicaResult::Got { at, found },
            _ => ReplicaResult::GotMany {
                at,
                found: h.keys.iter().map(|k| self.kv.get(k).cloned()).collect(),
            },
        }
    }

    /// Answers the held reads whose position has been applied.
    fn serve(&mut self, out: &mut Outbox<ReplicaMsg, ReplicaDest>) {
        let applied = self.kv.applied();
        let (ready, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held)
            .into_iter()
            .partition(|h| matches!(h.gate, Gate::Applied(at) if applied >= at));
        self.held = rest.into();
        for h in ready {
            done(h.call, self.answer(&h), out);
        }
    }

    fn submit(
        &mut self,
        call: CallId,
        txn: Txn,
        now: Instant,
        out: &mut Outbox<ReplicaMsg, ReplicaDest>,
    ) {
        let id = txn.id();
        if let Some(outcome) = self.kv.outcome(&id) {
            return done(call, ReplicaResult::Txn(outcome), out);
        }
        if let Some(waiting) = self.batcher.waiters.get_mut(&id) {
            *waiting = call;
        } else if self.batcher.queue.len() >= MAX_QUEUED_TXNS {
            done(call, ReplicaResult::Refused(Refusal::Unavailable), out);
        } else {
            self.batcher.waiters.insert(id, call);
            self.batcher.queue.push_back(txn);
            self.flush(now, out);
        }
    }

    fn read(
        &mut self,
        call: CallId,
        keys: Vec<Key>,
        single: bool,
        consistency: ReadConsistency,
        now: Instant,
        out: &mut Outbox<ReplicaMsg, ReplicaDest>,
    ) {
        let gate = self.gate(consistency);
        let held = HeldRead {
            call,
            keys,
            single,
            capture: false,
            scan: None,
            gate,
            expires: Instant::new(now.get().saturating_add(READ_WAIT_NANOS)),
        };
        self.hold(held, now, out);
    }

    /// What a read of this consistency waits for.
    fn gate(&self, consistency: ReadConsistency) -> Gate {
        let applied = self.kv.applied();
        match consistency {
            ReadConsistency::Stale => Gate::Applied(applied),
            ReadConsistency::Linearizable if self.planted_skip_tail_check() => {
                Gate::Applied(applied)
            }
            ReadConsistency::Linearizable => Gate::Tail,
            ReadConsistency::AtLeast(pos) => {
                let above = if self.planted_at_least_off_by_one() {
                    pos
                } else {
                    LogPos::new(pos.get().saturating_add(1))
                };
                Gate::Applied(above)
            }
        }
    }

    /// Answers `held` at once if its gate is open, else keeps it until it opens.
    fn hold(&mut self, held: HeldRead, now: Instant, out: &mut Outbox<ReplicaMsg, ReplicaDest>) {
        let (call, gate, applied) = (held.call, held.gate, self.kv.applied());
        if matches!(gate, Gate::Applied(at) if applied >= at) {
            return done(call, self.answer(&held), out);
        }
        if self.held.len() >= MAX_WAITING_READS {
            return done(call, ReplicaResult::Refused(Refusal::Unavailable), out);
        }
        self.held.push_back(held);
        self.drive(false, now, out);
    }
}

#[cfg(feature = "planted-bugs")]
impl Replica {
    fn planted_early_commit(&self) -> bool {
        self.bug == Some(ReplicaBug::EarlyCommit)
    }
    fn planted_skip_tail_check(&self) -> bool {
        self.bug == Some(ReplicaBug::SkipTailCheck)
    }
    fn planted_at_least_off_by_one(&self) -> bool {
        self.bug == Some(ReplicaBug::AtLeastOffByOne)
    }
}

#[cfg(not(feature = "planted-bugs"))]
#[allow(clippy::unused_self)]
impl Replica {
    const fn planted_early_commit(&self) -> bool {
        false
    }
    const fn planted_skip_tail_check(&self) -> bool {
        false
    }
    const fn planted_at_least_off_by_one(&self) -> bool {
        false
    }
}

impl StateMachine for Replica {
    type Msg = ReplicaMsg;
    type Addr = ReplicaDest;

    fn receive(&mut self, msg: ReplicaMsg, now: Instant) -> Outbox<ReplicaMsg, ReplicaDest> {
        let mut out = Vec::new();
        match msg {
            ReplicaMsg::Call { call, .. } if self.lost => {
                let refused = ReplicaResult::Refused(Refusal::Unavailable);
                done(call, refused, &mut out);
            }
            ReplicaMsg::Call { call, .. } if self.is_pending(call) => {
                self.ignored_calls = self.ignored_calls.saturating_add(1);
            }
            ReplicaMsg::Call { call, req } => match req {
                ReplicaRequest::Submit(txn) => self.submit(call, txn, now, &mut out),
                ReplicaRequest::Get { key, consistency } => {
                    self.read(call, vec![key], true, consistency, now, &mut out);
                }
                ReplicaRequest::TransactGet { keys, consistency } => {
                    self.read(call, keys.0, false, consistency, now, &mut out);
                }
                ReplicaRequest::Scan { scan, consistency } => {
                    let held = HeldRead {
                        call,
                        keys: Vec::new(),
                        single: false,
                        capture: false,
                        scan: Some(scan),
                        gate: self.gate(consistency),
                        expires: Instant::new(now.get().saturating_add(READ_WAIT_NANOS)),
                    };
                    self.hold(held, now, &mut out);
                }
                ReplicaRequest::Capture { at_least } => {
                    let held = HeldRead {
                        call,
                        keys: Vec::new(),
                        single: false,
                        capture: true,
                        scan: None,
                        gate: Gate::Applied(at_least),
                        expires: Instant::new(now.get().saturating_add(READ_WAIT_NANOS)),
                    };
                    self.hold(held, now, &mut out);
                }
                ReplicaRequest::Extend { after, new } => {
                    if self.extend.is_some() {
                        let refused = ReplicaResult::Refused(Refusal::Unavailable);
                        done(call, refused, &mut out);
                    } else {
                        let ours = self.next_call;
                        self.extend = Some((CallId::new(ours), call));
                        self.call_log(VirtualRequest::Extend { after, new }, now, &mut out);
                    }
                }
            },
            ReplicaMsg::Log(
                inner @ (VirtualMsg::FromMeta { .. } | VirtualMsg::FromLoglet { .. }),
            ) => {
                let sent = self.log.receive(inner, now);
                self.dispatch(sent, now, &mut out);
            }
            ReplicaMsg::Log(_) | ReplicaMsg::Done { .. } => {}
        }
        out
    }

    fn tick(&mut self, now: Instant) -> Outbox<ReplicaMsg, ReplicaDest> {
        let mut out = Vec::new();
        let sent = self.log.tick(now);
        self.dispatch(sent, now, &mut out);
        let (late, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held)
            .into_iter()
            .partition(|h| h.expires <= now);
        self.held = rest.into();
        for h in late {
            done(
                h.call,
                ReplicaResult::Refused(Refusal::Unavailable),
                &mut out,
            );
        }
        self.flush(now, &mut out);
        self.drive(true, now, &mut out);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Op;

    fn txn(id: u64, ops: usize, size: usize) -> Txn {
        let mut raw = [0; 16];
        raw[..8].copy_from_slice(&id.to_le_bytes());
        let ops = (0..ops)
            .map(|k| Op::Put {
                key: Key::try_from(vec![u8::try_from(k).unwrap()]).unwrap(),
                value: Value::try_from(vec![0; size]).unwrap(),
                cond: None,
            })
            .collect();
        Txn::new(TxnId::new(raw), ops).unwrap()
    }

    fn replica() -> Replica {
        Replica::new(VirtualLog::new(ReplicaId::new(1)))
    }

    fn call(r: &mut Replica, n: u64, req: ReplicaRequest, at: u64) -> Vec<ReplicaResult> {
        let msg = ReplicaMsg::Call {
            call: CallId::new(n),
            req,
        };
        let out = r.receive(msg, Instant::new(at));
        out.into_iter()
            .filter_map(|(m, _)| match m {
                ReplicaMsg::Done { result, .. } => Some(result),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn full_queue_is_refused() {
        let mut r = replica();
        let mut refused = 0;
        for n in 0..(MAX_QUEUED_TXNS as u64 + 2) {
            let got = call(&mut r, n, ReplicaRequest::Submit(txn(n, 1, 1)), 0);
            refused += got
                .iter()
                .filter(|g| **g == ReplicaResult::Refused(Refusal::Unavailable))
                .count();
        }
        assert_eq!((refused, r.queued()), (1, MAX_QUEUED_TXNS));
    }

    #[test]
    fn retry_takes_over_the_reply() {
        let mut r = replica();
        assert!(call(&mut r, 1, ReplicaRequest::Submit(txn(7, 1, 1)), 0).is_empty());
        assert!(call(&mut r, 2, ReplicaRequest::Submit(txn(7, 1, 1)), 0).is_empty());
        let id = txn(7, 1, 1).id();
        assert_eq!(r.batcher.waiters.get(&id), Some(&CallId::new(2)));
        assert_eq!((r.pending_txns(), r.queued()), (1, 0));
    }

    #[test]
    fn oversized_transaction_is_refused() {
        let mut r = replica();
        let got = call(&mut r, 1, ReplicaRequest::Submit(txn(1, 6, 64 * 1024)), 0);
        assert_eq!(got, vec![ReplicaResult::Refused(Refusal::TooLarge)]);
        assert_eq!(r.pending_txns(), 0);
    }

    /// What the one-transaction-at-a-time loop built for a queue: the ids it batched, the
    /// ids it refused as too large, and the encoded entry.
    fn reference_batch(
        batch: BatchId,
        queue: &[Txn],
    ) -> (Vec<TxnId>, Vec<TxnId>, Option<EncodedEntry>) {
        let (mut txns, mut refused, mut built) = (Vec::new(), Vec::new(), None);
        let mut rest = queue.iter();
        while txns.len() < MAX_TXNS_PER_ENTRY {
            let Some(next) = rest.clone().next() else {
                break;
            };
            txns.push(next.clone());
            let before = LogPos::new(crate::DEDUP_WINDOW);
            let encoded = DataEntry::new(batch, txns.clone())
                .ok()
                .and_then(|entry| EncodedEntry::new(entry, before).ok());
            let Some(encoded) = encoded else {
                let rejected = txns.pop();
                if let (true, Some(txn)) = (txns.is_empty(), rejected) {
                    rest.next();
                    refused.push(txn.id());
                    continue;
                }
                break;
            };
            built = Some(encoded);
            rest.next();
        }
        (txns.iter().map(Txn::id).collect(), refused, built)
    }

    /// Queues the transactions as if submitted while an append is in flight, then flushes.
    fn flush_queue(queue: &[Txn]) -> (Replica, Vec<ReplicaResult>) {
        let mut r = replica();
        for (n, t) in queue.iter().enumerate() {
            r.batcher.waiters.insert(t.id(), CallId::new(n as u64));
            r.batcher.queue.push_back(t.clone());
        }
        let mut out = Vec::new();
        r.flush(Instant::new(0), &mut out);
        let results = out
            .into_iter()
            .filter_map(|(m, _)| match m {
                ReplicaMsg::Done { result, .. } => Some(result),
                _ => None,
            })
            .collect();
        (r, results)
    }

    /// Flushes the queue and requires exactly what the reference loop built.
    fn assert_matches_reference(queue: &[Txn], what: &str) {
        let batch = BatchId::new(ReplicaId::new(1), 0);
        let (ids, refused, entry) = reference_batch(batch, queue);
        let (r, results) = flush_queue(queue);
        let flight = r.batcher.in_flight.as_ref();
        assert_eq!(
            flight.map(|f| f.ids.clone()),
            entry.as_ref().map(|_| ids.clone()),
            "{what}"
        );
        assert_eq!(flight.map(|f| f.entry.clone()), entry, "{what}");
        assert_eq!(results.len(), refused.len(), "{what}");
        assert!(
            results
                .iter()
                .all(|x| *x == ReplicaResult::Refused(Refusal::TooLarge)),
            "{what}"
        );
        let taken = ids.len().saturating_add(refused.len());
        assert_eq!(r.queued(), queue.len().saturating_sub(taken), "{what}");
    }

    #[test]
    fn batch_stops_at_the_byte_cap_like_the_reference() {
        let queue: Vec<Txn> = (0..8).map(|n| txn(n, 1, 64 * 1024)).collect();
        assert_matches_reference(&queue, "eight 64 KiB puts");
        let (mut r, _) = flush_queue(&queue);
        assert_eq!(r.batcher.in_flight.take().map(|f| f.ids.len()), Some(5));
        for size in (0..60_000).step_by(997) {
            let queue: Vec<Txn> = (0..40)
                .map(|n| txn(n, usize::try_from(n % 3).unwrap().saturating_add(1), size))
                .collect();
            assert_matches_reference(&queue, &format!("value size {size}"));
        }
    }

    #[test]
    fn batch_stops_at_the_count_cap_like_the_reference() {
        let queue: Vec<Txn> = (0..300).map(|n| txn(n, 1, 1)).collect();
        assert_matches_reference(&queue, "300 tiny txns");
        let (mut r, _) = flush_queue(&queue);
        assert_eq!(
            r.batcher.in_flight.take().map(|f| f.ids.len()),
            Some(MAX_TXNS_PER_ENTRY)
        );
        assert_eq!(r.batcher.queue.len(), 300 - MAX_TXNS_PER_ENTRY);
    }

    #[test]
    fn batch_matches_the_reference_where_the_count_prefix_widens() {
        // Around 128 transactions the count takes a second byte, which can tip the cap.
        for size in (2_600..2_800).step_by(3) {
            let queue: Vec<Txn> = (0..200).map(|n| txn(n, 1, size)).collect();
            assert_matches_reference(&queue, &format!("value size {size}"));
        }
    }

    #[test]
    fn too_large_txn_is_refused_and_the_next_is_batched() {
        let big = txn(1, 6, 64 * 1024);
        let queue = vec![big.clone(), txn(2, 1, 1), txn(3, 1, 1)];
        assert_matches_reference(&queue, "big first");
        let (mut r, results) = flush_queue(&queue);
        assert_eq!(results, vec![ReplicaResult::Refused(Refusal::TooLarge)]);
        assert_eq!(
            r.batcher.in_flight.take().map(|f| f.ids),
            Some(vec![txn(2, 1, 1).id(), txn(3, 1, 1).id()])
        );
        let queue = vec![txn(2, 1, 1), big, txn(3, 1, 1)];
        assert_matches_reference(&queue, "big in the middle");
        let (mut r, results) = flush_queue(&queue);
        assert!(results.is_empty());
        assert_eq!(
            r.batcher.in_flight.take().map(|f| f.ids),
            Some(vec![txn(2, 1, 1).id()])
        );
        assert_eq!(r.queued(), 2);
    }

    #[test]
    fn answered_txns_in_the_queue_are_skipped() {
        let queue: Vec<Txn> = (0..5).map(|n| txn(n, 1, 1)).collect();
        let mut r = replica();
        for t in &queue {
            r.batcher.queue.push_back(t.clone());
        }
        let kept: Vec<&Txn> = queue
            .iter()
            .enumerate()
            .filter(|(n, _)| [1, 2, 4].contains(n))
            .map(|(_, t)| t)
            .collect();
        for t in &kept {
            r.batcher.waiters.insert(t.id(), CallId::new(0));
        }
        let mut out = Vec::new();
        r.flush(Instant::new(0), &mut out);
        let ids = r.batcher.in_flight.take().map(|f| f.ids);
        assert_eq!(ids, Some(kept.iter().map(|t| t.id()).collect::<Vec<_>>()));
        assert_eq!(r.queued(), 0);
    }

    #[test]
    fn empty_queue_appends_nothing() {
        let (r, results) = flush_queue(&[]);
        assert!(r.batcher.in_flight.is_none() && results.is_empty());
    }

    #[test]
    fn batch_work_grows_linearly_with_the_queue() {
        let queue: Vec<Txn> = (0..200).map(|n| txn(n, 1, 1)).collect();
        crate::entry::reset_sized_txns();
        let (mut r, _) = flush_queue(&queue);
        assert_eq!(r.batcher.in_flight.take().map(|f| f.ids.len()), Some(200));
        // Each transaction is measured once, however many are already in the entry.
        assert_eq!(crate::entry::sized_txns(), 200);
    }

    fn occupy_append_role(r: &mut Replica) {
        let batch = BatchId::new(ReplicaId::new(9), 0);
        let data = DataEntry::new(batch, vec![txn(99, 1, 1)]).unwrap();
        let entry = EncodedEntry::new(data, LogPos::new(u64::MAX)).unwrap();
        let held = VirtualMsg::Call {
            call: CallId::new(1000),
            req: VirtualRequest::Append(entry),
        };
        r.log.receive(held, Instant::new(0));
    }

    fn occupy_read_role(r: &mut Replica) {
        let limit = ListLimit::new(NonZeroU32::MIN);
        let held = VirtualMsg::Call {
            call: CallId::new(1001),
            req: VirtualRequest::ReadNext {
                from: LogPos::new(0),
                limit,
            },
        };
        r.log.receive(held, Instant::new(0));
    }

    #[test]
    fn busy_append_is_sent_again() {
        let mut r = replica();
        occupy_append_role(&mut r);
        assert!(call(&mut r, 1, ReplicaRequest::Submit(txn(7, 1, 1)), 0).is_empty());
        assert_eq!(r.busy_retries(), 1);
        r.tick(Instant::new(1));
        assert_eq!(r.busy_retries(), 2);
        assert_eq!((r.pending_txns(), r.queued()), (1, 0));
    }

    #[test]
    fn busy_read_is_asked_again() {
        let mut r = replica();
        occupy_read_role(&mut r);
        let key = Key::try_from(vec![1]).unwrap();
        let req = ReplicaRequest::Get {
            key,
            consistency: ReadConsistency::Linearizable,
        };
        assert!(call(&mut r, 1, req, 0).is_empty());
        assert_eq!(r.busy_retries(), 1);
        assert_eq!(r.held.front().map(|h| h.gate), Some(Gate::Tail));
        assert_eq!(r.role, ReadRole::Idle);
        r.tick(Instant::new(1));
        assert!(r.busy_retries() > 1);
        assert_eq!(r.waiting_reads(), 1);
    }

    #[test]
    fn duplicate_of_a_waiting_call_is_ignored() {
        let mut r = replica();
        let key = Key::try_from(vec![1]).unwrap();
        let get = ReplicaRequest::Get {
            key,
            consistency: ReadConsistency::AtLeast(LogPos::new(5)),
        };
        let extend = ReplicaRequest::Extend {
            after: LogletId::new(0),
            new: LogletConfig::Dynamo {
                table: crate::TableName::try_from("t".to_string()).unwrap(),
            },
        };
        let calls = [
            (1, ReplicaRequest::Submit(txn(7, 1, 1))),
            (2, get),
            (3, extend),
        ];
        for (n, req) in calls {
            call(&mut r, n, req.clone(), 0);
            let before = (r.pending_txns(), r.waiting_reads(), r.extend);
            let ignored = r.ignored_calls();
            assert!(call(&mut r, n, req, 0).is_empty());
            assert_eq!((r.pending_txns(), r.waiting_reads(), r.extend), before);
            assert_eq!(r.ignored_calls(), ignored + 1);
        }
    }

    #[test]
    fn waiting_read_times_out() {
        let mut r = replica();
        let key = Key::try_from(vec![1]).unwrap();
        let req = ReplicaRequest::Get {
            key,
            consistency: ReadConsistency::AtLeast(LogPos::new(5)),
        };
        assert!(call(&mut r, 1, req, 0).is_empty());
        assert_eq!(r.waiting_reads(), 1);
        let out = r.tick(Instant::new(READ_WAIT_NANOS));
        let refused = ReplicaMsg::Done {
            call: CallId::new(1),
            result: ReplicaResult::Refused(Refusal::Unavailable),
        };
        assert!(out.iter().any(|(m, _)| *m == refused));
        assert_eq!(r.waiting_reads(), 0);
    }

    /// A replica with an in-memory store behind it, whose clock stands still. Requests the replica
    /// sends are served in order unless the caller holds them back, so a test decides which reply
    /// arrives when.
    struct Rig {
        r: Replica,
        slots: BTreeMap<crate::StoreKey, crate::StoreValue>,
        chain: crate::Stored,
        wire: VecDeque<VirtualMsg>,
        held: Vec<VirtualMsg>,
        sent: Vec<crate::StoreRequest>,
        answers: Vec<(CallId, ReplicaResult)>,
        indeterminate_put: bool,
    }

    fn token() -> crate::StoreVersion {
        crate::StoreVersion::try_from(vec![1]).unwrap()
    }

    impl Rig {
        fn new() -> Self {
            let config = LogletConfig::Dynamo {
                table: crate::TableName::try_from("t".to_string()).unwrap(),
            };
            let value = crate::StoreValue::try_from(
                crate::encode_chain(&crate::Chain::genesis(config)).unwrap(),
            )
            .unwrap();
            Self {
                r: replica(),
                slots: BTreeMap::new(),
                chain: crate::Stored::new(crate::chain_key(), value, token()),
                wire: VecDeque::new(),
                held: Vec::new(),
                sent: Vec::new(),
                answers: Vec::new(),
                indeterminate_put: false,
            }
        }

        fn absorb(&mut self, out: Outbox<ReplicaMsg, ReplicaDest>) {
            for (msg, _) in out {
                match msg {
                    ReplicaMsg::Done { call, result } => self.answers.push((call, result)),
                    ReplicaMsg::Log(m) => self.wire.push_back(m),
                    ReplicaMsg::Call { .. } => {}
                }
            }
        }

        fn call(&mut self, n: u64, req: ReplicaRequest) {
            let msg = ReplicaMsg::Call {
                call: CallId::new(n),
                req,
            };
            let out = self.r.receive(msg, Instant::new(0));
            self.absorb(out);
        }

        fn tick(&mut self) {
            let out = self.r.tick(Instant::new(1));
            self.absorb(out);
        }

        fn slot_pos(key: &crate::StoreKey) -> LogPos {
            key.slot().map(|(_, pos)| pos).unwrap()
        }

        /// The store's answer to one request, as the backend would give it.
        fn serve(&mut self, req: &crate::StoreRequest) -> crate::StoreResponse {
            use crate::{Page, PutIfAbsentOutcome, StoreResponse, Stored};
            self.sent.push(req.clone());
            match req {
                crate::StoreRequest::PutIfAbsent { key, value } => {
                    let fail = std::mem::take(&mut self.indeterminate_put);
                    let outcome = if self.slots.contains_key(key) {
                        PutIfAbsentOutcome::AlreadyExists
                    } else {
                        self.slots.insert(key.clone(), value.clone());
                        PutIfAbsentOutcome::Written(token())
                    };
                    if fail {
                        return StoreResponse::PutIfAbsent(Err(crate::WriteError::Indeterminate));
                    }
                    StoreResponse::PutIfAbsent(Ok(outcome))
                }
                crate::StoreRequest::Get { key } => {
                    let found = self
                        .slots
                        .get(key)
                        .map(|v| Stored::new(key.clone(), v.clone(), token()));
                    StoreResponse::Get(Ok(found))
                }
                crate::StoreRequest::ListFrom { from, limit } => {
                    let mut items = Vec::new();
                    let mut at = Some(from.clone());
                    while let Some(key) = at.take() {
                        let Some(value) = self.slots.get(&key) else {
                            break;
                        };
                        if items.len() >= limit.get().get() as usize {
                            break;
                        }
                        items.push(Stored::new(key.clone(), value.clone(), token()));
                        at = key.next_slot();
                    }
                    let exhausted = items.len() < limit.get().get() as usize;
                    StoreResponse::ListFrom(Ok(Page::new(items, exhausted)))
                }
                crate::StoreRequest::PutIfVersion { .. } => {
                    StoreResponse::PutIfVersion(Err(crate::WriteError::Unavailable))
                }
            }
        }

        fn deliver(&mut self, msg: VirtualMsg) {
            let timed = |value| crate::Timed {
                value,
                at: Some(crate::WallTime::new(0)),
            };
            let reply = match msg {
                VirtualMsg::ToMeta { id, .. } => {
                    self.sent.push(crate::chain_get_request());
                    let resp = crate::StoreResponse::Get(Ok(Some(self.chain.clone())));
                    let resp = timed(resp);
                    VirtualMsg::FromMeta { id, resp }
                }
                VirtualMsg::ToLoglet { loglet, id, req } => {
                    let resp = timed(self.serve(&req));
                    VirtualMsg::FromLoglet { loglet, id, resp }
                }
                _ => return,
            };
            let out = self.r.receive(ReplicaMsg::Log(reply), Instant::new(0));
            self.absorb(out);
        }

        /// Serves everything on the wire except what `hold` picks, which is kept back.
        fn settle(&mut self, mut hold: impl FnMut(&crate::StoreRequest) -> bool) {
            while let Some(msg) = self.wire.pop_front() {
                let keep_back = match &msg {
                    VirtualMsg::ToLoglet { req, .. } => hold(req),
                    _ => false,
                };
                if keep_back {
                    self.held.push(msg);
                } else {
                    self.deliver(msg);
                }
            }
        }

        fn run(&mut self) {
            self.settle(|_| false);
        }

        /// Serves the held requests, in the order they were held, then whatever follows.
        fn release(&mut self) {
            for msg in std::mem::take(&mut self.held) {
                self.deliver(msg);
            }
            self.run();
        }

        /// A data entry another replica wrote at `pos`, put straight into the store.
        fn foreign(&mut self, pos: u64, id: u64) {
            let batch = BatchId::new(ReplicaId::new(7), pos);
            let data = DataEntry::new(batch, vec![txn(id, 1, 1)]).unwrap();
            let entry = EncodedEntry::new(data, LogPos::new(u64::MAX)).unwrap();
            let key = crate::StoreKey::for_slot(LogletId::new(1), LogPos::new(pos));
            self.slots.insert(key, entry.bytes().clone());
        }

        fn requests(&self) -> Vec<&'static str> {
            self.sent
                .iter()
                .map(|r| match r {
                    crate::StoreRequest::PutIfAbsent { .. } => "put",
                    crate::StoreRequest::PutIfVersion { .. } => "replace",
                    crate::StoreRequest::Get { key } if *key == crate::chain_key() => "chain",
                    crate::StoreRequest::Get { .. } => "get",
                    crate::StoreRequest::ListFrom { .. } => "list",
                })
                .collect()
        }

        fn answered(&self, n: u64) -> Option<&ReplicaResult> {
            self.answers
                .iter()
                .find(|(c, _)| *c == CallId::new(n))
                .map(|(_, r)| r)
        }

        /// The outcomes a reader gets by replaying the log from the store.
        fn replayed(&self) -> KvState {
            let mut kv = KvState::default();
            for (key, value) in &self.slots {
                if let Ok(crate::EntryV::V1(crate::Entry::Data(entry))) =
                    crate::decode_entry(value.as_bytes())
                {
                    assert_eq!(
                        kv.apply_entry(Self::slot_pos(key), &entry).map(|_| ()),
                        Ok(())
                    );
                }
            }
            kv
        }
    }

    fn key(b: u8) -> Key {
        Key::try_from(vec![b]).unwrap()
    }

    fn put_txn(id: u64, k: u8, cond: Option<crate::Condition>) -> Txn {
        let mut raw = [0; 16];
        raw[..8].copy_from_slice(&id.to_le_bytes());
        let op = Op::Put {
            key: key(k),
            value: Value::try_from(vec![k]).unwrap(),
            cond,
        };
        Txn::new(TxnId::new(raw), vec![op]).unwrap()
    }

    fn committed(pos: u64) -> ReplicaResult {
        ReplicaResult::Txn(TxnOutcome::Committed {
            version: Version::new(LogPos::new(pos), 0),
            counters: vec![],
        })
    }

    #[test]
    fn append_is_answered_without_reading_the_log_back() {
        let mut rig = Rig::new();
        rig.call(1, ReplicaRequest::Submit(put_txn(1, 1, None)));
        rig.run();
        // The loglet's own scan finds where to write; nothing is listed afterwards.
        assert_eq!(rig.requests(), ["chain", "list", "put"]);
        assert_eq!(rig.answered(1), Some(&committed(0)));
        assert_eq!(rig.r.state().applied(), LogPos::new(1));
        // The loglet now knows its tail, so the next append is a single write.
        rig.sent.clear();
        rig.call(2, ReplicaRequest::Submit(put_txn(2, 2, None)));
        rig.run();
        assert_eq!(rig.requests(), ["put"]);
        assert_eq!(rig.answered(2), Some(&committed(1)));
        assert_eq!(rig.r.state(), &rig.replayed());
    }

    #[test]
    fn early_answers_equal_what_reading_back_gives() {
        let mut rig = Rig::new();
        rig.call(1, ReplicaRequest::Submit(put_txn(1, 1, None)));
        rig.run();
        let first = Version::new(LogPos::new(0), 0);
        let wrong = Version::new(LogPos::new(5), 0);
        let check = Txn::new(
            TxnId::new([9; 16]),
            vec![Op::Check {
                key: key(3),
                cond: crate::Condition::Exists,
            }],
        )
        .unwrap();
        rig.call(2, ReplicaRequest::Submit(check));
        rig.run();
        rig.call(
            3,
            ReplicaRequest::Submit(put_txn(3, 1, Some(crate::Condition::VersionEq(wrong)))),
        );
        rig.run();
        rig.call(
            4,
            ReplicaRequest::Submit(put_txn(4, 1, Some(crate::Condition::VersionEq(first)))),
        );
        rig.run();
        assert_eq!(
            rig.answered(2),
            Some(&ReplicaResult::Txn(TxnOutcome::Aborted {
                failed_op: crate::OpIndex::new(0),
                reason: crate::AbortReason::KeyMissing,
            }))
        );
        assert_eq!(
            rig.answered(3),
            Some(&ReplicaResult::Txn(TxnOutcome::Aborted {
                failed_op: crate::OpIndex::new(0),
                reason: crate::AbortReason::VersionMismatch {
                    actual: Some(first)
                },
            }))
        );
        assert_eq!(rig.answered(4), Some(&committed(3)));
        assert_eq!(rig.r.state(), &rig.replayed());
        assert_eq!(rig.r.state().applied(), LogPos::new(4));
    }

    #[test]
    fn held_read_is_served_with_the_answer() {
        let mut rig = Rig::new();
        let get = ReplicaRequest::Get {
            key: key(1),
            consistency: ReadConsistency::AtLeast(LogPos::new(0)),
        };
        rig.call(1, get);
        rig.call(2, ReplicaRequest::Submit(put_txn(1, 1, None)));
        // Everything but the write's reply is served; the read waits for that reply.
        rig.settle(|req| matches!(req, crate::StoreRequest::PutIfAbsent { .. }));
        assert!(rig.answers.is_empty());
        rig.release();
        assert_eq!(rig.answered(2), Some(&committed(0)));
        let found = Some((
            Version::new(LogPos::new(0), 0),
            Value::try_from(vec![1]).unwrap(),
        ));
        assert_eq!(
            rig.answered(1),
            Some(&ReplicaResult::Got {
                at: LogPos::new(1),
                found
            })
        );
        assert_eq!(rig.requests().iter().filter(|r| **r == "list").count(), 1);
    }

    #[test]
    fn answer_waits_for_the_read_when_an_earlier_entry_is_unapplied() {
        let mut rig = Rig::new();
        rig.foreign(0, 50);
        rig.call(1, ReplicaRequest::Submit(put_txn(1, 1, None)));
        // The scan is served; the read of the log that must follow the append is held.
        let mut lists = 0;
        rig.settle(|req| {
            lists += usize::from(matches!(req, crate::StoreRequest::ListFrom { .. }));
            lists > 1
        });
        assert_eq!(rig.r.state().applied(), LogPos::new(0));
        assert!(rig.answers.is_empty());
        rig.release();
        assert_eq!(rig.answered(1), Some(&committed(1)));
        assert_eq!(rig.r.state().applied(), LogPos::new(2));
        assert_eq!(rig.r.state(), &rig.replayed());
    }

    #[test]
    fn a_read_that_returns_the_applied_slot_goes_on_to_later_entries() {
        let mut rig = Rig::new();
        rig.call(1, ReplicaRequest::Submit(put_txn(1, 1, None)));
        // The chain is loaded and the scan served; the write is held.
        rig.settle(|req| matches!(req, crate::StoreRequest::PutIfAbsent { .. }));
        // A read of the log starts from position 0 while the write is out.
        rig.tick();
        let (put, read): (Vec<_>, Vec<_>) = std::mem::take(&mut rig.wire)
            .into_iter()
            .chain(std::mem::take(&mut rig.held))
            .partition(|m| {
                matches!(
                    m,
                    VirtualMsg::ToLoglet {
                        req: crate::StoreRequest::PutIfAbsent { .. },
                        ..
                    }
                )
            });
        assert_eq!((put.len(), read.len()), (1, 1));
        for m in put {
            rig.deliver(m);
        }
        assert_eq!(rig.answered(1), Some(&committed(0)));
        // Another writer lands the next slot before the read is served.
        rig.foreign(1, 60);
        for m in read {
            rig.deliver(m);
        }
        assert_eq!(rig.r.state().applied(), LogPos::new(2));
        assert_eq!(
            rig.r.state().get(&key(1)).map(|(v, _)| *v),
            Some(Version::new(LogPos::new(0), 0))
        );
        assert_eq!(rig.r.state(), &rig.replayed());
    }

    #[test]
    fn one_entry_with_a_commit_and_an_abort_is_answered_together() {
        let mut rig = Rig::new();
        rig.call(1, ReplicaRequest::Submit(put_txn(1, 1, None)));
        // The first write is out, so the next two transactions queue and go as one entry.
        rig.settle(|req| matches!(req, crate::StoreRequest::PutIfAbsent { .. }));
        let missing = put_txn(2, 2, Some(crate::Condition::Exists));
        rig.call(2, ReplicaRequest::Submit(missing));
        rig.call(3, ReplicaRequest::Submit(put_txn(3, 3, None)));
        rig.release();
        assert_eq!(rig.answered(1), Some(&committed(0)));
        assert_eq!(
            rig.answered(2),
            Some(&ReplicaResult::Txn(TxnOutcome::Aborted {
                failed_op: crate::OpIndex::new(0),
                reason: crate::AbortReason::KeyMissing,
            }))
        );
        let third = Version::new(LogPos::new(1), 1);
        assert_eq!(
            rig.answered(3),
            Some(&ReplicaResult::Txn(TxnOutcome::Committed {
                version: third,
                counters: vec![]
            }))
        );
        assert_eq!(rig.r.state().applied(), LogPos::new(2));
        assert_eq!(rig.requests().iter().filter(|r| **r == "list").count(), 1);
        assert_eq!(rig.r.state(), &rig.replayed());
    }

    #[test]
    fn a_read_at_least_the_commit_is_answered_at_once() {
        let mut rig = Rig::new();
        rig.call(1, ReplicaRequest::Submit(put_txn(1, 1, None)));
        rig.run();
        rig.sent.clear();
        let get = |at| ReplicaRequest::Get {
            key: key(1),
            consistency: ReadConsistency::AtLeast(LogPos::new(at)),
        };
        rig.call(2, get(0));
        assert!(matches!(rig.answered(2), Some(ReplicaResult::Got { .. })));
        // One position further has not been written, so that read waits.
        rig.call(3, get(1));
        assert_eq!(rig.answered(3), None);
        assert_eq!(rig.r.waiting_reads(), 1);
        assert!(rig.wire.is_empty() && rig.sent.is_empty());
    }

    #[test]
    fn an_append_without_a_definite_answer_is_not_answered() {
        let mut rig = Rig::new();
        rig.call(1, ReplicaRequest::Submit(put_txn(1, 1, None)));
        rig.indeterminate_put = true;
        // The write's reply is lost; the loglet must read the slot back before it can say. It
        // does so on the next tick, when the replica also polls the log: both reads are held.
        rig.settle(|req| matches!(req, crate::StoreRequest::Get { .. }));
        rig.tick();
        rig.settle(|req| {
            matches!(
                req,
                crate::StoreRequest::Get { .. } | crate::StoreRequest::ListFrom { .. }
            )
        });
        let read_back = |m: &VirtualMsg| {
            matches!(
                m,
                VirtualMsg::ToLoglet {
                    req: crate::StoreRequest::Get { .. },
                    ..
                }
            )
        };
        assert!(rig.held.iter().any(read_back));
        assert!(rig.answers.is_empty());
        assert_eq!(rig.r.state().applied(), LogPos::new(0));
        rig.release();
        assert_eq!(rig.answered(1), Some(&committed(0)));
        assert_eq!(rig.r.state(), &rig.replayed());
    }

    fn other_writers_entry(pos: u64, id: u64) -> (LogPos, DataEntry) {
        let batch = BatchId::new(ReplicaId::new(7), pos);
        let entry = DataEntry::new(batch, vec![put_txn(id, 1, None)]).unwrap();
        (LogPos::new(pos), entry)
    }

    /// Two other entries fill the slots below the bound while the entry waits to be sent again.
    /// A bound taken anew at the resend would let the entry land past the window.
    #[test]
    fn an_entry_sent_again_after_busy_keeps_its_bound() {
        let new_log = || VirtualLog::new(ReplicaId::new(1));
        let mut rig = Rig::new();
        rig.r = Replica::from_state(new_log(), KvState::new(2));
        occupy_append_role(&mut rig.r);
        rig.call(1, ReplicaRequest::Submit(put_txn(1, 1, None)));
        assert_eq!((rig.r.busy_retries(), rig.r.past_bound()), (1, 0));
        for pos in [0, 1] {
            rig.foreign(pos, 50 + pos);
            let (at, entry) = other_writers_entry(pos, 50 + pos);
            assert!(rig.r.kv.apply_entry(at, &entry).is_ok());
        }
        // The log is free again.
        rig.r.log = new_log();
        rig.tick();
        rig.run();
        assert_eq!((rig.slots.len(), rig.r.queued()), (2, 1));
        assert_eq!(rig.r.past_bound(), 1);
        assert_eq!(rig.answered(1), None);
        // The next tick builds a new entry, whose bound counts from the position applied now.
        rig.tick();
        rig.run();
        assert_eq!(rig.answered(1), Some(&committed(2)));
        assert_eq!((rig.slots.len(), rig.r.queued()), (3, 0));
        assert_eq!(rig.r.past_bound(), 1);
    }

    /// The transactions of a refused entry go first in the next one, in their order. One that
    /// another replica's entry has answered meanwhile is left out.
    #[test]
    fn a_refused_entry_goes_back_to_the_front_of_the_queue() {
        let mut rig = Rig::new();
        rig.r = Replica::from_state(VirtualLog::new(ReplicaId::new(1)), KvState::new(1));
        rig.call(1, ReplicaRequest::Submit(put_txn(1, 1, None)));
        rig.settle(|req| matches!(req, crate::StoreRequest::PutIfAbsent { .. }));
        // The first write is out, so the next three transactions go as one entry.
        for n in 2..=4 {
            rig.call(n, ReplicaRequest::Submit(put_txn(n, 1, None)));
        }
        assert_eq!(rig.r.past_bound(), 0);
        let (_, copy) = other_writers_entry(1, 3);
        let copy = EncodedEntry::new(copy, LogPos::new(u64::MAX)).unwrap();
        let key = crate::StoreKey::for_slot(LogletId::new(1), LogPos::new(1));
        rig.slots.insert(key, copy.bytes().clone());
        rig.release();
        assert_eq!((rig.r.queued(), rig.r.pending_txns()), (3, 3));
        assert_eq!(rig.r.past_bound(), 1);
        rig.call(5, ReplicaRequest::Submit(put_txn(5, 1, None)));
        for _ in 0..3 {
            rig.run();
            rig.tick();
        }
        rig.run();
        assert_eq!(rig.answered(3), Some(&committed(1)));
        let at = |idx| {
            ReplicaResult::Txn(TxnOutcome::Committed {
                version: Version::new(LogPos::new(2), idx),
                counters: vec![],
            })
        };
        for (n, idx) in [(2, 0), (4, 1), (5, 2)] {
            assert_eq!(rig.answered(n), Some(&at(idx)), "call {n}");
        }
    }

    fn linearizable_get() -> ReplicaRequest {
        ReplicaRequest::Get {
            key: key(1),
            consistency: ReadConsistency::Linearizable,
        }
    }

    /// A replica whose read role is busy with a poll, and which holds a linearizable read.
    fn polling_with_a_waiting_read() -> Replica {
        let mut r = replica();
        r.role = ReadRole::Applying;
        assert!(call(&mut r, 1, linearizable_get(), 0).is_empty());
        assert_eq!(r.held.front().map(|h| h.gate), Some(Gate::Tail));
        r
    }

    #[test]
    fn a_waiting_tail_check_starts_when_the_poll_returns() {
        let mut r = polling_with_a_waiting_read();
        let mut out = Vec::new();
        let entries = VirtualRead::Entries(vec![other_writers_entry(0, 5)]);
        r.on_read(entries, Instant::new(0), &mut out);
        assert_eq!(r.role, ReadRole::CheckingTail);
        assert_eq!(r.held.front().map(|h| h.gate), Some(Gate::Checking));
        assert_eq!(r.state().applied(), LogPos::new(1));
    }

    #[test]
    fn a_poll_of_applied_slots_does_not_poll_again() {
        let mut r = replica();
        let mut out = Vec::new();
        let (pos, entry) = other_writers_entry(0, 5);
        assert!(r.kv.apply_entry(pos, &entry).is_ok());
        let calls = r.next_call;
        let again = VirtualRead::Entries(vec![(pos, entry)]);
        r.on_read(again, Instant::new(0), &mut out);
        assert_eq!(r.role, ReadRole::Idle);
        assert_eq!(r.next_call, calls);
        assert_eq!(r.state().applied(), LogPos::new(1));
    }

    #[test]
    fn polling_resumes_after_the_tail_check_when_behind() {
        let mut r = polling_with_a_waiting_read();
        let mut out = Vec::new();
        let entries = VirtualRead::Entries(vec![other_writers_entry(0, 5)]);
        r.on_read(entries, Instant::new(0), &mut out);
        assert_eq!(r.role, ReadRole::CheckingTail);
        let calls = r.next_call;
        r.on_tail(LogPos::new(3), Instant::new(0), &mut out);
        // The replica is behind the tail, so it asks the log for the next entries.
        assert_eq!(r.next_call, calls + 1);
        assert_eq!(r.waiting_reads(), 1);
        let rest = VirtualRead::Entries(vec![other_writers_entry(1, 6), other_writers_entry(2, 7)]);
        r.on_read(rest, Instant::new(0), &mut out);
        assert_eq!(r.state().applied(), LogPos::new(3));
        r.on_tail(LogPos::new(3), Instant::new(0), &mut out);
        assert_eq!(r.waiting_reads(), 0);
    }

    fn capture(at_least: u64) -> ReplicaRequest {
        ReplicaRequest::Capture {
            at_least: LogPos::new(at_least),
        }
    }

    fn at_least_get(pos: u64) -> ReplicaRequest {
        ReplicaRequest::Get {
            key: key(1),
            consistency: ReadConsistency::AtLeast(LogPos::new(pos)),
        }
    }

    #[test]
    fn a_capture_of_a_position_already_applied_is_answered_at_once() {
        let mut rig = Rig::new();
        rig.call(1, ReplicaRequest::Submit(put_txn(7, 1, None)));
        rig.run();
        assert_eq!(rig.answered(1), Some(&committed(0)));
        rig.wire.clear();
        rig.call(2, capture(1));
        let state = rig.r.state().clone();
        assert!(state.applied() >= LogPos::new(1));
        assert_eq!(rig.answered(2), Some(&ReplicaResult::Captured(state)));
        assert!(rig.wire.is_empty());
    }

    #[test]
    fn a_capture_waits_for_its_position_and_carries_the_state_then() {
        let mut rig = Rig::new();
        rig.foreign(0, 5);
        rig.foreign(1, 6);
        rig.call(1, capture(1));
        assert_eq!(rig.answered(1), None);
        assert_eq!(rig.r.waiting_reads(), 1);
        // It does not take the log's read role and sends nothing of its own.
        assert_eq!(rig.r.role, ReadRole::Idle);
        assert!(rig.wire.is_empty());
        rig.tick();
        rig.run();
        // One read applies both entries, so the state is above the position that was asked.
        assert_eq!(rig.r.state().applied(), LogPos::new(2));
        let state = rig.r.state().clone();
        assert_eq!(rig.answered(1), Some(&ReplicaResult::Captured(state)));
        assert_eq!(rig.r.waiting_reads(), 0);
    }

    #[test]
    fn a_capture_that_waits_too_long_is_refused() {
        let mut r = replica();
        assert!(call(&mut r, 1, capture(5), 0).is_empty());
        assert_eq!(r.waiting_reads(), 1);
        let early = r.tick(Instant::new(READ_WAIT_NANOS - 1));
        assert!(
            early
                .iter()
                .all(|(m, _)| !matches!(m, ReplicaMsg::Done { .. }))
        );
        let out = r.tick(Instant::new(READ_WAIT_NANOS));
        let refused = ReplicaMsg::Done {
            call: CallId::new(1),
            result: ReplicaResult::Refused(Refusal::Unavailable),
        };
        assert!(out.iter().any(|(m, _)| *m == refused));
        assert_eq!(r.waiting_reads(), 0);
    }

    #[test]
    fn a_replica_started_from_a_state_reads_the_log_from_that_position() {
        let kv = KvState::restoring(crate::DEDUP_WINDOW, LogPos::new(123));
        let mut rig = Rig::new();
        rig.r = Replica::from_state(VirtualLog::new(ReplicaId::new(1)), kv.clone());
        assert_eq!(rig.r.state(), &kv);
        rig.tick();
        rig.run();
        let first_list = rig.sent.iter().find_map(|r| match r {
            crate::StoreRequest::ListFrom { from, .. } => Some(from.clone()),
            _ => None,
        });
        let from = crate::StoreKey::for_slot(LogletId::new(1), LogPos::new(123));
        assert_eq!(first_list, Some(from));
    }

    #[test]
    fn a_fresh_replica_does_not_need_a_reload() {
        assert!(!replica().needs_reload());
    }

    /// A replica holding an accepted transaction, a held read and a held capture.
    fn busy_replica() -> Replica {
        let mut r = replica();
        call(&mut r, 1, ReplicaRequest::Submit(put_txn(7, 1, None)), 0);
        call(&mut r, 2, at_least_get(5), 0);
        call(&mut r, 3, capture(5), 0);
        assert_eq!((r.pending_txns(), r.waiting_reads()), (1, 2));
        assert!(!r.needs_reload());
        r
    }

    fn unavailable(n: u64) -> ReplicaMsg {
        ReplicaMsg::Done {
            call: CallId::new(n),
            result: ReplicaResult::Refused(Refusal::Unavailable),
        }
    }

    /// After the log reports the position trimmed: everything waiting is refused, new calls are
    /// refused, and the replica makes no more log calls.
    fn assert_reload(mut r: Replica, out: &Outbox<ReplicaMsg, ReplicaDest>) {
        assert!(r.needs_reload());
        for n in 1..=3 {
            assert!(out.iter().any(|(m, _)| *m == unavailable(n)), "call {n}");
        }
        assert_eq!((r.pending_txns(), r.waiting_reads()), (0, 0));
        let new_calls = [
            ReplicaRequest::Submit(put_txn(8, 2, None)),
            linearizable_get(),
            ReplicaRequest::TransactGet {
                keys: ReadKeys::try_from(vec![key(1)]).unwrap(),
                consistency: ReadConsistency::Stale,
            },
            capture(0),
        ];
        for (n, req) in (10..).zip(new_calls) {
            let got = call(&mut r, n, req, 1);
            assert_eq!(got, vec![ReplicaResult::Refused(Refusal::Unavailable)]);
        }
        let calls = r.next_call;
        let out = r.tick(Instant::new(2));
        assert_eq!(r.next_call, calls);
        assert!(
            out.iter()
                .all(|(m, _)| !matches!(m, ReplicaMsg::Log(VirtualMsg::ToLoglet { .. })))
        );
    }

    #[test]
    fn a_trimmed_read_makes_the_replica_need_a_reload() {
        let mut r = busy_replica();
        let mut out = Vec::new();
        r.on_done(
            CallId::new(500),
            VirtualResult::Read(VirtualRead::Trimmed),
            Instant::new(1),
            &mut out,
        );
        assert_reload(r, &out);
    }

    #[test]
    fn a_trimmed_append_makes_the_replica_need_a_reload() {
        let mut r = busy_replica();
        let flight = r.batcher.in_flight.as_ref().map(|f| f.call).unwrap();
        let mut out = Vec::new();
        r.on_done(flight, VirtualResult::Trimmed, Instant::new(1), &mut out);
        assert_reload(r, &out);
    }

    fn scan_all(consistency: ReadConsistency) -> ReplicaRequest {
        let prefix = crate::ScanPrefix::try_from(vec![]).unwrap();
        let limit = crate::ScanLimit::try_from(10).unwrap();
        ReplicaRequest::Scan {
            scan: Scan::new(prefix, None, limit).unwrap(),
            consistency,
        }
    }

    fn scanned(rig: &Rig, n: u64) -> Option<(LogPos, usize)> {
        match rig.answered(n) {
            Some(ReplicaResult::Scanned { at, items, .. }) => Some((*at, items.len())),
            _ => None,
        }
    }

    #[test]
    fn a_stale_scan_reports_the_applied_position() {
        let mut rig = Rig::new();
        rig.call(1, ReplicaRequest::Submit(put_txn(1, 1, None)));
        rig.run();
        rig.call(2, scan_all(ReadConsistency::Stale));
        assert_eq!(scanned(&rig, 2), Some((rig.r.state().applied(), 1)));
        assert_eq!(rig.r.state().applied(), LogPos::new(1));
    }

    #[test]
    fn a_linearizable_or_at_least_scan_sees_a_write_made_elsewhere() {
        let mut rig = Rig::new();
        rig.foreign(0, 5);
        rig.call(1, scan_all(ReadConsistency::Linearizable));
        rig.call(2, scan_all(ReadConsistency::AtLeast(LogPos::new(0))));
        rig.tick();
        rig.run();
        for n in [1, 2] {
            let (at, items) = scanned(&rig, n).unwrap();
            assert!(at >= LogPos::new(1), "call {n}");
            assert_eq!(items, 1, "call {n}");
        }
    }

    #[test]
    fn a_scan_waits_for_its_position_like_a_get() {
        let mut rig = Rig::new();
        rig.call(1, scan_all(ReadConsistency::AtLeast(LogPos::new(3))));
        assert_eq!(rig.answered(1), None);
        assert_eq!(rig.r.waiting_reads(), 1);
    }

    #[test]
    fn a_scan_sends_nothing_a_get_would_not() {
        let mut rig = Rig::new();
        rig.call(1, ReplicaRequest::Submit(put_txn(1, 1, None)));
        rig.run();
        rig.sent.clear();
        rig.call(2, scan_all(ReadConsistency::Stale));
        rig.run();
        assert!(rig.sent.is_empty() && rig.wire.is_empty());
        assert!(rig.answered(2).is_some());
        // A linearizable scan costs what a linearizable get costs.
        rig.call(3, linearizable_get());
        rig.run();
        let get_cost = rig.requests();
        assert!(rig.answered(3).is_some());
        rig.sent.clear();
        rig.call(4, scan_all(ReadConsistency::Linearizable));
        rig.run();
        assert!(rig.answered(4).is_some());
        assert_eq!(rig.requests(), get_cost);
        assert!(!rig.requests().contains(&"put"));
    }
}
