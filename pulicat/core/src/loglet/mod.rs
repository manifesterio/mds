//! The leaderless conditional-append loglet: its keys, messages, results and state machine.
//!
//! One machine, [`CasLoglet`], holds independent roles: a writer that appends one data entry
//! at a time, a reader that answers tail and read requests, and a sealer that closes the
//! loglet. Each role takes one call at a time and has at most one store call in flight; a call
//! that arrives while its role is busy is answered at once with [`LogletResult::Busy`]. The
//! roles share one message type, one address space and one request counter, and they crash and
//! restart together, as a process does.
use crate::{
    DataEntry, EncodedEntry, Entry, EntryV, Instant, ListLimit, LogPos, LogletId, Outbox,
    PutIfAbsentOutcome, ReplicaId, StateMachine, StoreKey, StoreRequest, StoreResponse, Stored,
    decode_entry, seal_marker,
};
use std::num::NonZeroU32;

mod planted;
#[cfg(feature = "planted-bugs")]
pub use planted::Bug;

/// Entries asked for per `ListFrom` page when scanning for the tail.
const PAGE: NonZeroU32 = NonZeroU32::MIN.saturating_add(15);

/// Ticks to wait for a store reply before asking again.
pub const REASK_TICKS: u32 = 20;

/// Where a loglet's entries live in the store: loglet `id`, whose first data position is `start`.
///
/// A data entry at position `p` is stored under `slot_key(p)`. The seal marker is stored under
/// the key of the first position after the data (`end`), in the same key space.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogletLayout {
    id: LogletId,
    start: LogPos,
}

impl LogletLayout {
    pub const fn new(id: LogletId, start: LogPos) -> Self {
        Self { id, start }
    }
    pub const fn id(self) -> LogletId {
        self.id
    }
    /// First position of the loglet; nothing below it belongs here.
    pub const fn start(self) -> LogPos {
        self.start
    }

    /// The key of position `pos` of this loglet; see [`StoreKey::for_slot`].
    pub fn slot_key(self, pos: LogPos) -> StoreKey {
        StoreKey::for_slot(self.id, pos)
    }

    /// The position a key of this loglet encodes, or `None` for a key of another loglet or one
    /// that is not a slot key. A listing can run past this loglet's keys, so readers stop at the
    /// first `None`.
    pub fn pos_of(self, key: &StoreKey) -> Option<LogPos> {
        let (id, pos) = key.slot()?;
        (id == self.id).then_some(pos)
    }
}

newtype!(
    /// Chosen by the caller of a loglet request and echoed in the answer, so the caller can
    /// match answers to requests.
    CallId(u64)
);

/// Matches a store reply to the store call it answers. Every copy of a call that is asked again
/// carries the same id, so the reply to any copy answers it.
///
/// `replica` is the id of the incarnation that issued the call and `seq` counts that
/// incarnation's calls from zero. A restarted machine is built with a new `ReplicaId`, so a
/// reply to a call made before the crash carries a `replica` the new machine does not own, and
/// it is ignored. Uniqueness therefore comes from the driver handing every incarnation a
/// `ReplicaId` no other incarnation ever had, plus the machine's own counter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReqId {
    replica: ReplicaId,
    seq: u64,
}

impl ReqId {
    pub const fn new(replica: ReplicaId, seq: u64) -> Self {
        Self { replica, seq }
    }
    pub const fn replica(self) -> ReplicaId {
        self.replica
    }
    pub const fn seq(self) -> u64 {
        self.seq
    }
}

/// Logical destination of an outgoing message. The loglet does not know real addresses; the
/// world maps these. For `Store`, the world must also remember who sent the request so the
/// reply can come back to the same machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Dest {
    /// The backing store.
    Store,
    /// Whoever issued the request being answered: the machine's embedding replica or client.
    Caller,
}

/// What a caller asks of a loglet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogletRequest {
    /// Write the entry at the first free position after the last data entry, if that is below
    /// the entry's bound. The entry carries its own `BatchId`.
    Append(EncodedEntry),
    /// Close the loglet by writing a seal marker at the first empty position.
    Seal,
    /// Report the first empty position, or the seal position if sealed.
    CheckTail,
    /// Return the data entries that start at `from` with no gap, at most `limit`.
    ReadNext { from: LogPos, limit: ListLimit },
}

/// Answer to [`LogletRequest::Append`]. An append keeps trying until its entry is durable at a
/// position, the loglet is sealed first, or no position below the entry's bound is free.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppendResult {
    /// The entry is durable at this position.
    Appended(LogPos),
    /// The loglet was sealed before the entry was written; `end` is the seal position. The
    /// entry is not in the loglet.
    Sealed { end: LogPos },
    /// Every position below the entry's bound is taken. The entry is not in the log and never
    /// will be.
    PastBound,
}

/// Answer to [`LogletRequest::Seal`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SealResult {
    /// The loglet is sealed at `end`: data fills `start..end` and nothing is ever written at or
    /// above `end` except the marker itself.
    Sealed { end: LogPos },
}

/// Answer to [`LogletRequest::CheckTail`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tail {
    /// Not sealed: `next` is the first position with no entry.
    Open { next: LogPos },
    /// Sealed: `end` is the seal position, and the last data position is below it.
    Sealed { end: LogPos },
}

/// Answer to [`LogletRequest::ReadNext`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadResult {
    /// Consecutive data entries from the requested position, ascending. Empty means the reader
    /// is caught up and the loglet is not sealed there.
    Entries(Vec<(LogPos, DataEntry)>),
    /// The requested position is the seal position: there is nothing more to read.
    Sealed { end: LogPos },
}

/// The answer to one request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogletResult {
    Append(AppendResult),
    Seal(SealResult),
    Tail(Tail),
    Read(ReadResult),
    /// The call's role was already busy with another call; this one was not started. Ask again
    /// after the earlier call is answered.
    Busy,
}

/// Every message a [`CasLoglet`] receives or sends. It is one type because a state machine has
/// one message type; the variants are directional.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogletMsg {
    /// In, from the caller. `call` is chosen by the caller and echoed in the matching `Done`.
    Call { call: CallId, req: LogletRequest },
    /// Out, to [`Dest::Caller`].
    Done { call: CallId, result: LogletResult },
    /// Out, to [`Dest::Store`].
    ToStore { id: ReqId, req: StoreRequest },
    /// In, from the store.
    FromStore { id: ReqId, resp: StoreResponse },
}

/// How often each protocol path ran since the machine was built.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Appends whose first write succeeded.
    pub first_try: u64,
    /// Appends that needed more than three writes.
    pub over_three_writes: u64,
    /// Read-backs that found another batch in the slot.
    pub lost_race: u64,
    /// Read-backs that found this append's own entry.
    pub read_own: u64,
    /// Read-backs that found the slot empty, so the entry was written again.
    pub read_empty: u64,
    /// Seals whose first write succeeded.
    pub seal_first_try: u64,
    /// Seal attempts that found data in the slot and moved to the next position.
    pub seal_moved: u64,
    /// Seal read-backs that found a seal marker, the sealer's own or another's.
    pub seal_read_seal: u64,
    /// Seal read-backs that found the slot empty, so the seal was written again.
    pub seal_read_empty: u64,
    /// Appends answered `Sealed`.
    pub append_sealed: u64,
    /// Tail or read requests answered `Sealed`.
    pub read_sealed: u64,
    /// Scans and tail checks that went on to another page because the page was not exhausted.
    pub paged_on: u64,
    /// Calls asked again because no reply came in time.
    pub reasked: u64,
    /// Store replies ignored because they were not for the outstanding call.
    pub stale_ignored: u64,
}

fn plus(pos: LogPos, n: usize) -> LogPos {
    LogPos::new(
        pos.get()
            .saturating_add(u64::try_from(n).unwrap_or(u64::MAX)),
    )
}

fn bump(n: &mut u64) {
    *n = n.saturating_add(1);
}

/// A store call waiting for its reply.
#[derive(Debug)]
pub(crate) struct Pending {
    pub(crate) id: ReqId,
    /// Ticks since the newest copy was sent.
    waited: u32,
    /// The copies sent that have not failed. A lost copy stays counted, so this can be too high,
    /// and then only the wait of `REASK_TICKS` repeats the call.
    open: u32,
}

impl Pending {
    /// A call whose first copy is about to be sent.
    pub(crate) fn new(id: ReqId) -> Self {
        Self {
            id,
            waited: 0,
            open: 1,
        }
    }

    /// A stand-in until the first call is sent; its id never matches a real one.
    fn unsent(replica: ReplicaId) -> Self {
        Self::new(ReqId::new(replica, u64::MAX))
    }

    /// The reply to one copy was an error. Another copy may still bring the answer, so the call
    /// is asked again on the next tick only when none is open.
    pub(crate) fn failed(&mut self) {
        self.open = self.open.saturating_sub(1);
    }

    /// Counts one tick; true when the call should be asked again, because every copy failed or
    /// the newest was sent `REASK_TICKS` ago. The caller then sends one more copy, or a new call.
    /// `reasked` counts the repeats made while a copy had no reply.
    pub(crate) fn due(&mut self, reasked: &mut u64) -> bool {
        self.waited = self.waited.saturating_add(1);
        if self.open > 0 {
            if self.waited < REASK_TICKS {
                return false;
            }
            bump(reasked);
        }
        (self.waited, self.open) = (0, self.open.saturating_add(1));
        true
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// Listing from `pos` to skip over entries that are already there.
    Scan,
    /// Writing the entry at `pos`.
    Put,
    /// Reading `pos` back to learn what the write did.
    Read,
}

/// What a claim puts in the slot it finds.
#[derive(Debug)]
enum Placing {
    Data(EncodedEntry),
    Seal,
}

/// The writer's and the sealer's shared job: find the first free slot and put one value there.
#[derive(Debug)]
struct Claim {
    call: CallId,
    what: Placing,
    step: Step,
    pos: LogPos,
    writes: u32,
    pending: Pending,
}

#[derive(Debug)]
struct Reading {
    call: CallId,
    from: LogPos,
    /// `Some` for `ReadNext`; `None` for `CheckTail`, which pages until it finds the end.
    limit: Option<ListLimit>,
    pending: Pending,
}

/// The loglet state machine. A fresh value is the whole state after a crash: nothing survives
/// in memory.
#[derive(Debug)]
pub struct CasLoglet {
    layout: LogletLayout,
    replica: ReplicaId,
    next_req: u64,
    /// Every position in `start..floor` is known to hold data.
    floor: LogPos,
    /// The floor is believed to be close to the tail, so a write may start there directly.
    synced: bool,
    writer: Option<Claim>,
    sealer: Option<Claim>,
    reader: Option<Reading>,
    stats: Stats,
    #[cfg(feature = "planted-bugs")]
    bug: Option<Bug>,
}

impl CasLoglet {
    /// `replica` must be unused by every other incarnation, past and present.
    pub fn new(layout: LogletLayout, replica: ReplicaId) -> Self {
        Self {
            layout,
            replica,
            next_req: 0,
            floor: layout.start(),
            synced: false,
            writer: None,
            sealer: None,
            reader: None,
            stats: Stats::default(),
            #[cfg(feature = "planted-bugs")]
            bug: None,
        }
    }
    pub const fn replica(&self) -> ReplicaId {
        self.replica
    }
    pub const fn stats(&self) -> Stats {
        self.stats
    }
    /// The id the next new store call will carry.
    pub const fn next_req(&self) -> ReqId {
        ReqId::new(self.replica, self.next_req)
    }

    /// A store call that is about to be sent. Its id is new: no reply to an earlier call counts.
    fn new_call(&mut self) -> Pending {
        let id = self.next_req();
        self.next_req = self.next_req.saturating_add(1);
        Pending::new(id)
    }

    fn reply(call: CallId, result: LogletResult, out: &mut Outbox<LogletMsg, Dest>) {
        out.push((LogletMsg::Done { call, result }, Dest::Caller));
    }

    /// The data entries that run without a gap from `from` in a listing, and the seal position
    /// if the run ends at a seal marker. The run stops at a gap, a foreign key, or a value that
    /// cannot be decoded.
    fn walk(&self, items: &[Stored], from: LogPos) -> (Vec<(LogPos, DataEntry)>, Option<LogPos>) {
        let (mut found, mut next) = (Vec::new(), from);
        for item in items {
            if self.layout.pos_of(item.key()) != Some(next) {
                break;
            }
            match decode_entry(item.value().as_bytes()) {
                Ok(EntryV::V1(Entry::Data(data))) => {
                    found.push((next, data));
                    next = plus(next, 1);
                }
                Ok(EntryV::V1(Entry::Seal)) => return (found, Some(next)),
                Err(_) => break,
            }
        }
        (found, None)
    }

    /// The store call for one step of a scan, write or read-back at `pos`.
    fn slot_req(&self, step: Step, pos: LogPos, what: &Placing) -> StoreRequest {
        let key = self.layout.slot_key(pos);
        match step {
            Step::Scan => StoreRequest::ListFrom {
                from: key,
                limit: ListLimit::new(PAGE),
            },
            Step::Put => StoreRequest::PutIfAbsent {
                key,
                value: match what {
                    Placing::Data(entry) => entry.bytes().clone(),
                    Placing::Seal => seal_marker(),
                },
            },
            Step::Read => StoreRequest::Get { key },
        }
    }

    fn start_claim(&mut self, call: CallId, what: Placing, out: &mut Outbox<LogletMsg, Dest>) {
        let c = Claim {
            call,
            what,
            step: Step::Scan,
            pos: self.floor,
            writes: 0,
            pending: Pending::unsent(self.replica),
        };
        // A write may start at the floor only when it is close to the tail; otherwise list first.
        let first = if self.synced && matches!(c.what, Placing::Data(_)) {
            Step::Put
        } else {
            Step::Scan
        };
        self.resume(c, first, out);
    }

    /// The first empty position at or after `floor`, found with `Get`s alone: positions
    /// `floor + 1`, `+ 2`, `+ 4`, ... until one is empty, then a binary search between the last
    /// full one and that empty one. A loglet's written positions always form a prefix, so this
    /// needs about 2·log2(n) reads where the forward scan reads every position.
    #[allow(dead_code, clippy::unused_self)]
    fn gallop_to_tail(&mut self, call: CallId, floor: LogPos, out: &mut Outbox<LogletMsg, Dest>) {
        let _ = (call, floor, out);
        unimplemented!(
            "finding a loglet's tail by a galloping search over get instead of a linear scan"
        )
    }

    /// Keeps the claim in the slot of its role: data in the writer's, a seal in the sealer's.
    fn park(&mut self, c: Claim) {
        match c.what {
            Placing::Data(_) => self.writer = Some(c),
            Placing::Seal => self.sealer = Some(c),
        }
    }

    /// Moves the claim on to `step`, with a new store call. A data claim at or past its entry's
    /// bound ends instead: every slot below holds another value by then, so its entry is in none
    /// of them and no late write can add it.
    fn resume(&mut self, mut c: Claim, step: Step, out: &mut Outbox<LogletMsg, Dest>) {
        if let Placing::Data(own) = &c.what
            && step != Step::Read
            && c.pos >= own.before()
        {
            let result = LogletResult::Append(AppendResult::PastBound);
            return Self::reply(c.call, result, out);
        }
        c.step = step;
        if step == Step::Put {
            c.writes = c.writes.saturating_add(1);
        }
        c.pending = self.new_call();
        self.send(c, out);
    }

    /// Sends the claim's store call, or one more copy of it, and keeps the claim as its role's
    /// current one.
    fn send(&mut self, c: Claim, out: &mut Outbox<LogletMsg, Dest>) {
        let (id, req) = (c.pending.id, self.slot_req(c.step, c.pos, &c.what));
        out.push((LogletMsg::ToStore { id, req }, Dest::Store));
        self.park(c);
    }

    /// Sends the reader's store call, or one more copy of it.
    fn send_read(&mut self, r: Reading, out: &mut Outbox<LogletMsg, Dest>) {
        let (id, from) = (r.pending.id, self.layout.slot_key(r.from));
        let limit = r.limit.unwrap_or(ListLimit::new(PAGE));
        let req = StoreRequest::ListFrom { from, limit };
        out.push((LogletMsg::ToStore { id, req }, Dest::Store));
        self.reader = Some(r);
    }

    fn on_reply(&mut self, id: ReqId, resp: StoreResponse, out: &mut Outbox<LogletMsg, Dest>) {
        // Only the reply to the call currently outstanding counts; anything else is dropped.
        let any = self.takes_any_reply();
        let hit = |p: &Pending| p.id == id || any;
        if self.writer.as_ref().is_some_and(|c| hit(&c.pending)) {
            if let Some(c) = self.writer.take() {
                self.on_claim(c, resp, out);
            }
        } else if self.sealer.as_ref().is_some_and(|c| hit(&c.pending)) {
            if let Some(c) = self.sealer.take() {
                self.on_claim(c, resp, out);
            }
        } else if self.reader.as_ref().is_some_and(|r| hit(&r.pending)) {
            if let Some(r) = self.reader.take() {
                self.on_reader(r, resp, out);
            }
        } else {
            bump(&mut self.stats.stale_ignored);
        }
    }

    /// Answers the claim's call. `at` is where the value is stored, or, when `sealed`, where
    /// the seal is.
    fn finish(&mut self, c: &Claim, at: LogPos, sealed: bool, out: &mut Outbox<LogletMsg, Dest>) {
        let result = match (&c.what, sealed) {
            (Placing::Data(_), false) => {
                self.floor = self.floor.max(plus(at, 1));
                self.synced = true;
                LogletResult::Append(AppendResult::Appended(at))
            }
            (Placing::Data(_), true) => {
                bump(&mut self.stats.append_sealed);
                LogletResult::Append(AppendResult::Sealed { end: at })
            }
            (Placing::Seal, _) => LogletResult::Seal(SealResult::Sealed { end: at }),
        };
        if c.writes > 3 && matches!(c.what, Placing::Data(_)) {
            bump(&mut self.stats.over_three_writes);
        }
        Self::reply(c.call, result, out);
    }

    fn on_claim(&mut self, mut c: Claim, resp: StoreResponse, out: &mut Outbox<LogletMsg, Dest>) {
        let is_seal = matches!(c.what, Placing::Seal);
        match (c.step, resp) {
            (Step::Scan, StoreResponse::ListFrom(Ok(page))) => {
                let (found, seal) = self.walk(page.items(), c.pos);
                c.pos = plus(c.pos, found.len());
                self.floor = self.floor.max(c.pos);
                match seal {
                    // A seal already stands at the end of the data.
                    Some(end) => self.finish(&c, end, true, out),
                    None if self.more_pages(&page, found.len()) => {
                        bump(&mut self.stats.paged_on);
                        self.resume(c, Step::Scan, out);
                    }
                    None => {
                        // The run of data ends just below `c.pos`, so the write may go there.
                        self.synced = true;
                        if is_seal {
                            c.pos = plus(c.pos, self.seal_skip());
                        }
                        self.resume(c, Step::Put, out);
                    }
                }
            }
            (Step::Put, StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(_)))) => {
                if c.writes == 1 {
                    bump(if is_seal {
                        &mut self.stats.seal_first_try
                    } else {
                        &mut self.stats.first_try
                    });
                }
                self.finish(&c, c.pos, false, out);
            }
            (Step::Put, StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::AlreadyExists)))
                if is_seal && self.exists_is_sealed() =>
            {
                self.finish(&c, c.pos, true, out);
            }
            (Step::Put, StoreResponse::PutIfAbsent(outcome)) => {
                if self.skips_readback(&outcome) {
                    c.pos = plus(c.pos, 1);
                    self.resume(c, Step::Put, out);
                } else if outcome.is_err() {
                    // A failed write is read back on the next tick, so a store that throttles
                    // or fails is not asked again at once.
                    c.pending.failed();
                    self.park(c);
                } else {
                    // Any outcome other than `Written` is settled by reading the slot back.
                    self.resume(c, Step::Read, out);
                }
            }
            (Step::Read, StoreResponse::Get(Ok(Some(stored)))) => {
                match (decode_entry(stored.value().as_bytes()), &c.what) {
                    (Ok(EntryV::V1(Entry::Data(data))), Placing::Data(own))
                        if data.batch() == own.batch() =>
                    {
                        bump(&mut self.stats.read_own);
                        self.finish(&c, c.pos, false, out);
                    }
                    (Ok(EntryV::V1(Entry::Seal)), Placing::Seal) => {
                        bump(&mut self.stats.seal_read_seal);
                        self.finish(&c, c.pos, true, out);
                    }
                    (Ok(EntryV::V1(Entry::Seal)), Placing::Data(_)) if !self.seal_is_data() => {
                        self.finish(&c, c.pos, true, out);
                    }
                    (Ok(EntryV::V1(Entry::Data(_) | Entry::Seal)) | Err(_), _) => {
                        // Someone else's data holds the slot, so everything up to it is data: list on from the next one.
                        bump(if is_seal {
                            &mut self.stats.seal_moved
                        } else {
                            &mut self.stats.lost_race
                        });
                        c.pos = plus(c.pos, 1);
                        self.floor = self.floor.max(c.pos);
                        self.synced = false;
                        self.resume(c, Step::Scan, out);
                    }
                }
            }
            (Step::Read, StoreResponse::Get(Ok(None))) => {
                if self.empty_is_lost_race() {
                    c.pos = plus(c.pos, 1);
                } else {
                    bump(if is_seal {
                        &mut self.stats.seal_read_empty
                    } else {
                        &mut self.stats.read_empty
                    });
                }
                // An empty slot is not a failure: the same bytes go to the same slot again.
                self.resume(c, Step::Put, out);
            }
            (_, resp) => {
                // Anything but a failed read is not for this step.
                if let StoreResponse::ListFrom(Err(_)) | StoreResponse::Get(Err(_)) = resp {
                    c.pending.failed();
                }
                self.park(c);
            }
        }
    }

    fn on_reader(
        &mut self,
        mut r: Reading,
        resp: StoreResponse,
        out: &mut Outbox<LogletMsg, Dest>,
    ) {
        let StoreResponse::ListFrom(Ok(page)) = resp else {
            if let StoreResponse::ListFrom(Err(_)) = resp {
                r.pending.failed();
            }
            self.reader = Some(r);
            return;
        };
        let (found, seal) = self.walk(page.items(), r.from);
        if r.limit.is_some() {
            // Only the run of data that starts at `from` is returned.
            let result = match seal {
                Some(end) if found.is_empty() => {
                    bump(&mut self.stats.read_sealed);
                    ReadResult::Sealed { end }
                }
                _ => ReadResult::Entries(found),
            };
            Self::reply(r.call, LogletResult::Read(result), out);
            return;
        }
        r.from = plus(r.from, found.len());
        self.floor = self.floor.max(r.from);
        match seal {
            Some(end) => {
                bump(&mut self.stats.read_sealed);
                Self::reply(r.call, LogletResult::Tail(Tail::Sealed { end }), out);
            }
            None if self.more_pages(&page, found.len()) => {
                bump(&mut self.stats.paged_on);
                r.pending = self.new_call();
                self.send_read(r, out);
            }
            None => Self::reply(r.call, LogletResult::Tail(Tail::Open { next: r.from }), out),
        }
    }
}

impl StateMachine for CasLoglet {
    type Msg = LogletMsg;
    type Addr = Dest;

    fn receive(&mut self, msg: LogletMsg, _now: Instant) -> Outbox<LogletMsg, Dest> {
        let mut out = Vec::new();
        match msg {
            LogletMsg::Call { call, req } => match req {
                LogletRequest::Append(entry) if self.writer.is_none() => {
                    self.start_claim(call, Placing::Data(entry), &mut out);
                }
                LogletRequest::Seal if self.sealer.is_none() => {
                    self.start_claim(call, Placing::Seal, &mut out);
                }
                LogletRequest::CheckTail | LogletRequest::ReadNext { .. }
                    if self.reader.is_none() =>
                {
                    let (from, limit) = match req {
                        LogletRequest::ReadNext { from, limit } => {
                            (from.max(self.layout.start()), Some(limit))
                        }
                        _ => (self.floor, None),
                    };
                    let pending = self.new_call();
                    let r = Reading {
                        call,
                        from,
                        limit,
                        pending,
                    };
                    self.send_read(r, &mut out);
                }
                LogletRequest::Append(_)
                | LogletRequest::Seal
                | LogletRequest::CheckTail
                | LogletRequest::ReadNext { .. } => {
                    Self::reply(call, LogletResult::Busy, &mut out);
                }
            },
            LogletMsg::FromStore { id, resp } => self.on_reply(id, resp, &mut out),
            LogletMsg::Done { .. } | LogletMsg::ToStore { .. } => {}
        }
        out
    }

    fn tick(&mut self, _now: Instant) -> Outbox<LogletMsg, Dest> {
        let mut out = Vec::new();
        for slot in [self.writer.take(), self.sealer.take()] {
            let Some(mut c) = slot else { continue };
            if c.pending.due(&mut self.stats.reasked) {
                if c.step == Step::Put {
                    // A write with no reply or a failed one is never asked again as a write: its
                    // fate is read back.
                    self.resume(c, Step::Read, &mut out);
                } else {
                    self.send(c, &mut out);
                }
            } else {
                self.park(c);
            }
        }
        if let Some(mut r) = self.reader.take() {
            if r.pending.due(&mut self.stats.reasked) {
                self.send_read(r, &mut out);
            } else {
                self.reader = Some(r);
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encode_entry;

    fn layout() -> LogletLayout {
        LogletLayout::new(LogletId::new(7), LogPos::new(100))
    }

    #[test]
    fn slot_keys_round_trip_and_sort() {
        let l = layout();
        let key = l.slot_key(LogPos::new(42));
        assert_eq!(key.as_bytes(), b"00000000000000000007/00000000000000000042");
        assert_eq!(l.pos_of(&key), Some(LogPos::new(42)));
        assert!(l.slot_key(LogPos::new(9)) < l.slot_key(LogPos::new(10)));
    }

    #[test]
    fn seal_marker_is_the_encoded_seal() {
        let encoded = encode_entry(&EntryV::V1(Entry::Seal)).unwrap();
        assert_eq!(seal_marker().as_bytes(), encoded.as_slice());
    }

    /// An entry of replica `by` that may be stored only below `before`.
    fn entry(by: u128, before: u64) -> EncodedEntry {
        let op = crate::Op::Put {
            key: crate::Key::try_from(b"k".to_vec()).unwrap(),
            value: crate::Value::try_from(b"v".to_vec()).unwrap(),
            cond: None,
        };
        let txn = crate::Txn::new(crate::TxnId::new([1; 16]), vec![op]).unwrap();
        let batch = crate::BatchId::new(ReplicaId::new(by), 0);
        let data = DataEntry::new(batch, vec![txn]).unwrap();
        EncodedEntry::new(data, LogPos::new(before)).unwrap()
    }

    /// A loglet whose writer or sealer, after listing an empty loglet, has just sent its first
    /// write; with that write's id and key.
    fn at_first_write(req: LogletRequest) -> (CasLoglet, ReqId, StoreKey) {
        let mut l = CasLoglet::new(layout(), ReplicaId::new(1));
        let call = LogletMsg::Call {
            call: CallId::new(1),
            req,
        };
        let out = l.receive(call, Instant::new(0));
        let [(LogletMsg::ToStore { id, .. }, Dest::Store)] = out.as_slice() else {
            unreachable!("{out:?}");
        };
        let resp = StoreResponse::ListFrom(Ok(crate::Page::new(Vec::new(), true)));
        let out = l.receive(LogletMsg::FromStore { id: *id, resp }, Instant::new(0));
        let [(LogletMsg::ToStore { id, req }, Dest::Store)] = out.as_slice() else {
            unreachable!("{out:?}");
        };
        let StoreRequest::PutIfAbsent { key, .. } = req else {
            unreachable!("{req:?}");
        };
        (l, *id, key.clone())
    }

    fn is_get_of(out: &Outbox<LogletMsg, Dest>, key: &StoreKey) -> bool {
        matches!(
            out.as_slice(),
            [(LogletMsg::ToStore { req: StoreRequest::Get { key: read }, .. }, Dest::Store)]
                if read == key
        )
    }

    #[test]
    fn a_failed_write_is_read_back_on_the_next_tick() {
        use crate::WriteError::{Indeterminate, Throttled, Unavailable};
        for req in [
            LogletRequest::Append(entry(1, u64::MAX)),
            LogletRequest::Seal,
        ] {
            for error in [Throttled, Unavailable, Indeterminate] {
                let (mut l, id, key) = at_first_write(req.clone());
                let resp = StoreResponse::PutIfAbsent(Err(error));
                let out = l.receive(LogletMsg::FromStore { id, resp }, Instant::new(0));
                assert!(out.is_empty(), "{req:?} {error:?}: {out:?}");
                let out = l.tick(Instant::new(1));
                assert!(is_get_of(&out, &key), "{req:?} {error:?}: {out:?}");
            }
        }
    }

    #[test]
    fn an_occupied_slot_is_read_back_at_once() {
        for req in [
            LogletRequest::Append(entry(1, u64::MAX)),
            LogletRequest::Seal,
        ] {
            let (mut l, id, key) = at_first_write(req.clone());
            let resp = StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::AlreadyExists));
            let out = l.receive(LogletMsg::FromStore { id, resp }, Instant::new(0));
            assert!(is_get_of(&out, &key), "{req:?}: {out:?}");
        }
    }

    /// The store calls that `l` sends in `ticks` ticks without a reply.
    fn unanswered_for(l: &mut CasLoglet, ticks: u32) -> Vec<(ReqId, StoreRequest)> {
        (0..ticks)
            .flat_map(|n| l.tick(Instant::new(n.into())))
            .filter_map(|(msg, _)| match msg {
                LogletMsg::ToStore { id, req } => Some((id, req)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_late_reply_to_the_first_copy_of_a_listing_is_used() {
        for req in [
            LogletRequest::Append(entry(1, u64::MAX)),
            LogletRequest::Seal,
            LogletRequest::CheckTail,
        ] {
            let mut l = CasLoglet::new(layout(), ReplicaId::new(1));
            let call = LogletMsg::Call {
                call: CallId::new(1),
                req: req.clone(),
            };
            let out = l.receive(call, Instant::new(0));
            let [(LogletMsg::ToStore { id, req: first }, Dest::Store)] = out.as_slice() else {
                unreachable!("{out:?}");
            };
            let copies = unanswered_for(&mut l, REASK_TICKS * 3);
            assert_eq!(copies.len(), 3, "{req:?}: {copies:?}");
            assert!(copies.iter().all(|(_, copy)| copy == first), "{copies:?}");
            let resp = StoreResponse::ListFrom(Ok(crate::Page::new(Vec::new(), true)));
            let out = l.receive(LogletMsg::FromStore { id: *id, resp }, Instant::new(0));
            // The append and the seal write next; the tail check is answered.
            assert_eq!(out.len(), 1, "{req:?}: {out:?}");
        }
    }

    /// Every copy of a listing fails, each `delay` ticks after it was sent. In a minute the store
    /// gets no more copies than when the errors never came, and the call goes on once a copy
    /// succeeds.
    #[test]
    fn a_listing_that_fails_slowly_is_sent_once_per_wait() {
        let listing = |id, page| {
            let resp = StoreResponse::ListFrom(page);
            LogletMsg::FromStore { id, resp }
        };
        for req in [
            LogletRequest::Append(entry(1, u64::MAX)),
            LogletRequest::Seal,
            LogletRequest::CheckTail,
        ] {
            for delay in [REASK_TICKS, REASK_TICKS * 2, REASK_TICKS * 5] {
                let mut l = CasLoglet::new(layout(), ReplicaId::new(1));
                let call = LogletMsg::Call {
                    call: CallId::new(1),
                    req: req.clone(),
                };
                let out = l.receive(call, Instant::new(0));
                let [(LogletMsg::ToStore { id, .. }, Dest::Store)] = out.as_slice() else {
                    unreachable!("{out:?}");
                };
                // Each copy, with the tick in which its error arrives.
                let mut copies = vec![(delay, *id)];
                for tick in 1..=REASK_TICKS * 60 {
                    let sent = unanswered_for(&mut l, 1);
                    copies.extend(sent.into_iter().map(|(id, _)| (tick + delay, id)));
                    for (_, id) in copies.iter().filter(|(due, _)| *due == tick) {
                        let error = listing(*id, Err(crate::ReadError::Throttled));
                        let out = l.receive(error, Instant::new(0));
                        assert!(out.is_empty(), "{req:?}, {delay} ticks: {out:?}");
                    }
                }
                // The first copy and one after each wait.
                let count = copies.len();
                assert!(count <= 61, "{req:?}, {delay} ticks: {count} copies");
                let (_, last) = copies.pop().unwrap();
                let page = crate::Page::new(Vec::new(), true);
                let out = l.receive(listing(last, Ok(page)), Instant::new(0));
                // The append and the seal write next; the tail check is answered.
                assert_eq!(out.len(), 1, "{req:?}, {delay} ticks: {out:?}");
            }
        }
    }

    /// The entry is stored, but every reply is late. Only a read-back may settle the write, and
    /// the reply to its first copy does.
    #[test]
    fn a_late_reply_to_the_first_read_back_settles_the_write() {
        let (mut l, write, key) = at_first_write(LogletRequest::Append(entry(1, u64::MAX)));
        let copies = unanswered_for(&mut l, REASK_TICKS * 2);
        let get = StoreRequest::Get { key: key.clone() };
        assert!(copies.iter().all(|(_, req)| *req == get), "{copies:?}");
        let [(read, _), _] = copies.as_slice() else {
            unreachable!("{copies:?}");
        };
        let resp = StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::AlreadyExists));
        let out = l.receive(LogletMsg::FromStore { id: write, resp }, Instant::new(0));
        assert!(out.is_empty(), "{out:?}");
        let version = crate::StoreVersion::try_from(vec![1]).unwrap();
        let own = Stored::new(key, entry(1, u64::MAX).bytes().clone(), version);
        let resp = StoreResponse::Get(Ok(Some(own)));
        let out = l.receive(LogletMsg::FromStore { id: *read, resp }, Instant::new(0));
        let done = LogletMsg::Done {
            call: CallId::new(1),
            result: LogletResult::Append(AppendResult::Appended(LogPos::new(100))),
        };
        assert_eq!(out, vec![(done, Dest::Caller)]);
    }

    /// What another replica has stored at the loglet's first position, 100.
    fn taken() -> Stored {
        let version = crate::StoreVersion::try_from(vec![1]).unwrap();
        let value = entry(2, u64::MAX).bytes().clone();
        Stored::new(layout().slot_key(LogPos::new(100)), value, version)
    }

    fn is_past_bound(out: &Outbox<LogletMsg, Dest>) -> bool {
        let past = LogletResult::Append(AppendResult::PastBound);
        matches!(out.as_slice(), [(LogletMsg::Done { result, .. }, Dest::Caller)] if *result == past)
    }

    #[test]
    fn an_entry_is_written_in_the_last_slot_below_its_bound() {
        let (mut l, id, key) = at_first_write(LogletRequest::Append(entry(1, 101)));
        assert_eq!(key, layout().slot_key(LogPos::new(100)));
        let version = crate::StoreVersion::try_from(vec![1]).unwrap();
        let resp = StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(version)));
        let out = l.receive(LogletMsg::FromStore { id, resp }, Instant::new(0));
        let done = LogletMsg::Done {
            call: CallId::new(1),
            result: LogletResult::Append(AppendResult::Appended(LogPos::new(100))),
        };
        assert_eq!(out, vec![(done, Dest::Caller)]);
    }

    #[test]
    fn an_entry_whose_slots_are_all_taken_is_refused_without_a_write() {
        let mut l = CasLoglet::new(layout(), ReplicaId::new(1));
        let append = |before| LogletMsg::Call {
            call: CallId::new(1),
            req: LogletRequest::Append(entry(1, before)),
        };
        let out = l.receive(append(101), Instant::new(0));
        let [(LogletMsg::ToStore { id, .. }, Dest::Store)] = out.as_slice() else {
            unreachable!("{out:?}");
        };
        let resp = StoreResponse::ListFrom(Ok(crate::Page::new(vec![taken()], true)));
        let out = l.receive(LogletMsg::FromStore { id: *id, resp }, Instant::new(0));
        assert!(is_past_bound(&out), "{out:?}");
        // The loglet now knows that the slot is taken, so it refuses the next one at once. An
        // entry with a higher bound goes to the store.
        let out = l.receive(append(101), Instant::new(0));
        assert!(is_past_bound(&out), "{out:?}");
        let out = l.receive(append(102), Instant::new(0));
        assert!(matches!(out.as_slice(), [(_, Dest::Store)]), "{out:?}");
    }

    #[test]
    fn an_entry_that_loses_the_last_slot_below_its_bound_is_refused() {
        let (mut l, id, key) = at_first_write(LogletRequest::Append(entry(1, 101)));
        let resp = StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::AlreadyExists));
        let out = l.receive(LogletMsg::FromStore { id, resp }, Instant::new(0));
        assert!(is_get_of(&out, &key), "{out:?}");
        let [(LogletMsg::ToStore { id, .. }, Dest::Store)] = out.as_slice() else {
            unreachable!("{out:?}");
        };
        let resp = StoreResponse::Get(Ok(Some(taken())));
        let out = l.receive(LogletMsg::FromStore { id: *id, resp }, Instant::new(0));
        assert!(is_past_bound(&out), "{out:?}");
    }

    #[test]
    fn foreign_keys_are_not_positions() {
        let other = LogletLayout::new(LogletId::new(8), LogPos::new(0));
        assert_eq!(layout().pos_of(&other.slot_key(LogPos::new(1))), None);
        assert_eq!(
            layout().pos_of(&StoreKey::try_from(b"x".to_vec()).unwrap()),
            None
        );
    }
}
