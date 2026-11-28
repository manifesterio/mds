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
    PutIfAbsentOutcome, ReplicaId, StateMachine, StoreKey, StoreRequest, StoreResponse, StoreValue,
    Stored, decode_entry, encode_entry,
};
use std::num::NonZeroU32;

mod planted;
#[cfg(feature = "planted-bugs")]
pub use planted::Bug;

/// Entries fetched per `ListFrom` page when scanning for the tail.
const PAGE: NonZeroU32 = NonZeroU32::MIN.saturating_add(15);
const PAGE_LEN: usize = 16;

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

    /// `<loglet id, 20 digits>/<position, 20 digits>`. Both parts are zero-padded decimal, so
    /// byte order equals numeric order, and different loglets never share a key.
    pub fn slot_key(self, pos: LogPos) -> StoreKey {
        let (id, pos) = (crate::decimal20(self.id.get()), pos.as_key());
        let mut key = [b'/'; 41];
        for (dst, src) in key.iter_mut().zip(id.iter().chain(b"/").chain(pos.iter())) {
            *dst = *src;
        }
        StoreKey::from_array(key)
    }

    /// The position a key of this loglet encodes, or `None` for a key of another loglet or one
    /// that is not a slot key. A listing can run past this loglet's keys, so readers stop at the
    /// first `None`.
    pub fn pos_of(self, key: &StoreKey) -> Option<LogPos> {
        let text = std::str::from_utf8(key.as_bytes()).ok()?;
        let (id, pos) = text.split_once('/')?;
        let fixed = |s: &str| s.len() == 20 && s.bytes().all(|b| b.is_ascii_digit());
        if !fixed(id) || !fixed(pos) || id.parse::<u64>().ok()? != self.id.get() {
            return None;
        }
        pos.parse().ok().map(LogPos::new)
    }
}

newtype!(
    /// Chosen by the caller of a loglet request and echoed in the answer, so the caller can
    /// match answers to requests.
    CallId(u64)
);

/// Matches a store reply to the store call it answers.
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
    /// Write the entry at the first free position after the last data entry. The entry carries
    /// its own `BatchId`.
    Append(EncodedEntry),
    /// Close the loglet by writing a seal marker at the first empty position.
    Seal,
    /// Report the first empty position, or the seal position if sealed.
    CheckTail,
    /// Return the data entries that start at `from` with no gap, at most `limit`.
    ReadNext { from: LogPos, limit: ListLimit },
}

/// Answer to [`LogletRequest::Append`]. An append never reports failure: it keeps trying until
/// its entry is durable at a position, or the loglet is sealed first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppendResult {
    /// The entry is durable at this position.
    Appended(LogPos),
    /// The loglet was sealed before the entry was written; `end` is the seal position. The
    /// entry is not in the loglet.
    Sealed { end: LogPos },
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
struct Pending {
    id: ReqId,
    waited: u32,
    /// The reply was an error: ask again on the next tick without counting a missing reply.
    errored: bool,
}

impl Pending {
    /// A stand-in until the first call is sent; its id never matches a real one.
    fn unsent(replica: ReplicaId) -> Self {
        Self {
            id: ReqId::new(replica, u64::MAX),
            waited: 0,
            errored: false,
        }
    }

    /// Counts one tick; true when the call should be asked again.
    fn due(&mut self) -> bool {
        self.waited = self.waited.saturating_add(1);
        self.errored || self.waited >= REASK_TICKS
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

#[derive(Debug)]
struct Appending {
    call: CallId,
    entry: EncodedEntry,
    step: Step,
    pos: LogPos,
    writes: u32,
    pending: Pending,
}

#[derive(Debug)]
struct Sealing {
    call: CallId,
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
    /// The encoded seal marker; `None` only if it could not be encoded, in which case no seal
    /// can be written.
    seal: Option<StoreValue>,
    writer: Option<Appending>,
    sealer: Option<Sealing>,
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
            seal: encode_entry(&EntryV::V1(Entry::Seal))
                .ok()
                .and_then(|b| StoreValue::try_from(b).ok()),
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
    /// The id the next store call will carry.
    pub const fn next_req(&self) -> ReqId {
        ReqId::new(self.replica, self.next_req)
    }

    fn ask(&mut self, req: StoreRequest, out: &mut Outbox<LogletMsg, Dest>) -> Pending {
        let id = self.next_req();
        self.next_req = self.next_req.saturating_add(1);
        out.push((LogletMsg::ToStore { id, req }, Dest::Store));
        Pending {
            id,
            waited: 0,
            errored: false,
        }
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
    fn slot_req(&self, step: Step, pos: LogPos, value: &StoreValue) -> StoreRequest {
        let key = self.layout.slot_key(pos);
        match step {
            Step::Scan => StoreRequest::ListFrom {
                from: key,
                limit: ListLimit::new(PAGE),
            },
            Step::Put => StoreRequest::PutIfAbsent {
                key,
                value: value.clone(),
            },
            Step::Read => StoreRequest::Get { key },
        }
    }

    fn start_append(
        &mut self,
        call: CallId,
        entry: EncodedEntry,
        out: &mut Outbox<LogletMsg, Dest>,
    ) {
        let a = Appending {
            call,
            entry,
            step: Step::Scan,
            pos: self.floor,
            writes: 0,
            pending: Pending::unsent(self.replica),
        };
        // A write may start at the floor only when it is close to the tail; otherwise list first.
        self.resume(a, if self.synced { Step::Put } else { Step::Scan }, out);
    }

    /// Sends the store call for `step` and keeps the append as the writer's current one.
    fn resume(&mut self, mut a: Appending, step: Step, out: &mut Outbox<LogletMsg, Dest>) {
        a.step = step;
        if step == Step::Put {
            a.writes = a.writes.saturating_add(1);
        }
        a.pending = self.ask(self.slot_req(step, a.pos, a.entry.bytes()), out);
        self.writer = Some(a);
    }

    fn start_seal(&mut self, call: CallId, out: &mut Outbox<LogletMsg, Dest>) {
        let s = Sealing {
            call,
            step: Step::Scan,
            pos: self.floor,
            writes: 0,
            pending: Pending::unsent(self.replica),
        };
        self.resume_seal(s, Step::Scan, out);
    }

    fn resume_seal(&mut self, mut s: Sealing, step: Step, out: &mut Outbox<LogletMsg, Dest>) {
        let Some(value) = self.seal.clone() else {
            return;
        };
        s.step = step;
        if step == Step::Put {
            s.writes = s.writes.saturating_add(1);
        }
        s.pending = self.ask(self.slot_req(step, s.pos, &value), out);
        self.sealer = Some(s);
    }

    fn resume_read(&mut self, mut r: Reading, out: &mut Outbox<LogletMsg, Dest>) {
        let from = self.layout.slot_key(r.from);
        r.pending = self.ask(
            StoreRequest::ListFrom {
                from,
                limit: r.limit.unwrap_or(ListLimit::new(PAGE)),
            },
            out,
        );
        self.reader = Some(r);
    }

    fn on_reply(&mut self, id: ReqId, resp: StoreResponse, out: &mut Outbox<LogletMsg, Dest>) {
        // Only the reply to the call currently outstanding counts; anything else is dropped.
        let any = self.takes_any_reply();
        let hit = |p: &Pending| p.id == id || any;
        if self.writer.as_ref().is_some_and(|a| hit(&a.pending)) {
            if let Some(a) = self.writer.take() {
                self.on_writer(a, resp, out);
            }
        } else if self.sealer.as_ref().is_some_and(|s| hit(&s.pending)) {
            if let Some(s) = self.sealer.take() {
                self.on_sealer(s, resp, out);
            }
        } else if self.reader.as_ref().is_some_and(|r| hit(&r.pending)) {
            if let Some(r) = self.reader.take() {
                self.on_reader(r, resp, out);
            }
        } else {
            bump(&mut self.stats.stale_ignored);
        }
    }

    fn done_append(
        &mut self,
        a: &Appending,
        result: AppendResult,
        out: &mut Outbox<LogletMsg, Dest>,
    ) {
        match result {
            AppendResult::Appended(pos) => {
                self.floor = self.floor.max(plus(pos, 1));
                self.synced = true;
            }
            AppendResult::Sealed { .. } => bump(&mut self.stats.append_sealed),
        }
        if a.writes > 3 {
            bump(&mut self.stats.over_three_writes);
        }
        Self::reply(a.call, LogletResult::Append(result), out);
    }

    fn on_writer(
        &mut self,
        mut a: Appending,
        resp: StoreResponse,
        out: &mut Outbox<LogletMsg, Dest>,
    ) {
        match (a.step, resp) {
            (Step::Scan, StoreResponse::ListFrom(Ok(items))) => {
                let (found, seal) = self.walk(&items, a.pos);
                a.pos = plus(a.pos, found.len());
                self.floor = self.floor.max(a.pos);
                match seal {
                    Some(end) => self.done_append(&a, AppendResult::Sealed { end }, out),
                    None if found.len() >= PAGE_LEN => self.resume(a, Step::Scan, out),
                    None => {
                        // The run of data ends just below `a.pos`, so the write may go there.
                        self.synced = true;
                        self.resume(a, Step::Put, out);
                    }
                }
            }
            (Step::Put, StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(_)))) => {
                if a.writes == 1 {
                    bump(&mut self.stats.first_try);
                }
                self.done_append(&a, AppendResult::Appended(a.pos), out);
            }
            (Step::Put, StoreResponse::PutIfAbsent(outcome)) => {
                if self.skips_readback(&outcome) {
                    a.pos = plus(a.pos, 1);
                    self.resume(a, Step::Put, out);
                } else {
                    // Any outcome other than `Written` is settled by reading the slot back.
                    self.resume(a, Step::Read, out);
                }
            }
            (Step::Read, StoreResponse::Get(Ok(Some(stored)))) => {
                match decode_entry(stored.value().as_bytes()) {
                    Ok(EntryV::V1(Entry::Data(data))) if data.batch() == a.entry.batch() => {
                        bump(&mut self.stats.read_own);
                        self.done_append(&a, AppendResult::Appended(a.pos), out);
                    }
                    Ok(EntryV::V1(Entry::Seal)) if !self.seal_is_data() => {
                        self.done_append(&a, AppendResult::Sealed { end: a.pos }, out);
                    }
                    Ok(EntryV::V1(Entry::Data(_) | Entry::Seal)) | Err(_) => {
                        // Someone else's data holds the slot, so everything up to it is data: list on from the next one.
                        bump(&mut self.stats.lost_race);
                        a.pos = plus(a.pos, 1);
                        self.floor = self.floor.max(a.pos);
                        self.synced = false;
                        self.resume(a, Step::Scan, out);
                    }
                }
            }
            (Step::Read, StoreResponse::Get(Ok(None))) => {
                if self.empty_is_lost_race() {
                    a.pos = plus(a.pos, 1);
                } else {
                    bump(&mut self.stats.read_empty);
                }
                // An empty slot is not a failure: the same bytes go to the same slot again.
                self.resume(a, Step::Put, out);
            }
            (_, resp) => {
                // A failed read is asked again on the next tick; anything else is not for this step.
                a.pending.errored |= matches!(
                    resp,
                    StoreResponse::ListFrom(Err(_)) | StoreResponse::Get(Err(_))
                );
                self.writer = Some(a);
            }
        }
    }

    fn done_seal(s: &Sealing, end: LogPos, out: &mut Outbox<LogletMsg, Dest>) {
        Self::reply(s.call, LogletResult::Seal(SealResult::Sealed { end }), out);
    }

    fn on_sealer(
        &mut self,
        mut s: Sealing,
        resp: StoreResponse,
        out: &mut Outbox<LogletMsg, Dest>,
    ) {
        match (s.step, resp) {
            (Step::Scan, StoreResponse::ListFrom(Ok(items))) => {
                let (found, seal) = self.walk(&items, s.pos);
                s.pos = plus(s.pos, found.len());
                self.floor = self.floor.max(s.pos);
                match seal {
                    // A seal already stands at the end of the data.
                    Some(end) => Self::done_seal(&s, end, out),
                    None if found.len() >= PAGE_LEN => self.resume_seal(s, Step::Scan, out),
                    None => {
                        s.pos = plus(s.pos, self.seal_skip());
                        self.resume_seal(s, Step::Put, out);
                    }
                }
            }
            (Step::Put, StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(_)))) => {
                if s.writes == 1 {
                    bump(&mut self.stats.seal_first_try);
                }
                Self::done_seal(&s, s.pos, out);
            }
            (Step::Put, StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::AlreadyExists)))
                if self.exists_is_sealed() =>
            {
                Self::done_seal(&s, s.pos, out);
            }
            // Any other outcome is settled by reading the slot back.
            (Step::Put, StoreResponse::PutIfAbsent(_)) => self.resume_seal(s, Step::Read, out),
            (Step::Read, StoreResponse::Get(Ok(Some(stored)))) => {
                match decode_entry(stored.value().as_bytes()) {
                    Ok(EntryV::V1(Entry::Seal)) => {
                        bump(&mut self.stats.seal_read_seal);
                        Self::done_seal(&s, s.pos, out);
                    }
                    Ok(EntryV::V1(Entry::Data(_))) | Err(_) => {
                        // Data holds the slot, so the seal goes above it.
                        bump(&mut self.stats.seal_moved);
                        s.pos = plus(s.pos, 1);
                        self.floor = self.floor.max(s.pos);
                        self.resume_seal(s, Step::Scan, out);
                    }
                }
            }
            (Step::Read, StoreResponse::Get(Ok(None))) => {
                bump(&mut self.stats.seal_read_empty);
                self.resume_seal(s, Step::Put, out);
            }
            (_, resp) => {
                s.pending.errored |= matches!(
                    resp,
                    StoreResponse::ListFrom(Err(_)) | StoreResponse::Get(Err(_))
                );
                self.sealer = Some(s);
            }
        }
    }

    fn on_reader(
        &mut self,
        mut r: Reading,
        resp: StoreResponse,
        out: &mut Outbox<LogletMsg, Dest>,
    ) {
        let StoreResponse::ListFrom(Ok(items)) = resp else {
            r.pending.errored = matches!(resp, StoreResponse::ListFrom(Err(_)));
            self.reader = Some(r);
            return;
        };
        let (found, seal) = self.walk(&items, r.from);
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
            None if found.len() >= PAGE_LEN => self.resume_read(r, out),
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
                    self.start_append(call, entry, &mut out);
                }
                LogletRequest::Seal if self.sealer.is_none() => self.start_seal(call, &mut out),
                LogletRequest::CheckTail | LogletRequest::ReadNext { .. }
                    if self.reader.is_none() =>
                {
                    let (from, limit) = match req {
                        LogletRequest::ReadNext { from, limit } => {
                            (from.max(self.layout.start()), Some(limit))
                        }
                        _ => (self.floor, None),
                    };
                    let pending = Pending::unsent(self.replica);
                    let r = Reading {
                        call,
                        from,
                        limit,
                        pending,
                    };
                    self.resume_read(r, &mut out);
                }
                _ => Self::reply(call, LogletResult::Busy, &mut out),
            },
            LogletMsg::FromStore { id, resp } => self.on_reply(id, resp, &mut out),
            LogletMsg::Done { .. } | LogletMsg::ToStore { .. } => {}
        }
        out
    }

    fn tick(&mut self, _now: Instant) -> Outbox<LogletMsg, Dest> {
        let mut out = Vec::new();
        if let Some(mut a) = self.writer.take() {
            if a.pending.due() {
                if !a.pending.errored {
                    bump(&mut self.stats.reasked);
                }
                // A write with no reply is never asked again as a write: its fate is read back.
                let step = if a.step == Step::Scan {
                    Step::Scan
                } else {
                    Step::Read
                };
                self.resume(a, step, &mut out);
            } else {
                self.writer = Some(a);
            }
        }
        if let Some(mut s) = self.sealer.take() {
            if s.pending.due() {
                if !s.pending.errored {
                    bump(&mut self.stats.reasked);
                }
                // A write with no reply is never asked again as a write: its fate is read back.
                let step = if s.step == Step::Scan {
                    Step::Scan
                } else {
                    Step::Read
                };
                self.resume_seal(s, step, &mut out);
            } else {
                self.sealer = Some(s);
            }
        }
        if let Some(mut r) = self.reader.take() {
            if r.pending.due() {
                if !r.pending.errored {
                    bump(&mut self.stats.reasked);
                }
                self.resume_read(r, &mut out);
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
    fn foreign_keys_are_not_positions() {
        let other = LogletLayout::new(LogletId::new(8), LogPos::new(0));
        assert_eq!(layout().pos_of(&other.slot_key(LogPos::new(1))), None);
        assert_eq!(
            layout().pos_of(&StoreKey::try_from(b"x".to_vec()).unwrap()),
            None
        );
    }
}
