//! Types of the leaderless conditional-append loglet: its keys, messages, results, the ledger of
//! what callers were told, and the invariant checks over store contents.
//!
//! One machine, [`CasLoglet`], holds three independent roles: a writer that appends one data
//! entry at a time, a sealer that closes the loglet, and a reader that answers tail and read
//! requests. Each role has at most one store call in flight, so a machine has at most three.
//! The roles share one message type, one address space and one request counter, and they
//! crash and restart together, which is what a process does.
use crate::{
    BatchId, BoundsError, DataEntry, Entry, ListLimit, LogPos, LogletId, ReplicaId, StoreKey,
    StoreRequest, StoreResponse, Stored,
};
use std::collections::BTreeMap;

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
    /// byte order equals numeric order, and different loglets never share a key. The key is 41
    /// bytes, so the `Err` arm is unreachable; it exists because bounded types are built only
    /// through `TryFrom`.
    pub fn slot_key(self, pos: LogPos) -> Result<StoreKey, BoundsError> {
        let mut bytes = format!("{:020}/", self.id.get()).into_bytes();
        bytes.extend_from_slice(&pos.as_key());
        StoreKey::try_from(bytes)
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
newtype!(
    /// Names one observer (for example one client) in the [`Ledger`], so that "tails never
    /// decrease" can be checked per observer.
    ObserverId(u32)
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
    /// its own `BatchId`. One append runs at a time; a second one waits for the first.
    Append(DataEntry),
    /// Close the loglet by writing a seal marker at the first empty position.
    Seal,
    /// Report the first empty position, and the seal position if sealed.
    CheckTail,
    /// Return up to `limit` data entries starting at `from`.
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
pub struct Tail {
    next: LogPos,
    sealed: Option<LogPos>,
}

impl Tail {
    /// `None` if `sealed` is set to a position other than `next`: a sealed loglet's first empty
    /// data position is its seal position.
    pub fn new(next: LogPos, sealed: Option<LogPos>) -> Option<Self> {
        match sealed {
            Some(end) if end != next => None,
            _ => Some(Self { next, sealed }),
        }
    }
    /// First position with no entry when the tail was read.
    pub const fn next(self) -> LogPos {
        self.next
    }
    /// The seal position, if the loglet is sealed.
    pub const fn sealed(self) -> Option<LogPos> {
        self.sealed
    }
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

/// The loglet state machine. Its message type is [`LogletMsg`] and its address type is
/// [`Dest`]; the `StateMachine` implementation is not written yet.
///
/// A fresh value is the whole state after a crash: nothing survives in memory.
#[derive(Debug)]
pub struct CasLoglet {
    layout: LogletLayout,
    replica: ReplicaId,
    next_req: u64,
}

impl CasLoglet {
    /// `replica` must be unused by every other incarnation, past and present.
    pub const fn new(layout: LogletLayout, replica: ReplicaId) -> Self {
        Self {
            layout,
            replica,
            next_req: 0,
        }
    }
    pub const fn layout(&self) -> LogletLayout {
        self.layout
    }
    pub const fn replica(&self) -> ReplicaId {
        self.replica
    }
    /// The id the next store call will carry.
    pub const fn next_req(&self) -> ReqId {
        ReqId::new(self.replica, self.next_req)
    }
}

/// What callers have been told, kept by the world outside every node, so a crash loses none of
/// it. The world records each result as it is delivered to a caller; the checks compare it with
/// the store.
#[derive(Clone, Debug, Default)]
pub struct Ledger {
    acked: Vec<(LogPos, BatchId)>,
    rejected: Vec<BatchId>,
    seals: Vec<LogPos>,
    tails: Vec<(ObserverId, Tail)>,
    reads: Vec<(LogPos, BatchId)>,
}

impl Ledger {
    pub fn new() -> Self {
        Self::default()
    }
    /// An append of `batch` was answered with `result`.
    pub fn append_told(&mut self, batch: BatchId, result: AppendResult) {
        match result {
            AppendResult::Appended(pos) => self.acked.push((pos, batch)),
            AppendResult::Sealed { .. } => self.rejected.push(batch),
        }
    }
    pub fn seal_told(&mut self, result: SealResult) {
        let SealResult::Sealed { end } = result;
        self.seals.push(end);
    }
    pub fn tail_told(&mut self, observer: ObserverId, tail: Tail) {
        self.tails.push((observer, tail));
    }
    pub fn read_told(&mut self, result: &ReadResult) {
        if let ReadResult::Entries(entries) = result {
            self.reads
                .extend(entries.iter().map(|(pos, entry)| (*pos, entry.batch())));
        }
    }
    /// Acknowledged appends, in the order told.
    pub fn acked(&self) -> &[(LogPos, BatchId)] {
        &self.acked
    }
    /// Batches whose append was answered `Sealed`.
    pub fn rejected(&self) -> &[BatchId] {
        &self.rejected
    }
    /// Seal positions told to sealers.
    pub fn seals(&self) -> &[LogPos] {
        &self.seals
    }
    /// Tails observed, in the order told.
    pub fn tails(&self) -> &[(ObserverId, Tail)] {
        &self.tails
    }
    /// Every (position, batch) a reader returned.
    pub fn reads(&self) -> &[(LogPos, BatchId)] {
        &self.reads
    }
}

/// The decoded entries of one loglet, read straight from the store's contents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contents {
    layout: LogletLayout,
    entries: BTreeMap<LogPos, Entry>,
}

impl Contents {
    pub const fn new(layout: LogletLayout, entries: BTreeMap<LogPos, Entry>) -> Self {
        Self { layout, entries }
    }
    pub const fn layout(&self) -> LogletLayout {
        self.layout
    }
    pub const fn entries(&self) -> &BTreeMap<LogPos, Entry> {
        &self.entries
    }
}

/// Which invariant a check found broken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ViolationKind {
    /// A stored value could not be decoded.
    Undecodable,
    /// An acknowledged append is missing, moved or holds a different batch.
    AckedLost,
    /// A reader saw an entry that differs from the one in the store.
    ReadersDisagree,
    /// A position is empty although a higher one is written.
    Hole,
    /// An observer saw a tail lower than one it saw before.
    TailRegressed,
    /// One batch id is stored at two positions.
    DuplicateBatch,
    /// An entry exists above the seal position, or a caller was told a different seal position.
    WrittenAfterSeal,
    /// More than one seal marker exists.
    MultipleSeals,
    /// An append answered `Sealed` is nevertheless in the loglet.
    RejectedPresent,
}

/// A failed check: what broke, and the position involved when there is one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogletViolation {
    pub kind: ViolationKind,
    pub pos: Option<LogPos>,
}

/// The checks. Each is a plain function of the store's contents and the ledger, and none keeps
/// state between calls, so any of them can be run after any event.
pub trait LogletInvariants {
    /// Decodes the loglet's entries from every item the store holds, ignoring other loglets' keys.
    fn decode(&self, layout: LogletLayout, items: &[Stored]) -> Result<Contents, LogletViolation>;
    /// Every acknowledged append is at its position with the same `BatchId`.
    fn acked_stay_put(&self, contents: &Contents, ledger: &Ledger) -> Result<(), LogletViolation>;
    /// Every entry a reader returned matches the store at that position.
    fn readers_agree(&self, contents: &Contents, ledger: &Ledger) -> Result<(), LogletViolation>;
    /// Every position from `start` up to the highest written one is filled.
    fn no_holes(&self, contents: &Contents) -> Result<(), LogletViolation>;
    /// For each observer, the tails it saw never decrease.
    fn tails_never_decrease(&self, ledger: &Ledger) -> Result<(), LogletViolation>;
    /// No `BatchId` is stored twice.
    fn batch_ids_unique(&self, contents: &Contents) -> Result<(), LogletViolation>;
    /// Nothing is stored above the seal position, and every seal position told to a caller is
    /// the stored one.
    fn nothing_above_seal(
        &self,
        contents: &Contents,
        ledger: &Ledger,
    ) -> Result<(), LogletViolation>;
    /// At most one seal marker exists.
    fn single_seal(&self, contents: &Contents) -> Result<(), LogletViolation>;
    /// No append answered `Sealed` is in the loglet.
    fn rejected_absent(&self, contents: &Contents, ledger: &Ledger) -> Result<(), LogletViolation>;
    /// All of the above.
    fn check_all(&self, contents: &Contents, ledger: &Ledger) -> Result<(), LogletViolation>;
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
        let key = l.slot_key(LogPos::new(42)).unwrap();
        assert_eq!(key.as_bytes(), b"00000000000000000007/00000000000000000042");
        assert_eq!(l.pos_of(&key), Some(LogPos::new(42)));
        assert!(l.slot_key(LogPos::new(9)).unwrap() < l.slot_key(LogPos::new(10)).unwrap());
    }

    #[test]
    fn foreign_keys_are_not_positions() {
        let other = LogletLayout::new(LogletId::new(8), LogPos::new(0));
        let key = other.slot_key(LogPos::new(1)).unwrap();
        assert_eq!(layout().pos_of(&key), None);
        assert_eq!(
            layout().pos_of(&StoreKey::try_from(b"x".to_vec()).unwrap()),
            None
        );
    }

    #[test]
    fn sealed_tail_must_point_at_next() {
        assert!(Tail::new(LogPos::new(3), None).is_some());
        assert!(Tail::new(LogPos::new(3), Some(LogPos::new(3))).is_some());
        assert!(Tail::new(LogPos::new(3), Some(LogPos::new(4))).is_none());
    }
}
