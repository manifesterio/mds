//! The virtual log: one replica's view of a table's whole log, spread over a chain of loglets.
//!
//! [`VirtualLog`] holds a cached chain and one [`CasLoglet`] per segment it has used. A request
//! is routed by virtual position to the loglet of the segment that holds it, so callers see one
//! log with one position space. Store calls from every loglet and from the chain record leave
//! through one outbox, each marked with the store it is for.
//!
//! Each of three roles takes one call at a time: appending, reading (`ReadNext` and
//! `CheckTail`) and extending. A call that arrives while its role is busy is answered `Busy`.
//! Nothing survives a crash except what is in the stores.
use crate::loglet::Pending;
use crate::{
    AppendResult, CallId, CasLoglet, Chain, ChainVersion, DataEntry, Dest, EncodedEntry, Instant,
    ListLimit, LogPos, LogletConfig, LogletId, LogletLayout, LogletMsg, LogletRequest,
    LogletResult, Outbox, PutIfVersionOutcome, ReadResult, ReplicaId, ReqId, SealResult,
    SealedSegment, SegmentRef, StateMachine, StoreRequest, StoreResponse, StoredChain, Tail, Timed,
    WallTime, chain_get_request,
};
#[cfg(feature = "planted-bugs")]
use crate::{StoreValue, chain_key, encode_chain};
use std::collections::BTreeMap;

/// What a caller asks of the virtual log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VirtualRequest {
    /// Write the entry at the next virtual position, if that is below the entry's bound. When
    /// the tail loglet turns out to be sealed, the entry is written to the tail of the newer
    /// chain instead.
    Append(EncodedEntry),
    /// Read data entries from the segment that holds `from`, at most `limit`.
    ReadNext { from: LogPos, limit: ListLimit },
    /// Report the next free virtual position.
    CheckTail,
    /// Admin: replace the loglet `after`, which must be the tail, with a new loglet that uses
    /// `new`. Naming `after` is what makes a rerun safe: the request means "extend this
    /// loglet", so once the chain has moved past it a rerun finds its own result instead of
    /// extending a second time.
    Extend { after: LogletId, new: LogletConfig },
}

/// Answer to [`VirtualRequest::ReadNext`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VirtualRead {
    /// Consecutive data entries from the requested position, all from one segment. Empty means
    /// the reader has caught up with the open tail.
    Entries(Vec<(LogPos, DataEntry)>),
    /// The loglet read is sealed at `next`, which is where the following segment starts. The
    /// cached chain does not show that segment yet and is being refreshed, or a sealed segment
    /// returned nothing below its end. Either way: ask again from `next`.
    SegmentEnd { next: LogPos },
    /// The position is below the chain's first segment, or its loglet is no longer in the
    /// chain. The caller must reload from the snapshot.
    Trimmed,
}

/// Answer to [`VirtualRequest::Extend`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtendResult {
    /// This call wrote the chain at `version`.
    Extended { version: ChainVersion },
    /// The chain already held exactly this extension, written by another admin or by an
    /// earlier run of this call. The chain is at `version`, which may be newer than the
    /// extension itself.
    AlreadyExtended { version: ChainVersion },
    /// The chain, now at `version`, moved on in a different way: `after` is no longer the tail
    /// and the segment that follows it does not use the requested configuration. Nothing was
    /// written. The admin can look at the chain and ask again.
    Diverged { version: ChainVersion },
    /// A chain version or loglet id would not fit in 64 bits.
    Exhausted,
    /// The next chain does not fit in one stored value, and a trim must make room first. This
    /// call sealed nothing, unless the record grew after the check that precedes the seal.
    ChainFull,
}

/// The answer to one request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VirtualResult {
    /// The entry is durable at this virtual position.
    Appended(LogPos),
    /// Every position below the entry's bound is taken. The entry is not in the log and never
    /// will be.
    PastBound,
    Read(VirtualRead),
    /// The first virtual position with no entry.
    Tail(LogPos),
    /// The loglet that was checked is sealed. A newer chain may already name another tail with
    /// entries in it, so the end of the log is not known. The chain is being read again; check
    /// the tail again later.
    TailSealed,
    Extend(ExtendResult),
    /// The call's role was already busy; this one was not started.
    Busy,
    /// The position is below the chain's first segment, or its loglet is no longer in the
    /// chain. The caller must reload from the snapshot.
    Trimmed,
}

/// A loglet store request is sent only while the cached chain was read less than this long ago,
/// and its reply is used only if the store gave it less than this long after the store gave that
/// chain. A trim deletes a loglet only after a longer wait, so a reply that is used never comes
/// from a loglet that was already deleted.
pub const CHAIN_MAX_AGE_NANOS: u64 = 60_000_000_000;

/// The chain is read again on a tick once the cached copy is older than this.
pub const CHAIN_REFRESH_NANOS: u64 = 30_000_000_000;

/// Logical destination of an outgoing message. The world maps each to a real address.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum VirtualDest {
    /// Whoever issued the request being answered.
    Caller,
    /// The store that holds the chain record.
    Meta,
    /// The store that holds the loglets of this configuration.
    Loglet(LogletConfig),
}

/// Every message a [`VirtualLog`] receives or sends; the variants are directional.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VirtualMsg {
    /// In, from the caller. `call` is chosen by the caller and echoed in the matching `Done`.
    Call { call: CallId, req: VirtualRequest },
    /// Out, to [`VirtualDest::Caller`].
    Done { call: CallId, result: VirtualResult },
    /// Out, to [`VirtualDest::Meta`].
    ToMeta { id: ReqId, req: StoreRequest },
    /// In, from the meta store.
    FromMeta {
        id: ReqId,
        resp: Timed<StoreResponse>,
    },
    /// Out, to [`VirtualDest::Loglet`]. The world keeps `loglet` and `id` with the request and
    /// copies both into the reply.
    ToLoglet {
        loglet: LogletId,
        id: ReqId,
        req: StoreRequest,
    },
    /// In, from a loglet's store.
    FromLoglet {
        loglet: LogletId,
        id: ReqId,
        resp: Timed<StoreResponse>,
    },
}

/// Counts of protocol paths taken since the machine was built.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VirtualStats {
    /// Appends sent again, to a newer tail, after their loglet answered `Sealed`.
    pub moved: u64,
    /// Chain reads started because a call was waiting for a newer chain.
    pub polls: u64,
    /// Chain reads and chain writes that had no reply in time.
    pub reasked: u64,
    /// Chain writes sent.
    pub chain_writes: u64,
    /// Chain writes that were refused or had no definite answer, so the record was read again.
    pub decided: u64,
    /// Chain writes the store refused because the record had changed since it was read.
    pub mismatched: u64,
    /// Loglet listings that went on to another page because the page was not exhausted.
    pub paged_on: u64,
    /// Loglet replies not used because the store gave them too long after the cached chain, or
    /// gave no time.
    pub late: u64,
}

/// A loglet segment of the chain, copied out so the chain can be used while it is borrowed.
struct Seg {
    id: LogletId,
    config: LogletConfig,
    start: LogPos,
}

impl Seg {
    fn of(s: SegmentRef<'_>) -> Self {
        Self {
            id: s.loglet(),
            config: s.config().clone(),
            start: s.start(),
        }
    }
}

#[derive(Debug)]
enum LogOp {
    Append(EncodedEntry),
    Tail,
    Next { from: LogPos, limit: ListLimit },
}

#[derive(Debug)]
enum Step {
    /// Not sent. It goes out once a chain is cached whose tail is not `sealed`.
    Waiting { sealed: Option<LogletId> },
    /// Sent to this loglet.
    Asking(LogletId),
}

/// An append or a read in progress.
#[derive(Debug)]
struct Routed {
    call: CallId,
    op: LogOp,
    step: Step,
}

#[derive(Debug)]
enum ExtendStep {
    /// Reading the chain, to seal `after` while `end` is `None`, and to write the next chain
    /// once `after` is sealed at `end`.
    Reading { end: Option<LogPos> },
    /// Waiting for the seal of `after`.
    Sealing,
    /// The chain write for `end` is in flight.
    Writing {
        end: LogPos,
        next: Chain,
        ask: Pending,
    },
}

/// The extend in progress.
#[derive(Debug)]
struct Extend {
    call: CallId,
    after: LogletId,
    new: LogletConfig,
    step: ExtendStep,
}

/// A defect to inject into the extend, to show the invariant checks catch it.
#[cfg(feature = "planted-bugs")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VirtualBug {
    /// Take the end from the loglet's tail check and never seal it.
    ExtendWithoutSeal,
    /// Use one more than the seal position as the segment end.
    ExtendEndPlusOne,
    /// After a refused chain write, read the record again and write the chain built from the
    /// old read over it, using the fresh version, so the other admin's extension is lost.
    LostUpdate,
    /// Send loglet requests however old the cached chain is, and whether or not it lists the
    /// loglet, and use every reply.
    NoChainGuard,
    /// Use a loglet's reply however long after the cached chain the store gave it.
    UseLateReplies,
}

fn bump(n: &mut u64) {
    *n = n.saturating_add(1);
}

/// The virtual log state machine. A fresh value is the whole state after a crash.
#[derive(Debug)]
pub struct VirtualLog {
    replica: ReplicaId,
    next_req: u64,
    cached: Option<StoredChain>,
    /// When the first copy of the read that obtained `cached` was sent, or the write if it is our
    /// own extend.
    cached_at: Instant,
    /// The store's time on the reply that brought `cached`.
    cached_time: WallTime,
    now: Instant,
    chain_read_at: Instant,
    write_at: Instant,
    max_age: u64,
    refresh_age: u64,
    loglets: BTreeMap<LogletId, (LogletConfig, CasLoglet)>,
    append: Option<Routed>,
    read: Option<Routed>,
    extend: Option<Extend>,
    /// The one outstanding read of the chain record, whoever asked for it.
    chain_read: Option<Pending>,
    stats: VirtualStats,
    #[cfg(feature = "planted-bugs")]
    bug: Option<VirtualBug>,
    /// A defect given to every loglet this machine creates.
    #[cfg(feature = "planted-bugs")]
    loglet_bug: Option<crate::Bug>,
    /// The chain the last refused write tried to store (only used by `LostUpdate`).
    #[cfg(feature = "planted-bugs")]
    stale: Option<Chain>,
}

impl VirtualLog {
    /// `replica` must be unused by every other incarnation, past and present. It is used for
    /// the chain reads and handed to every loglet this machine creates.
    pub fn new(replica: ReplicaId) -> Self {
        Self {
            replica,
            next_req: 0,
            cached: None,
            cached_at: Instant::new(0),
            cached_time: WallTime::new(0),
            now: Instant::new(0),
            chain_read_at: Instant::new(0),
            write_at: Instant::new(0),
            max_age: CHAIN_MAX_AGE_NANOS,
            refresh_age: CHAIN_REFRESH_NANOS,
            loglets: BTreeMap::new(),
            append: None,
            read: None,
            extend: None,
            chain_read: None,
            stats: VirtualStats::default(),
            #[cfg(feature = "planted-bugs")]
            bug: None,
            #[cfg(feature = "planted-bugs")]
            loglet_bug: None,
            #[cfg(feature = "planted-bugs")]
            stale: None,
        }
    }
    pub const fn replica(&self) -> ReplicaId {
        self.replica
    }
    /// Sets how old the cached chain may be, in nanoseconds, before loglet requests stop going
    /// out; the chain is read again once it is half that old.
    #[must_use]
    pub fn with_chain_max_age(mut self, nanos: u64) -> Self {
        self.max_age = nanos;
        self.refresh_age = nanos / 2;
        self
    }
    /// The cached chain and when the read that obtained it was sent; `None` before any read
    /// answered.
    pub(crate) fn cached_chain(&self) -> Option<(&Chain, Instant)> {
        self.cached.as_ref().map(|c| (c.chain(), self.cached_at))
    }
    pub fn stats(&self) -> VirtualStats {
        let mut stats = self.stats;
        stats.paged_on = self.loglets.values().map(|(_, l)| l.stats().paged_on).sum();
        stats
    }
    #[cfg(feature = "planted-bugs")]
    #[must_use]
    pub fn with_bug(mut self, bug: VirtualBug) -> Self {
        self.bug = Some(bug);
        self
    }
    #[cfg(feature = "planted-bugs")]
    #[must_use]
    pub fn with_loglet_bug(mut self, bug: crate::Bug) -> Self {
        self.loglet_bug = Some(bug);
        self
    }

    fn ask_meta(
        &mut self,
        req: StoreRequest,
        out: &mut Outbox<VirtualMsg, VirtualDest>,
    ) -> Pending {
        let id = ReqId::new(self.replica, self.next_req);
        self.next_req = self.next_req.saturating_add(1);
        if matches!(req, StoreRequest::PutIfVersion { .. }) {
            self.write_at = self.now;
        }
        out.push((VirtualMsg::ToMeta { id, req }, VirtualDest::Meta));
        Pending::new(id)
    }

    /// Starts a fresh read of the chain record; a reply to an earlier one is then ignored.
    fn read_chain(&mut self, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        self.chain_read_at = self.now;
        self.chain_read = Some(self.ask_meta(chain_get_request(), out));
    }

    /// Keeps `found`, obtained by a request sent at `at` and answered at the store's `time`, if it
    /// is newer than the cached chain or the same chain read more recently.
    fn learn(&mut self, found: &StoredChain, at: Instant, time: WallTime) {
        let newer = |c: &StoredChain| match found.chain().version().cmp(&c.chain().version()) {
            core::cmp::Ordering::Equal => (at, time) > (self.cached_at, self.cached_time),
            order => order.is_gt(),
        };
        if self.cached.as_ref().is_none_or(newer) {
            self.cached = Some(found.clone());
            (self.cached_at, self.cached_time) = (at, time);
        }
    }

    /// True if the cached chain lists `id` as a sealed segment or as the tail.
    fn lists(&self, id: LogletId) -> bool {
        self.cached.as_ref().is_some_and(|c| {
            let chain = c.chain();
            chain.tail().loglet() == id || chain.sealed().iter().any(|s| s.loglet() == id)
        })
    }

    /// True if loglet requests may leave: the cached chain is young enough and lists `id`.
    fn may_ask(&self, id: LogletId) -> bool {
        let age = self.now.get().saturating_sub(self.cached_at.get());
        #[cfg(feature = "planted-bugs")]
        let age = if self.bug == Some(VirtualBug::NoChainGuard) {
            0
        } else {
            age
        };
        age < self.max_age && self.lists(id)
    }

    /// The loglet reply, if the store gave it soon enough after the cached chain. Otherwise the
    /// slots it speaks of may have been deleted, so an error takes its place: the loglet asks
    /// again, reading a write back, and the chain is read again. Both times are the stores', so
    /// neither a pause nor a wrong clock here can make a late reply look young.
    fn checked(
        &mut self,
        reply: Timed<StoreResponse>,
        out: &mut Outbox<VirtualMsg, VirtualDest>,
    ) -> StoreResponse {
        let end = self
            .cached_time
            .get()
            .saturating_add(self.max_age / 1_000_000);
        let young = reply.at.is_some_and(|at| at.get() < end);
        #[cfg(feature = "planted-bugs")]
        let young = young
            || matches!(
                self.bug,
                Some(VirtualBug::NoChainGuard | VirtualBug::UseLateReplies)
            );
        match reply.value.unusable() {
            Some(error) if !young => {
                bump(&mut self.stats.late);
                self.poll(out);
                error
            }
            _ => reply.value,
        }
    }

    /// Answers `Trimmed` to a call sent to a loglet that the cached chain no longer lists, and
    /// forgets the loglet.
    fn drop_unlisted(&mut self, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        for append in [true, false] {
            let id = match self.role(append) {
                Some(Routed {
                    step: Step::Asking(id),
                    ..
                }) => *id,
                _ => continue,
            };
            if !self.lists(id) {
                self.loglets.remove(&id);
                let read = VirtualResult::Read(VirtualRead::Trimmed);
                self.reply_role(
                    append,
                    if append { VirtualResult::Trimmed } else { read },
                    out,
                );
            }
        }
    }

    /// True if `op` reads below the first segment of the cached chain.
    fn below_first(&self, op: &LogOp) -> bool {
        match (op, &self.cached) {
            (LogOp::Next { from, .. }, Some(c)) => *from < c.chain().first_readable(),
            _ => false,
        }
    }

    /// The end of the sealed segment of `id` in the cached chain.
    fn sealed_end(&self, id: LogletId) -> Option<LogPos> {
        let chain = self.cached.as_ref()?.chain();
        chain
            .sealed()
            .iter()
            .find(|s| s.loglet() == id)
            .map(SealedSegment::end)
    }

    fn seg_for(&self, op: &LogOp) -> Option<Seg> {
        let chain = self.cached.as_ref()?.chain();
        let tail = SegmentRef::Open(chain.tail());
        Some(Seg::of(match op {
            LogOp::Next { from, .. } => chain.locate(*from).unwrap_or(tail),
            LogOp::Append(_) | LogOp::Tail => tail,
        }))
    }

    fn role(&mut self, append: bool) -> &mut Option<Routed> {
        if append {
            &mut self.append
        } else {
            &mut self.read
        }
    }

    fn done(call: CallId, result: VirtualResult, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        out.push((VirtualMsg::Done { call, result }, VirtualDest::Caller));
    }

    /// Hands a call to the loglet of `seg`, creating the machine on first use.
    fn call_loglet(
        &mut self,
        seg: &Seg,
        call: CallId,
        req: LogletRequest,
        now: Instant,
        out: &mut Outbox<VirtualMsg, VirtualDest>,
    ) {
        let replica = self.replica;
        #[cfg(feature = "planted-bugs")]
        let bug = self.loglet_bug;
        let (_, loglet) = self.loglets.entry(seg.id).or_insert_with(|| {
            let layout = LogletLayout::new(seg.id, seg.start);
            let loglet = CasLoglet::new(layout, replica);
            #[cfg(feature = "planted-bugs")]
            let loglet = match bug {
                Some(b) => loglet.with_bug(b),
                None => loglet,
            };
            (seg.config.clone(), loglet)
        });
        let inner = loglet.receive(LogletMsg::Call { call, req }, now);
        self.pump(seg.id, inner, out);
    }

    /// Turns what a loglet sent into store calls tagged with the loglet, or into answers.
    fn pump(
        &mut self,
        id: LogletId,
        inner: Outbox<LogletMsg, Dest>,
        out: &mut Outbox<VirtualMsg, VirtualDest>,
    ) {
        for (msg, _) in inner {
            match msg {
                LogletMsg::ToStore { id: req_id, req } => {
                    if !self.may_ask(id) {
                        self.poll(out);
                        continue;
                    }
                    let Some((config, _)) = self.loglets.get(&id) else {
                        continue;
                    };
                    let dest = VirtualDest::Loglet(config.clone());
                    let msg = VirtualMsg::ToLoglet {
                        loglet: id,
                        id: req_id,
                        req,
                    };
                    out.push((msg, dest));
                }
                LogletMsg::Done { result, .. } => self.on_done(id, result, out),
                LogletMsg::Call { .. } | LogletMsg::FromStore { .. } => {}
            }
        }
    }

    /// Answers and clears the call in the append or read role.
    fn reply_role(
        &mut self,
        append: bool,
        result: VirtualResult,
        out: &mut Outbox<VirtualMsg, VirtualDest>,
    ) {
        if let Some(r) = self.role(append).take() {
            Self::done(r.call, result, out);
        }
    }

    /// Reads the chain unless a read is already out, so waiting calls see a newer chain.
    fn poll(&mut self, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        if self.chain_read.is_none() {
            bump(&mut self.stats.polls);
            self.read_chain(out);
        }
    }

    /// The loglet `sealed` is closed: the append waits for a chain whose tail is another loglet.
    fn wait_for_chain(&mut self, sealed: LogletId, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        if let Some(r) = self.append.as_mut() {
            r.step = Step::Waiting {
                sealed: Some(sealed),
            };
        }
        self.poll(out);
    }

    fn on_done(
        &mut self,
        id: LogletId,
        result: LogletResult,
        out: &mut Outbox<VirtualMsg, VirtualDest>,
    ) {
        match result {
            LogletResult::Append(AppendResult::Appended(pos)) => {
                self.reply_role(true, VirtualResult::Appended(pos), out);
            }
            LogletResult::Append(AppendResult::Sealed { .. }) => self.wait_for_chain(id, out),
            LogletResult::Append(AppendResult::PastBound) => {
                self.reply_role(true, VirtualResult::PastBound, out);
            }
            LogletResult::Tail(Tail::Open { next }) if self.read.is_some() => {
                self.reply_role(false, VirtualResult::Tail(next), out);
            }
            LogletResult::Tail(Tail::Sealed { .. }) if self.read.is_some() => {
                self.reply_role(false, VirtualResult::TailSealed, out);
                self.poll(out);
            }
            // No read is waiting, so this answers the extend's own tail check.
            LogletResult::Tail(Tail::Open { next: end } | Tail::Sealed { end }) => {
                self.sealed_at(end, out);
            }
            LogletResult::Read(ReadResult::Entries(entries)) => {
                // A sealed segment holds data up to its end, so an empty page below it means
                // the store lost data; it is not the end of the log.
                let from = match self.read.as_ref().map(|r| &r.op) {
                    Some(LogOp::Next { from, .. }) => Some(*from),
                    _ => None,
                };
                let gap = from.filter(|f| entries.is_empty() && self.sealed_end(id) > Some(*f));
                if let Some(next) = gap {
                    let read = VirtualRead::SegmentEnd { next };
                    self.reply_role(false, VirtualResult::Read(read), out);
                    return self.poll(out);
                }
                let read = VirtualRead::Entries(entries);
                self.reply_role(false, VirtualResult::Read(read), out);
            }
            LogletResult::Read(ReadResult::Sealed { end }) => {
                let read = VirtualRead::SegmentEnd { next: end };
                self.reply_role(false, VirtualResult::Read(read), out);
                self.poll(out);
            }
            LogletResult::Seal(SealResult::Sealed { end }) => self.sealed_at(end, out),
            LogletResult::Busy => {}
        }
    }

    /// The loglet to extend answered with its end: read the chain again to write over it.
    fn sealed_at(&mut self, end: LogPos, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        #[cfg(feature = "planted-bugs")]
        let end = if self.bug == Some(VirtualBug::ExtendEndPlusOne) {
            LogPos::new(end.get().saturating_add(1))
        } else {
            end
        };
        let Some(ex) = self.extend.as_mut() else {
            return;
        };
        if !matches!(ex.step, ExtendStep::Sealing) {
            return;
        }
        ex.step = ExtendStep::Reading { end: Some(end) };
        self.read_chain(out);
    }

    /// Sends each waiting call whose chain is new enough.
    fn advance(&mut self, now: Instant, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        for append in [true, false] {
            let Some(mut r) = self.role(append).take() else {
                continue;
            };
            if matches!(r.step, Step::Waiting { .. }) && self.below_first(&r.op) {
                Self::done(r.call, VirtualResult::Read(VirtualRead::Trimmed), out);
                continue;
            }
            let seg = match r.step {
                Step::Waiting { sealed } => self.seg_for(&r.op).filter(|s| Some(s.id) != sealed),
                Step::Asking(_) => None,
            };
            let Some(seg) = seg else {
                *self.role(append) = Some(r);
                continue;
            };
            let req = match &r.op {
                LogOp::Append(entry) => LogletRequest::Append(entry.clone()),
                LogOp::Tail => LogletRequest::CheckTail,
                LogOp::Next { from, limit } => LogletRequest::ReadNext {
                    from: *from,
                    limit: *limit,
                },
            };
            if matches!(r.step, Step::Waiting { sealed: Some(_) }) {
                bump(&mut self.stats.moved);
            }
            r.step = Step::Asking(seg.id);
            let call = r.call;
            *self.role(append) = Some(r);
            self.call_loglet(&seg, call, req, now, out);
        }
    }

    fn start_call(
        &mut self,
        call: CallId,
        req: VirtualRequest,
        now: Instant,
        out: &mut Outbox<VirtualMsg, VirtualDest>,
    ) {
        let (op, append) = match req {
            VirtualRequest::Append(entry) => (LogOp::Append(entry), true),
            VirtualRequest::CheckTail => (LogOp::Tail, false),
            VirtualRequest::ReadNext { from, limit } => (LogOp::Next { from, limit }, false),
            VirtualRequest::Extend { after, new } => {
                if self.extend.is_some() {
                    Self::done(call, VirtualResult::Busy, out);
                } else {
                    self.extend = Some(Extend {
                        call,
                        after,
                        new,
                        step: ExtendStep::Reading { end: None },
                    });
                    self.read_chain(out);
                }
                return;
            }
        };
        let role = self.role(append);
        if role.is_some() {
            Self::done(call, VirtualResult::Busy, out);
            return;
        }
        *role = Some(Routed {
            call,
            op,
            step: Step::Waiting { sealed: None },
        });
        if self.cached.is_none() && self.chain_read.is_none() {
            self.read_chain(out);
        }
        self.advance(now, out);
    }

    /// The extend has a fresh read of the chain record: decide what to do with it.
    fn extend_on_chain(
        &mut self,
        found: &StoredChain,
        now: Instant,
        out: &mut Outbox<VirtualMsg, VirtualDest>,
    ) {
        let Some(mut ex) = self.extend.take() else {
            return;
        };
        let end = match ex.step {
            ExtendStep::Reading { end } => end,
            // The loglet left the chain, so its requests are held back and no seal will come.
            ExtendStep::Sealing if !self.lists(ex.after) => {
                self.loglets.remove(&ex.after);
                None
            }
            ExtendStep::Sealing | ExtendStep::Writing { .. } => {
                self.extend = Some(ex);
                return;
            }
        };
        let chain = found.chain();
        let version = chain.version();
        #[cfg(feature = "planted-bugs")]
        if let Some(next) = self.stale.take()
            && next.version() >= version
            && next != *chain
            && let Some(end) = end
            && let Ok(bytes) = encode_chain(&next)
            && let Ok(value) = StoreValue::try_from(bytes)
        {
            let key = chain_key();
            let expected = found.version().clone();
            let req = StoreRequest::PutIfVersion {
                key,
                value,
                expected,
            };
            let ask = self.ask_meta(req, out);
            ex.step = ExtendStep::Writing { end, next, ask };
            self.extend = Some(ex);
            return;
        }
        let result = if chain.holds_extension(ex.after, &ex.new) {
            Some(ExtendResult::AlreadyExtended { version })
        } else if chain.tail().loglet() != ex.after {
            Some(ExtendResult::Diverged { version })
        } else {
            None
        };
        if let Some(result) = result {
            return Self::done(ex.call, VirtualResult::Extend(result), out);
        }
        // The end is not known before the seal. The largest position has the longest encoding, so
        // a chain that fits with it fits with every end.
        let Ok(next) = chain.extended(ex.new.clone(), end.unwrap_or(LogPos::new(u64::MAX))) else {
            return Self::done(ex.call, VirtualResult::Extend(ExtendResult::Exhausted), out);
        };
        let Ok(req) = found.replace_request(&next) else {
            return Self::done(ex.call, VirtualResult::Extend(ExtendResult::ChainFull), out);
        };
        if let Some(end) = end {
            bump(&mut self.stats.chain_writes);
            let ask = self.ask_meta(req, out);
            ex.step = ExtendStep::Writing { end, next, ask };
            self.extend = Some(ex);
            return;
        }
        let seg = Seg::of(SegmentRef::Open(chain.tail()));
        let req = LogletRequest::Seal;
        #[cfg(feature = "planted-bugs")]
        let req = if self.bug == Some(VirtualBug::ExtendWithoutSeal) {
            LogletRequest::CheckTail
        } else {
            req
        };
        let call = ex.call;
        ex.step = ExtendStep::Sealing;
        self.extend = Some(ex);
        self.call_loglet(&seg, call, req, now, out);
    }

    /// The write over the chain record did not succeed or has no answer: read the record again.
    fn extend_decide(&mut self, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        if let Some(ex) = self.extend.as_mut()
            && let ExtendStep::Writing { end, next, .. } = &ex.step
        {
            let end = *end;
            #[cfg(feature = "planted-bugs")]
            if self.bug == Some(VirtualBug::LostUpdate) {
                self.stale = Some(next.clone());
            }
            #[cfg(not(feature = "planted-bugs"))]
            let _ = next;
            ex.step = ExtendStep::Reading { end: Some(end) };
            bump(&mut self.stats.decided);
            self.read_chain(out);
        }
    }

    fn on_meta(
        &mut self,
        id: ReqId,
        reply: Timed<StoreResponse>,
        now: Instant,
        out: &mut Outbox<VirtualMsg, VirtualDest>,
    ) {
        if self.chain_read.as_ref().is_some_and(|p| p.id == id) {
            let found = match reply.value {
                StoreResponse::Get(Ok(Some(stored))) => StoredChain::from_stored(&stored).ok(),
                _ => None,
            };
            let Some((found, time)) = found.zip(reply.at) else {
                if let Some(p) = self.chain_read.as_mut() {
                    p.failed();
                }
                return;
            };
            self.chain_read = None;
            self.learn(&found, self.chain_read_at, time);
            self.drop_unlisted(out);
            self.extend_on_chain(&found, now, out);
            self.advance(now, out);
            return;
        }
        let Some(Extend {
            call,
            step: ExtendStep::Writing { next, ask, .. },
            ..
        }) = &self.extend
        else {
            return;
        };
        if ask.id != id {
            return;
        }
        if let StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(token))) = reply.value {
            let version = next.version();
            let call = *call;
            let written = StoredChain::new(next.clone(), token);
            if let Some(time) = reply.at {
                self.learn(&written, self.write_at, time);
            }
            self.extend = None;
            let result = ExtendResult::Extended { version };
            Self::done(call, VirtualResult::Extend(result), out);
        } else {
            let refused = PutIfVersionOutcome::VersionMismatch;
            if matches!(reply.value, StoreResponse::PutIfVersion(Ok(o)) if o == refused) {
                bump(&mut self.stats.mismatched);
            }
            self.extend_decide(out);
        }
    }

    fn tick_chain(&mut self, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        if let Some(p) = self.chain_read.as_mut() {
            if p.due(&mut self.stats.reasked) {
                // `chain_read_at` stays: the reply that counts may be the one to the first copy.
                let (id, req) = (p.id, chain_get_request());
                out.push((VirtualMsg::ToMeta { id, req }, VirtualDest::Meta));
            }
        } else {
            let waiting = [&self.append, &self.read]
                .into_iter()
                .flatten()
                .any(|r| matches!(r.step, Step::Waiting { .. }));
            let age = self.now.get().saturating_sub(self.cached_at.get());
            if waiting || (self.cached.is_some() && age >= self.refresh_age) {
                self.poll(out);
            }
        }
        if let Some(Extend {
            step: ExtendStep::Writing { ask, .. },
            ..
        }) = self.extend.as_mut()
            && ask.due(&mut self.stats.reasked)
        {
            self.extend_decide(out);
        }
    }
}

impl StateMachine for VirtualLog {
    type Msg = VirtualMsg;
    type Addr = VirtualDest;

    fn receive(&mut self, msg: VirtualMsg, now: Instant) -> Outbox<VirtualMsg, VirtualDest> {
        let mut out = Vec::new();
        self.now = now;
        match msg {
            VirtualMsg::Call { call, req } => self.start_call(call, req, now, &mut out),
            VirtualMsg::FromMeta { id, resp } => self.on_meta(id, resp, now, &mut out),
            VirtualMsg::FromLoglet { loglet, id, resp } => {
                let resp = self.checked(resp, &mut out);
                if let Some((_, l)) = self.loglets.get_mut(&loglet) {
                    let inner = l.receive(LogletMsg::FromStore { id, resp }, now);
                    self.pump(loglet, inner, &mut out);
                }
            }
            VirtualMsg::Done { .. } | VirtualMsg::ToMeta { .. } | VirtualMsg::ToLoglet { .. } => {}
        }
        out
    }

    fn tick(&mut self, now: Instant) -> Outbox<VirtualMsg, VirtualDest> {
        let mut out = Vec::new();
        self.now = now;
        let ids: Vec<LogletId> = self.loglets.keys().copied().collect();
        for id in ids {
            if let Some((_, l)) = self.loglets.get_mut(&id) {
                let inner = l.tick(now);
                self.pump(id, inner, &mut out);
            }
        }
        self.tick_chain(&mut out);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BatchId, BucketName, DataEntry, Key, KeyPrefix, Op, OpenSegment, Page, Publish,
        PutIfAbsentOutcome, REASK_TICKS, SealedSegment, SnapshotChecksum, SnapshotId,
        SnapshotLocation, SnapshotManifest, StoreKey, StoreValue, StoreVersion, Stored, TableName,
        Txn, TxnId, Value, chain_key, encode_chain, seal_marker,
    };
    use std::num::NonZeroU32;

    const MS: u64 = 1_000_000;
    const SEC: u64 = 1_000 * MS;

    fn at(n: u64) -> Instant {
        Instant::new(n)
    }
    /// What the stores' clocks show `n` nanoseconds after the start of a test.
    fn store_time(n: u64) -> Option<WallTime> {
        (n / MS).checked_add(1_796_378_400_000).map(WallTime::new)
    }
    fn dcfg() -> LogletConfig {
        LogletConfig::Dynamo {
            table: TableName::try_from("pulicat-log".to_string()).unwrap(),
        }
    }
    fn loc() -> SnapshotLocation {
        SnapshotLocation {
            bucket: BucketName::try_from("pulicat-snapshots".to_string()).unwrap(),
            prefix: KeyPrefix::try_from("pulicat".to_string()).unwrap(),
        }
    }
    fn seg(id: u64, start: u64, end: u64) -> SealedSegment {
        SealedSegment::new(
            LogletId::new(id),
            dcfg(),
            LogPos::new(start),
            LogPos::new(end),
        )
        .unwrap()
    }
    fn open_at(id: u64, start: u64) -> OpenSegment {
        OpenSegment::new(LogletId::new(id), dcfg(), LogPos::new(start))
    }
    /// Sealed L1, L2; tail L3 from 90.
    fn v7() -> Chain {
        Chain::with_parts(
            ChainVersion::new(7),
            vec![seg(1, 0, 40), seg(2, 40, 90)],
            open_at(3, 90),
            None,
            vec![],
        )
        .unwrap()
    }
    /// Sealed L1, L2, L3 [90, 120); tail L4 from 120.
    fn v8() -> Chain {
        v7().extended(dcfg(), LogPos::new(120)).unwrap()
    }
    /// A snapshot covering 123 is published: every sealed loglet is garbage, tail L4 from 120.
    fn v10() -> Chain {
        let manifest = SnapshotManifest::new(
            SnapshotId::new(9),
            LogPos::new(123),
            loc(),
            734_003_200,
            88,
            SnapshotChecksum::new(0x9a3f_61c2_7d0e_5b14),
        );
        let (attempt, _) = v8().with_attempt(loc()).unwrap();
        match attempt.published(&manifest) {
            Publish::Next(c) => c,
            _ => unreachable!("expected a chain to write"),
        }
    }

    fn token() -> StoreVersion {
        StoreVersion::try_from(vec![1]).unwrap()
    }
    /// The meta store's answer to a chain read, given at `given`.
    fn chain_reply(id: ReqId, chain: &Chain, given: u64) -> VirtualMsg {
        let bytes = StoreValue::try_from(encode_chain(chain).unwrap()).unwrap();
        let found = Stored::new(chain_key(), bytes, token());
        let resp = Timed {
            value: StoreResponse::Get(Ok(Some(found))),
            at: store_time(given),
        };
        VirtualMsg::FromMeta { id, resp }
    }
    /// A loglet store's answer, with the store's time on it.
    fn loglet_reply(
        (loglet, id): (LogletId, ReqId),
        value: StoreResponse,
        time: Option<WallTime>,
    ) -> VirtualMsg {
        let resp = Timed { value, at: time };
        VirtualMsg::FromLoglet { loglet, id, resp }
    }
    fn page(items: Vec<Stored>) -> StoreResponse {
        StoreResponse::ListFrom(Ok(Page::new(items, true)))
    }
    fn wrote(outcome: PutIfAbsentOutcome) -> StoreResponse {
        StoreResponse::PutIfAbsent(Ok(outcome))
    }
    /// What loglet 3 holds at `pos`.
    fn slot(pos: u64, value: StoreValue) -> Stored {
        let key = StoreKey::for_slot(LogletId::new(3), LogPos::new(pos));
        Stored::new(key, value, token())
    }

    type Out = Outbox<VirtualMsg, VirtualDest>;

    fn chain_reads(out: &Out) -> Vec<ReqId> {
        out.iter()
            .filter_map(|(m, _)| match m {
                VirtualMsg::ToMeta {
                    id,
                    req: StoreRequest::Get { .. },
                } => Some(*id),
                _ => None,
            })
            .collect()
    }
    fn loglet_requests(out: &Out) -> Vec<(LogletId, ReqId)> {
        out.iter()
            .filter_map(|(m, _)| match m {
                VirtualMsg::ToLoglet { loglet, id, .. } => Some((*loglet, *id)),
                _ => None,
            })
            .collect()
    }
    fn answers(out: &Out) -> Vec<(CallId, VirtualResult)> {
        out.iter()
            .filter_map(|(m, _)| match m {
                VirtualMsg::Done { call, result } => Some((*call, result.clone())),
                _ => None,
            })
            .collect()
    }

    fn call(vl: &mut VirtualLog, n: u64, req: VirtualRequest, now: u64) -> Out {
        vl.receive(
            VirtualMsg::Call {
                call: CallId::new(n),
                req,
            },
            at(now),
        )
    }
    fn read_next(from: u64) -> VirtualRequest {
        VirtualRequest::ReadNext {
            from: LogPos::new(from),
            limit: ListLimit::new(NonZeroU32::MIN.saturating_add(63)),
        }
    }
    fn an_entry() -> EncodedEntry {
        entry(1, u64::MAX)
    }
    /// An entry of replica `by` that may be stored only below `before`.
    fn entry(by: u128, before: u64) -> EncodedEntry {
        let op = Op::Put {
            key: Key::try_from(vec![1]).unwrap(),
            value: Value::try_from(vec![1]).unwrap(),
            cond: None,
        };
        let txn = Txn::new(TxnId::new([1; 16]), vec![op]).unwrap();
        let batch = BatchId::new(ReplicaId::new(by), 0);
        let data = DataEntry::new(batch, vec![txn]).unwrap();
        EncodedEntry::new(data, LogPos::new(before)).unwrap()
    }

    /// A log whose cached chain is `chain`, read at time 0, with no call in progress. An
    /// extend that names a loglet that is not the tail is answered at once, so it only loads
    /// the chain.
    fn primed(chain: &Chain) -> VirtualLog {
        let mut vl = VirtualLog::new(ReplicaId::new(1));
        let extend = VirtualRequest::Extend {
            after: LogletId::new(99),
            new: dcfg(),
        };
        let out = call(&mut vl, 100, extend, 0);
        let id = chain_reads(&out).first().copied().unwrap();
        let out = vl.receive(chain_reply(id, chain, 0), at(0));
        let diverged = ExtendResult::Diverged {
            version: chain.version(),
        };
        assert_eq!(
            answers(&out),
            vec![(CallId::new(100), VirtualResult::Extend(diverged))]
        );
        vl
    }

    #[test]
    fn a_read_below_the_first_segment_is_trimmed_and_asks_no_loglet() {
        let mut vl = primed(&v10());
        let out = call(&mut vl, 1, read_next(50), SEC);
        assert_eq!(
            answers(&out),
            vec![(CallId::new(1), VirtualResult::Read(VirtualRead::Trimmed))]
        );
        assert!(loglet_requests(&out).is_empty());
    }

    #[test]
    fn a_stale_chain_holds_back_loglet_requests_until_it_is_read_again() {
        let mut vl = primed(&v10());
        let out = call(&mut vl, 1, VirtualRequest::Append(an_entry()), 61 * SEC);
        assert!(loglet_requests(&out).is_empty());
        let reads = chain_reads(&out);
        assert_eq!(reads.len(), 1);
        let id = reads.first().copied().unwrap();
        let out = vl.receive(chain_reply(id, &v10(), 61 * SEC), at(61 * SEC));
        let mut sent = loglet_requests(&out);
        for _ in 0..REASK_TICKS {
            sent.extend(loglet_requests(&vl.tick(at(61 * SEC))));
        }
        assert!(!sent.is_empty());
        assert!(sent.iter().all(|(l, _)| *l == LogletId::new(4)));
    }

    #[test]
    fn a_loglet_dropped_from_the_chain_answers_its_append_trimmed_and_goes_quiet() {
        let mut vl = primed(&v7());
        let out = call(&mut vl, 1, VirtualRequest::Append(an_entry()), SEC);
        let first = loglet_requests(&out);
        assert!(!first.is_empty());
        assert!(first.iter().all(|(l, _)| *l == LogletId::new(3)));
        // No store reply arrives; the loglet asks again after a minute without a fresh chain.
        let (mut reads, mut sent) = (Vec::new(), Vec::new());
        for _ in 0..=REASK_TICKS {
            let out = vl.tick(at(61 * SEC));
            reads.extend(chain_reads(&out));
            sent.extend(loglet_requests(&out));
        }
        assert!(sent.is_empty());
        let latest = reads.last().copied().unwrap();
        let out = vl.receive(chain_reply(latest, &v10(), 61 * SEC), at(61 * SEC));
        assert_eq!(
            answers(&out),
            vec![(CallId::new(1), VirtualResult::Trimmed)]
        );
        for _ in 0..(REASK_TICKS * 2) {
            assert!(loglet_requests(&vl.tick(at(61 * SEC))).is_empty());
        }
    }

    /// Loglet 3 turns out to hold another replica's entry at 90 and its seal at 91, so the next
    /// loglet starts at 91. The entry moves there only if its bound is higher.
    #[test]
    fn an_entry_moves_to_the_next_loglet_only_below_its_bound() {
        let next = v7().extended(dcfg(), LogPos::new(91)).unwrap();
        let refused = (vec![], vec![(CallId::new(1), VirtualResult::PastBound)]);
        let moved = (vec![LogletId::new(4)], vec![]);
        for (bound, expected) in [(91, refused), (92, moved)] {
            let mut vl = primed(&v7());
            let out = call(&mut vl, 1, VirtualRequest::Append(entry(1, bound)), SEC);
            let asked = loglet_requests(&out).first().copied().unwrap();
            assert_eq!(asked.0, LogletId::new(3));
            let items = page(vec![
                slot(90, entry(2, u64::MAX).bytes().clone()),
                slot(91, seal_marker()),
            ]);
            let out = vl.receive(loglet_reply(asked, items, store_time(SEC)), at(SEC));
            assert!(answers(&out).is_empty(), "bound {bound}: {out:?}");
            let id = chain_reads(&out).first().copied().unwrap();
            let out = vl.receive(chain_reply(id, &next, SEC), at(SEC));
            let asked: Vec<_> = loglet_requests(&out).iter().map(|(l, _)| *l).collect();
            assert_eq!((asked, answers(&out)), expected, "bound {bound}");
        }
    }

    /// Loglet 3 is sealed at 90, and the chain does not name the next loglet yet. The end of the
    /// log is not known, but loglet 2 can still be read.
    #[test]
    fn a_tail_check_that_finds_a_seal_leaves_the_log_readable() {
        let mut vl = primed(&v7());
        let out = call(&mut vl, 1, VirtualRequest::CheckTail, SEC);
        let asked = loglet_requests(&out).first().copied().unwrap();
        assert_eq!(asked.0, LogletId::new(3));
        let seal = page(vec![slot(90, seal_marker())]);
        let out = vl.receive(loglet_reply(asked, seal, store_time(SEC)), at(SEC));
        let told = answers(&out);
        assert!(
            !told
                .iter()
                .any(|(_, r)| matches!(r, VirtualResult::Tail(_))),
            "{told:?}"
        );
        assert_eq!(chain_reads(&out).len(), 1);
        let out = call(&mut vl, 2, read_next(40), SEC);
        let asked: Vec<_> = loglet_requests(&out).iter().map(|(l, _)| *l).collect();
        assert_eq!((asked, answers(&out)), (vec![LogletId::new(2)], vec![]));
    }

    #[test]
    fn a_read_of_a_dropped_loglet_is_answered_trimmed() {
        let mut vl = primed(&v7());
        let out = call(&mut vl, 1, read_next(95), SEC);
        assert!(!loglet_requests(&out).is_empty());
        let mut reads = Vec::new();
        for _ in 0..=REASK_TICKS {
            reads.extend(chain_reads(&vl.tick(at(61 * SEC))));
        }
        let latest = reads.last().copied().unwrap();
        let out = vl.receive(chain_reply(latest, &v10(), 61 * SEC), at(61 * SEC));
        assert_eq!(
            answers(&out),
            vec![(CallId::new(1), VirtualResult::Read(VirtualRead::Trimmed))]
        );
    }

    #[test]
    fn the_chain_is_read_again_once_it_is_half_as_old_as_the_limit() {
        let mut vl = primed(&v8());
        assert!(chain_reads(&vl.tick(at(CHAIN_REFRESH_NANOS - SEC))).is_empty());
        assert_eq!(chain_reads(&vl.tick(at(CHAIN_REFRESH_NANOS))).len(), 1);
        assert!(chain_reads(&vl.tick(at(CHAIN_REFRESH_NANOS + 1))).is_empty());
    }

    /// The chain is read at 0 s and asked for again at 20 s. The reply to the first copy may be
    /// older than the second, so the chain counts as read at 0 s: it is read again at 30 s.
    #[test]
    fn a_late_reply_to_the_first_copy_of_a_chain_read_is_as_old_as_that_copy() {
        let mut vl = VirtualLog::new(ReplicaId::new(1));
        let out = call(&mut vl, 1, VirtualRequest::Append(an_entry()), 0);
        let first = chain_reads(&out).first().copied().unwrap();
        let mut copies = 0;
        for n in 1..=u64::from(REASK_TICKS) {
            copies += chain_reads(&vl.tick(at(n * SEC))).len();
        }
        assert_eq!(copies, 1);
        let out = vl.receive(chain_reply(first, &v8(), 21 * SEC), at(21 * SEC));
        assert!(!loglet_requests(&out).is_empty(), "{out:?}");
        assert!(chain_reads(&vl.tick(at(CHAIN_REFRESH_NANOS - SEC))).is_empty());
        assert_eq!(chain_reads(&vl.tick(at(CHAIN_REFRESH_NANOS))).len(), 1);
    }

    #[test]
    fn an_empty_read_inside_a_sealed_segment_is_not_caught_up() {
        let mut vl = primed(&v8());
        let out = call(&mut vl, 1, read_next(95), SEC);
        let asked = loglet_requests(&out).first().copied().unwrap();
        assert_eq!(asked.0, LogletId::new(3));
        let out = vl.receive(loglet_reply(asked, page(vec![]), store_time(SEC)), at(SEC));
        assert_eq!(
            answers(&out),
            vec![(
                CallId::new(1),
                VirtualResult::Read(VirtualRead::SegmentEnd {
                    next: LogPos::new(95)
                })
            )]
        );
        assert_eq!(chain_reads(&out).len(), 1);
    }

    #[test]
    fn an_empty_read_at_the_open_tail_is_caught_up() {
        let mut vl = primed(&v8());
        let out = call(&mut vl, 1, read_next(125), SEC);
        let asked = loglet_requests(&out).first().copied().unwrap();
        assert_eq!(asked.0, LogletId::new(4));
        let out = vl.receive(loglet_reply(asked, page(vec![]), store_time(SEC)), at(SEC));
        assert_eq!(
            answers(&out),
            vec![(
                CallId::new(1),
                VirtualResult::Read(VirtualRead::Entries(vec![]))
            )]
        );
    }

    /// A log that has sent the first write of its entry to loglet 3, slot 90, and that write. The
    /// store gave its chain at 0 s, and the server's clock has hardly moved since.
    fn writing() -> (VirtualLog, (LogletId, ReqId)) {
        let mut vl = primed(&v7());
        let out = call(&mut vl, 1, VirtualRequest::Append(an_entry()), 0);
        let listing = loglet_requests(&out).first().copied().unwrap();
        let out = vl.receive(loglet_reply(listing, page(vec![]), store_time(0)), at(0));
        let write = loglet_requests(&out).first().copied().unwrap();
        (vl, write)
    }

    /// The one request in `out`, which must read slot 90 of loglet 3 back.
    fn read_back(out: &Out) -> (LogletId, ReqId) {
        let [(VirtualMsg::ToLoglet { loglet, id, req }, _)] = out.as_slice() else {
            unreachable!("{out:?}");
        };
        let key = StoreKey::for_slot(LogletId::new(3), LogPos::new(90));
        assert_eq!(*req, StoreRequest::Get { key });
        (*loglet, *id)
    }

    #[test]
    fn a_loglet_reply_counts_only_if_the_store_gave_it_inside_the_limit() {
        let appended = (CallId::new(1), VirtualResult::Appended(LogPos::new(90)));
        for (time, told) in [
            (store_time(CHAIN_MAX_AGE_NANOS - MS), vec![appended]),
            (store_time(CHAIN_MAX_AGE_NANOS), vec![]),
            (None, vec![]),
        ] {
            let (mut vl, write) = writing();
            let written = wrote(PutIfAbsentOutcome::Written(token()));
            let out = vl.receive(loglet_reply(write, written, time), at(1));
            let late = told.is_empty();
            assert_eq!(answers(&out), told, "{time:?}");
            assert_eq!(vl.stats().late, u64::from(late), "{time:?}");
            assert_eq!(chain_reads(&out).len(), usize::from(late), "{time:?}");
        }
    }

    #[test]
    fn a_write_answered_too_late_is_read_back_and_counts_once_the_chain_is_read_again() {
        let (mut vl, write) = writing();
        let late = CHAIN_MAX_AGE_NANOS;
        let written = wrote(PutIfAbsentOutcome::Written(token()));
        let out = vl.receive(loglet_reply(write, written, store_time(late)), at(1));
        let chain_read = chain_reads(&out).first().copied().unwrap();

        // The answer to the read-back is too late as well, until the chain is newer.
        let mine = StoreResponse::Get(Ok(Some(slot(90, an_entry().bytes().clone()))));
        let read = read_back(&vl.tick(at(2)));
        let out = vl.receive(loglet_reply(read, mine.clone(), store_time(late)), at(2));
        assert!(answers(&out).is_empty(), "{out:?}");
        let out = vl.receive(chain_reply(chain_read, &v7(), late), at(3));
        assert!(answers(&out).is_empty(), "{out:?}");

        let read = read_back(&vl.tick(at(4)));
        let out = vl.receive(loglet_reply(read, mine, store_time(late + MS)), at(4));
        assert_eq!(
            answers(&out),
            vec![(CallId::new(1), VirtualResult::Appended(LogPos::new(90)))]
        );
    }

    /// The slots of a deleted loglet can hold a late entry or a late seal. Neither shows that this
    /// entry is not in the log, so the entry must not move to another slot because of one.
    #[test]
    fn a_seal_or_another_entry_shown_too_late_does_not_move_the_append() {
        let late = store_time(CHAIN_MAX_AGE_NANOS);
        for held in [seal_marker(), entry(2, u64::MAX).bytes().clone()] {
            let (mut vl, write) = writing();
            let exists = wrote(PutIfAbsentOutcome::AlreadyExists);
            let out = vl.receive(loglet_reply(write, exists, late), at(1));
            assert!(loglet_requests(&out).is_empty(), "{out:?}");
            for n in 2..5 {
                let read = read_back(&vl.tick(at(n)));
                let shown = StoreResponse::Get(Ok(Some(slot(90, held.clone()))));
                let out = vl.receive(loglet_reply(read, shown, late), at(n));
                assert!(out.is_empty(), "{out:?}");
            }
        }
    }

    /// The loglet leaves the chain while it is being sealed. Its requests are held back from then
    /// on, so the extend is answered from the chain.
    #[test]
    fn an_extend_is_answered_when_its_loglet_leaves_the_chain() {
        let mut vl = primed(&v7());
        let extend = VirtualRequest::Extend {
            after: LogletId::new(3),
            new: dcfg(),
        };
        let out = call(&mut vl, 1, extend, SEC);
        let id = chain_reads(&out).first().copied().unwrap();
        let out = vl.receive(chain_reply(id, &v7(), SEC), at(SEC));
        assert!(!loglet_requests(&out).is_empty(), "{out:?}");
        let out = vl.tick(at(31 * SEC));
        let id = chain_reads(&out).first().copied().unwrap();
        let out = vl.receive(chain_reply(id, &v10(), 31 * SEC), at(31 * SEC));
        let version = v10().version();
        let extended = VirtualResult::Extend(ExtendResult::AlreadyExtended { version });
        assert_eq!(answers(&out), vec![(CallId::new(1), extended)]);
    }
}
