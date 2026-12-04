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
    SegmentRef, StateMachine, StoreRequest, StoreResponse, StoredChain, Tail, chain_get_request,
};
#[cfg(feature = "planted-bugs")]
use crate::{StoreValue, chain_key, encode_chain};
use std::collections::BTreeMap;

/// What a caller asks of the virtual log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VirtualRequest {
    /// Write the entry at the next virtual position. Never fails: when the tail loglet turns
    /// out to be sealed, the entry is written to the tail of the newer chain instead.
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
    /// cached chain does not show that segment yet and is being refreshed: ask again from
    /// `next`.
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
}

/// The answer to one request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VirtualResult {
    /// The entry is durable at this virtual position.
    Appended(LogPos),
    Read(VirtualRead),
    /// The first virtual position with no entry.
    Tail(LogPos),
    Extend(ExtendResult),
    /// The call's role was already busy; this one was not started.
    Busy,
    /// The position is below the chain's first segment, or its loglet is no longer in the
    /// chain. The caller must reload from the snapshot.
    Trimmed,
}

/// A loglet store request is sent only while the cached chain was read less than this long ago.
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
    FromMeta { id: ReqId, resp: StoreResponse },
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
        resp: StoreResponse,
    },
}

/// Counts of protocol paths taken since the machine was built.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VirtualStats {
    /// Appends sent again, to a newer tail, after their loglet answered `Sealed`.
    pub moved: u64,
    /// Chain reads started because a call was waiting for a newer chain.
    pub polls: u64,
    /// Chain reads sent again because no reply came or the reply was an error.
    pub reasked: u64,
    /// Chain writes sent.
    pub chain_writes: u64,
    /// Chain writes that were refused or had no definite answer, so the record was read again.
    pub decided: u64,
    /// Chain writes the store refused because the record had changed since it was read.
    pub mismatched: u64,
    /// Loglet listings that went on to another page because the page was not exhausted.
    pub paged_on: u64,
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
    Waiting {
        sealed: Option<LogletId>,
    },
    Asking,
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
    /// Reading the chain to see whether `after` is still the tail.
    Loading,
    /// Waiting for the seal of `after`.
    Sealing,
    /// `after` is sealed at `end`; reading the chain to build and write the next one.
    Reading { end: LogPos },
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
        out.push((VirtualMsg::ToMeta { id, req }, VirtualDest::Meta));
        Pending {
            id,
            waited: 0,
            errored: false,
        }
    }

    /// Starts a fresh read of the chain record; a reply to an earlier one is then ignored.
    fn read_chain(&mut self, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        self.chain_read = Some(self.ask_meta(chain_get_request(), out));
    }

    fn learn(&mut self, found: &StoredChain) {
        if self
            .cached
            .as_ref()
            .is_none_or(|c| found.chain().version() > c.chain().version())
        {
            self.cached = Some(found.clone());
        }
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

    /// The loglet `sealed` is closed: its call waits for a chain whose tail is another loglet.
    fn wait_for_chain(
        &mut self,
        append: bool,
        sealed: LogletId,
        out: &mut Outbox<VirtualMsg, VirtualDest>,
    ) {
        if let Some(r) = self.role(append) {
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
            LogletResult::Append(AppendResult::Sealed { .. }) => self.wait_for_chain(true, id, out),
            LogletResult::Tail(Tail::Open { next }) if self.read.is_some() => {
                self.reply_role(false, VirtualResult::Tail(next), out);
            }
            LogletResult::Tail(Tail::Sealed { .. }) if self.read.is_some() => {
                self.wait_for_chain(false, id, out);
            }
            // No read is waiting, so this answers the extend's own tail check.
            LogletResult::Tail(Tail::Open { next: end } | Tail::Sealed { end }) => {
                self.sealed_at(end, out);
            }
            LogletResult::Read(ReadResult::Entries(entries)) => {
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
        ex.step = ExtendStep::Reading { end };
        self.read_chain(out);
    }

    /// Sends each waiting call whose chain is new enough.
    fn advance(&mut self, now: Instant, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        for append in [true, false] {
            let Some(mut r) = self.role(append).take() else {
                continue;
            };
            let seg = match r.step {
                Step::Waiting { sealed } => self.seg_for(&r.op).filter(|s| Some(s.id) != sealed),
                Step::Asking => None,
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
            if matches!(r.step, Step::Waiting { sealed: Some(_) }) && append {
                bump(&mut self.stats.moved);
            }
            r.step = Step::Asking;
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
                        step: ExtendStep::Loading,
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
        let chain = found.chain();
        let version = chain.version();
        #[cfg(feature = "planted-bugs")]
        if let (Some(next), ExtendStep::Reading { end }) = (
            self.stale
                .take()
                .filter(|s| s.version() >= chain.version() && s != chain),
            &ex.step,
        ) {
            let end = *end;
            if let Ok(bytes) = encode_chain(&next)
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
        }
        let result = if !matches!(ex.step, ExtendStep::Loading | ExtendStep::Reading { .. }) {
            self.extend = Some(ex);
            return;
        } else if chain.holds_extension(ex.after, &ex.new) {
            Some(ExtendResult::AlreadyExtended { version })
        } else if chain.tail().loglet() != ex.after {
            Some(ExtendResult::Diverged { version })
        } else {
            None
        };
        if let Some(result) = result {
            return Self::done(ex.call, VirtualResult::Extend(result), out);
        }
        if let ExtendStep::Reading { end } = ex.step {
            let built = chain.extended(ex.new.clone(), end).ok();
            let req = built
                .as_ref()
                .and_then(|next| found.replace_request(next).ok());
            let (Some(next), Some(req)) = (built, req) else {
                return Self::done(ex.call, VirtualResult::Extend(ExtendResult::Exhausted), out);
            };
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
            ex.step = ExtendStep::Reading { end };
            bump(&mut self.stats.decided);
            self.read_chain(out);
        }
    }

    fn on_meta(
        &mut self,
        id: ReqId,
        resp: StoreResponse,
        now: Instant,
        out: &mut Outbox<VirtualMsg, VirtualDest>,
    ) {
        if self.chain_read.as_ref().is_some_and(|p| p.id == id) {
            let found = match resp {
                StoreResponse::Get(Ok(Some(stored))) => StoredChain::from_stored(&stored).ok(),
                _ => None,
            };
            let Some(found) = found else {
                if let Some(p) = self.chain_read.as_mut() {
                    p.errored = true;
                }
                return;
            };
            self.chain_read = None;
            self.learn(&found);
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
        if let StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(token))) = resp {
            let version = next.version();
            let call = *call;
            let written = StoredChain::new(next.clone(), token);
            self.learn(&written);
            self.extend = None;
            let result = ExtendResult::Extended { version };
            Self::done(call, VirtualResult::Extend(result), out);
        } else {
            let refused = PutIfVersionOutcome::VersionMismatch;
            if matches!(resp, StoreResponse::PutIfVersion(Ok(o)) if o == refused) {
                bump(&mut self.stats.mismatched);
            }
            self.extend_decide(out);
        }
    }

    fn tick_chain(&mut self, out: &mut Outbox<VirtualMsg, VirtualDest>) {
        let due = self.chain_read.as_mut().map(|p| (p.due(), p.errored));
        match due {
            Some((true, errored)) => {
                if !errored {
                    bump(&mut self.stats.reasked);
                }
                self.read_chain(out);
            }
            Some(_) => {}
            None => {
                let waiting = [&self.append, &self.read]
                    .into_iter()
                    .flatten()
                    .any(|r| matches!(r.step, Step::Waiting { .. }));
                if waiting {
                    self.poll(out);
                }
            }
        }
        if let Some(Extend {
            step: ExtendStep::Writing { ask, .. },
            ..
        }) = self.extend.as_mut()
            && ask.due()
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
        match msg {
            VirtualMsg::Call { call, req } => self.start_call(call, req, now, &mut out),
            VirtualMsg::FromMeta { id, resp } => self.on_meta(id, resp, now, &mut out),
            VirtualMsg::FromLoglet { loglet, id, resp } => {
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
