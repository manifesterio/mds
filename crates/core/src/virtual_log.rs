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
use crate::{
    CallId, CasLoglet, Chain, ChainVersion, DataEntry, EncodedEntry, ListLimit, LogPos,
    LogletConfig, LogletId, ReplicaId, ReqId, StoreRequest, StoreResponse, StoredChain,
};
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
    /// The segment that was read ends at `next`: ask again from `next`, which the newer chain
    /// places in the following segment.
    SegmentEnd { next: LogPos },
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
}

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

/// Where a routed call (an append, a read or a tail check) is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteStep {
    /// No chain is cached yet; it is being read.
    LoadingChain,
    /// Sent to `loglet`; waiting for its answer.
    Asking { loglet: LogletId },
    /// `sealed` answered that it is closed. The chain is read again until its tail is a
    /// different loglet, then the call goes there. The caller sees nothing but a longer wait.
    AwaitingChain { sealed: LogletId },
}

/// The append that is in progress.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppendState {
    pub call: CallId,
    pub entry: EncodedEntry,
    pub step: RouteStep,
}

/// What a read-role call asks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadKind {
    Tail,
    Next { from: LogPos, limit: ListLimit },
}

/// The read or tail check that is in progress.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadState {
    pub call: CallId,
    pub kind: ReadKind,
    pub step: RouteStep,
}

/// The steps of one admin's extend. Seal, read, build, write is the happy path; the last step
/// is where a conflict or an unknown outcome is settled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExtendStep {
    /// No chain is cached yet; reading it to find `after`.
    Loading { req: ReqId },
    /// Sealing `after` and waiting for the end position. Sealing a loglet that is already
    /// sealed answers the same end, so this step can be run again after a crash.
    Sealing,
    /// `after` is sealed at `end`. Reading the chain record to get its current version.
    Reading { end: LogPos, req: ReqId },
    /// Writing `next` (the chain read, extended at `end`) over the record `base`. `next` is a
    /// pure function of `base`, `new` and `end`, so every admin that reads the same record
    /// builds the same chain.
    Writing {
        end: LogPos,
        base: StoredChain,
        next: Chain,
        req: ReqId,
    },
    /// The write was refused (version mismatch) or its outcome is unknown. Reading the record
    /// again to decide, by comparing contents and never by guessing: if it equals `attempt` or
    /// holds the requested extension, the call is done; if it is still the record that was
    /// written over, write again; otherwise the chain has moved on.
    Deciding {
        end: LogPos,
        attempt: Chain,
        req: ReqId,
    },
}

/// The extend that is in progress.
///
/// A crash loses this state, and a rerun of the same `Extend` reaches the same outcome because
/// everything that matters is in the stores. The seal marker is in the loglet and sealing again
/// answers the same end. The chain write is deterministic and `Deciding` recognises its own
/// result by content. The rerun starts at `Loading` or `Sealing` and ends in `Extended` or
/// `AlreadyExtended`, whether the crashed run died before the seal, between seal and write, or
/// after the write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtendState {
    pub call: CallId,
    pub after: LogletId,
    pub new: LogletConfig,
    pub step: ExtendStep,
}

/// A read of the chain record that refreshes the cache, in flight.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refresh {
    pub req: ReqId,
    /// Ticks since the read was sent.
    pub waited: u32,
}

/// The virtual log state machine. A fresh value is the whole state after a crash.
#[derive(Debug)]
pub struct VirtualLog {
    replica: ReplicaId,
    next_req: u64,
    cached: Option<StoredChain>,
    loglets: BTreeMap<LogletId, CasLoglet>,
    append: Option<AppendState>,
    read: Option<ReadState>,
    extend: Option<ExtendState>,
    refresh: Option<Refresh>,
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
            refresh: None,
        }
    }
    pub const fn replica(&self) -> ReplicaId {
        self.replica
    }
    /// The id the next chain store call will carry.
    pub const fn next_req(&self) -> ReqId {
        ReqId::new(self.replica, self.next_req)
    }
    /// The newest chain this replica has read, with the token it was read at. `None` until the
    /// first read after a start.
    pub fn cached(&self) -> Option<&StoredChain> {
        self.cached.as_ref()
    }
    /// The loglet machine for a segment, once the segment has been used.
    pub fn loglet(&self, id: LogletId) -> Option<&CasLoglet> {
        self.loglets.get(&id)
    }
    pub fn appending(&self) -> Option<&AppendState> {
        self.append.as_ref()
    }
    pub fn reading(&self) -> Option<&ReadState> {
        self.read.as_ref()
    }
    pub fn extending(&self) -> Option<&ExtendState> {
        self.extend.as_ref()
    }
    pub fn refreshing(&self) -> Option<&Refresh> {
        self.refresh.as_ref()
    }
    /// No call is in progress and no chain read is outstanding.
    pub fn is_idle(&self) -> bool {
        self.append.is_none()
            && self.read.is_none()
            && self.extend.is_none()
            && self.refresh.is_none()
    }
}
