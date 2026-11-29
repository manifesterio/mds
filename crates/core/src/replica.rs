//! The replica: one process's view of a table. It wraps a [`VirtualLog`] as a nested state
//! machine, applies the log to a [`KvState`], batches submitted transactions into log
//! entries, and answers reads.
//!
//! Message flow: a client sends [`ReplicaMsg::Call`] and gets [`ReplicaMsg::Done`] with the
//! same call id. The replica drives its `VirtualLog` by direct calls; whatever that log sends
//! to the chain store or a loglet store leaves as [`ReplicaMsg::Log`] to
//! [`ReplicaDest::Log`], and the stores' replies come back the same way.
// Private state is declared with its types and read by the code that drives it.
#![allow(dead_code)]
use crate::{
    BatchId, BoundsError, CallId, ExtendResult, Instant, Key, KvState, LogPos, LogletConfig,
    LogletId, MAX_OPS_PER_TXN, ReadConsistency, ReplicaId, Txn, TxnId, TxnOutcome, Value, Version,
    VirtualDest, VirtualLog, VirtualMsg, check_len,
};
use std::collections::{BTreeMap, VecDeque};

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
    /// Admin: extend the log's chain; passed to the nested log unchanged.
    Extend { after: LogletId, new: LogletConfig },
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
    Extend(ExtendResult),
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

/// Where one submitted transaction is on its way to being answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Queued,
    /// In the entry being appended.
    InFlight,
    /// Appended at this position; waiting to be applied locally.
    Appended(LogPos),
}

/// The caller to answer for a pending transaction. A retry with the same id replaces `caller`,
/// so the answer goes to the newest asker and the transaction is never queued twice. The
/// earlier caller is not answered by this replica.
#[derive(Clone, Copy, Debug)]
struct Waiter {
    caller: CallId,
    stage: Stage,
}

/// The one append in flight.
#[derive(Clone, Copy, Debug)]
struct InFlight {
    batch: BatchId,
    call: CallId,
}

/// Group commit: transactions queue while an append is in flight, and the next entry takes as
/// many as fit under the entry limits. The first queued transaction always goes in.
#[derive(Debug)]
struct Batcher {
    next_seq: u64,
    queue: VecDeque<Txn>,
    in_flight: Option<InFlight>,
    /// Every transaction that has been accepted and not yet answered, by id.
    waiters: BTreeMap<TxnId, Waiter>,
}

/// What a waiting read needs before it can be served.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Gate {
    /// The tail check has not answered yet.
    Tail,
    /// Applied position must be above this one.
    Applied(LogPos),
}

/// A read held until its gate opens.
#[derive(Clone, Debug)]
struct HeldRead {
    call: CallId,
    keys: Vec<Key>,
    /// `Get` answers `Got`; `TransactGet` answers `GotMany`.
    single: bool,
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
}

impl Replica {
    /// A replica over `log`; its id is the log's.
    pub fn new(log: VirtualLog) -> Self {
        Self {
            log,
            kv: KvState::default(),
            batcher: Batcher {
                next_seq: 0,
                queue: VecDeque::new(),
                in_flight: None,
                waiters: BTreeMap::new(),
            },
            held: VecDeque::new(),
            role: ReadRole::Idle,
            next_call: 0,
        }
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
    /// Reads waiting for a tail check or a position.
    pub fn waiting_reads(&self) -> usize {
        self.held.len()
    }
}
