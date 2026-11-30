//! The driver: runs one `Replica` and everything it needs from the outside world.
//!
//! One task owns the replica. It reads [`Event`]s from a single channel, one at a time:
//!
//! - `Call`: a client request with a responder. The driver gives it a fresh `CallId`, remembers
//!   the responder under that id, and feeds `ReplicaMsg::Call` to the replica.
//! - `Store`: the result of a store call, already wrapped as `ReplicaMsg::Log(FromMeta ..)` or
//!   `ReplicaMsg::Log(FromLoglet ..)`; it is fed to the replica unchanged.
//! - `Tick`: sent by a timer every `tick` interval; the driver calls `Replica::tick`.
//!
//! Each step returns an outbox, and every message in it is routed by its destination:
//!
//! - `ReplicaDest::Caller` with `ReplicaMsg::Done { call, result }`: the responder stored under
//!   `call` is removed and sent `result`.
//! - `ReplicaDest::Log(VirtualDest::Meta)` with `ToMeta { id, req }`: the request runs on the
//!   meta store in a spawned task, whose result comes back as `Event::Store(Log(FromMeta ..))`.
//! - `ReplicaDest::Log(VirtualDest::Loglet(config))` with `ToLoglet { loglet, id, req }`: the
//!   same, on the store for `config`, answered as `FromLoglet { loglet, id, resp }`. A config
//!   with no adapter (S3, Postgres) is answered at once with the backend-unavailable error, so
//!   the core retries and the problem shows up as `UNAVAILABLE` to clients.
//!
//! The replica never waits on a store, and the driver never inspects a message beyond routing it.
//!
//! Time. The replica takes `Instant` nanoseconds. The driver reads a monotonic clock
//! (`tokio::time::Instant`) and passes the nanoseconds elapsed since the driver was created.
//!
//! Tick interval. A tick is what makes the replica poll the log for new entries and flush its
//! batch, so the interval bounds how stale a `STALE` read can be and how long a queued
//! transaction waits when no append is in flight. The default is 50 ms (20 consistent queries
//! per second per replica), settable with `PULICAT_TICK_MILLIS`.
//!
//! Responders that are never answered. A responder is dropped from the map, without an answer,
//! in three cases, checked every [`SWEEP_EVERY_TICKS`] ticks:
//!
//! - the client went away: the request future was dropped, so the receiving end is closed;
//! - [`RESPONDER_TTL`] has passed since the call arrived. The replica answers every read within
//!   10 s; a call still unanswered after this longer time was replaced by a retry with the same
//!   `txn_id` (the replica answers only the newest asker) or lost;
//! - the driver stops.
//!
//! A dropped responder makes the waiting handler get [`CallError::Abandoned`], which is
//! `UNAVAILABLE`. For a submit that is safe, because the client retries with the same `txn_id`.
#![allow(dead_code, clippy::unused_async)]

use pulicat_adapters::DynamoStore;
use pulicat_core::{
    CallId, Instant, LogletConfig, ReplicaId, ReplicaMsg, ReplicaRequest, ReplicaResult,
    StoreRequest, StoreResponse, TableName,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tonic::Status;

/// Capacity of the event channel. When it is full, new calls are refused with
/// [`CallError::Overloaded`].
pub const EVENT_QUEUE: usize = 8192;

/// How long a responder may wait for its answer.
pub const RESPONDER_TTL: Duration = Duration::from_secs(30);

/// How many ticks pass between sweeps of the responder map.
pub const SWEEP_EVERY_TICKS: u32 = 20;

/// Everything the driver task reacts to.
#[derive(Debug)]
pub enum Event {
    /// A client request, with where to send the answer.
    Call {
        req: ReplicaRequest,
        reply: oneshot::Sender<ReplicaResult>,
    },
    /// A store's reply for the nested log: `ReplicaMsg::Log` carrying `FromMeta` or `FromLoglet`.
    Store(ReplicaMsg),
    /// The timer fired.
    Tick,
}

/// Why a call produced no `ReplicaResult`. All of them are `UNAVAILABLE`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallError {
    /// The event queue is full.
    Overloaded,
    /// The driver has stopped.
    Closed,
    /// The responder was dropped unanswered (see the module comment).
    Abandoned,
}

impl From<CallError> for Status {
    fn from(_error: CallError) -> Self {
        todo!()
    }
}

/// How the services reach the driver. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Handle {
    events: mpsc::Sender<Event>,
}

impl Handle {
    /// Sends `req` to the driver and waits for its answer. Does not wait for room in the queue.
    pub async fn call(&self, _req: ReplicaRequest) -> Result<ReplicaResult, CallError> {
        let _ = &self.events;
        todo!()
    }
}

/// Converts the monotonic clock to core time.
#[derive(Clone, Copy, Debug)]
pub struct Clock {
    start: tokio::time::Instant,
}

impl Clock {
    /// A clock whose zero is now.
    pub fn start() -> Self {
        Self {
            start: tokio::time::Instant::now(),
        }
    }

    /// Nanoseconds since the clock started, saturating at `u64::MAX`.
    pub fn now(&self) -> Instant {
        Instant::new(u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX))
    }
}

/// A random id for this run of the process. Uses the `getrandom` crate (operating-system
/// randomness, 16 bytes).
pub fn random_replica_id() -> ReplicaId {
    todo!()
}

/// One backend client. A new backend is a new variant, and the compiler then lists every
/// place to handle it.
#[derive(Clone, Debug)]
pub enum AnyStore {
    Dynamo(DynamoStore),
}

impl AnyStore {
    /// Runs `req` and wraps the result as the matching response.
    pub async fn execute(&self, _req: StoreRequest) -> StoreResponse {
        todo!()
    }
}

/// The stores the replica's log talks to: the meta store, and one store per loglet config,
/// built the first time the config is seen.
#[derive(Debug)]
pub struct Stores {
    pub meta: Arc<AnyStore>,
    pub loglets: BTreeMap<LogletConfig, Arc<AnyStore>>,
    /// Builds the store for a config that is not in `loglets` yet.
    pub factory: StoreFactory,
}

/// Builds loglet stores that share one client and one virtual table.
#[derive(Clone, Debug)]
pub struct StoreFactory {
    pub client: pulicat_adapters::DynamoClient,
    pub virtual_table: pulicat_core::VirtualTableId,
}

impl Stores {
    /// The store for `config`; `None` for a backend with no adapter.
    pub fn for_loglet(&mut self, _config: &LogletConfig) -> Option<Arc<AnyStore>> {
        todo!()
    }
}

/// Creates the chain record, holding one loglet in `first_loglet_table`, if it does not exist.
/// Run once before serving; when another process created it first, that record stands.
pub async fn bootstrap(_meta: &AnyStore, _first_loglet_table: &TableName) -> Result<(), Status> {
    todo!()
}

/// The task that owns the replica.
#[derive(Debug)]
pub struct Driver {
    replica: pulicat_core::Replica,
    clock: Clock,
    stores: Stores,
    tick: Duration,
    events: mpsc::Receiver<Event>,
    /// Sender for the timer and the store tasks to report back on.
    events_tx: mpsc::Sender<Event>,
    responders: BTreeMap<CallId, Responder>,
    next_call: u64,
    ticks_since_sweep: u32,
}

/// Where to send the answer of one call.
#[derive(Debug)]
struct Responder {
    reply: oneshot::Sender<ReplicaResult>,
    deadline: tokio::time::Instant,
}

impl Driver {
    /// A driver over a fresh replica with id `replica`, and the handle that reaches it.
    pub fn new(_replica: ReplicaId, _stores: Stores, _tick: Duration) -> (Self, Handle) {
        todo!()
    }

    /// Runs until every `Handle` is dropped. Spawns the timer, then loops over events.
    pub async fn run(self) {
        todo!()
    }

    fn on_event(&mut self, _event: Event) {
        todo!()
    }

    /// Delivers `Done` messages to responders and starts store calls, one spawned task each.
    fn route(&mut self, _outbox: pulicat_core::Outbox<ReplicaMsg, pulicat_core::ReplicaDest>) {
        todo!()
    }

    /// Drops responders whose client has gone or whose deadline has passed.
    fn sweep(&mut self) {
        todo!()
    }
}
