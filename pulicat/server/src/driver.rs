//! The driver: runs one `Replica` and everything it needs from the outside world.
//!
//! One task owns the replica. It reads [`Event`]s from a single channel, one at a time:
//!
//! - `Call`: a client request with a responder. The driver gives it a fresh `CallId`, remembers
//!   the responder under that id, and feeds `ReplicaMsg::Call` to the replica.
//! - `Store`: the result of a store call, already wrapped as `ReplicaMsg::Log(FromMeta ..)` or
//!   `ReplicaMsg::Log(FromLoglet ..)`; it is fed to the replica unchanged.
//! - `Tick`: sent by a timer every `tick` interval; the driver calls `Replica::tick`.
//! - `Loaded`: the result of a reload. After every event the driver asks the replica whether the
//!   log below its position was trimmed (`needs_reload`). If so, and a snapshot store is set, it
//!   starts one task that loads the published snapshot; the replica refuses every call meanwhile.
//!   When the state arrives the driver replaces the replica with `Replica::from_state` over a
//!   new virtual log with a new random replica id, so store answers meant for the old replica
//!   are ignored.
//!
//! Each step returns an outbox, and every message in it is routed by its destination:
//!
//! - `ReplicaDest::Caller` with `ReplicaMsg::Done { call, result }`: the responder stored under
//!   `call` is removed and sent `result`.
//! - `ReplicaDest::Log(VirtualDest::Meta)` with `ToMeta { id, req }`: the request runs on the
//!   meta store in a spawned task, whose result comes back as `Event::Store(Log(FromMeta ..))`.
//! - `ReplicaDest::Log(VirtualDest::Loglet(config))` with `ToLoglet { loglet, id, req }`: the
//!   same, on the store for `config`, answered as `FromLoglet { loglet, id, resp }`. A config
//!   with no adapter (a backend other than the one the process runs) is answered at once with the backend-unavailable error, so
//!   the core retries and the problem shows up as `UNAVAILABLE` to clients.
//!
//! The replica never waits on a store, and the driver never inspects a message beyond routing it.
//!
//! Metrics. Each store call is timed in its task and recorded when its answer arrives. Every
//! tick sets the gauges from what the driver holds and adds the time it spent handling events;
//! every sweep sets the process's memory (see [`crate::telemetry`]).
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
use crate::env::ReplicaIds;
use crate::snapshots::{LOAD_ATTEMPTS, LOAD_BACKOFF, Snapshots, load_current, read_chain};
use crate::stores::{AnyStore, Stores, backend_unavailable};
use crate::telemetry::{DriverMetrics, StoreCall, Telemetry};
use pulicat_core::{
    CHAIN_MAX_AGE_NANOS, CallId, Instant, KvState, Outbox, Replica, ReplicaDest, ReplicaId,
    ReplicaMsg, ReplicaRequest, ReplicaResult, StateMachine, StoreRequest, StoreResponse, Timed,
    VirtualDest, VirtualLog, VirtualMsg,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tonic::Status;
use tracing::Instrument;

/// Capacity of the event channel. When it is full, new calls are refused with
/// [`CallError::Overloaded`].
pub const EVENT_QUEUE: usize = 8192;

/// How long a responder may wait for its answer.
pub const RESPONDER_TTL: Duration = Duration::from_secs(30);

/// How long a failed reload waits before the driver tries again.
const RELOAD_PAUSE: Duration = Duration::from_secs(5);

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
    /// A store's reply for the nested log: `ReplicaMsg::Log` carrying `FromMeta` or `FromLoglet`,
    /// with how the call went.
    Store(ReplicaMsg, StoreCall),
    /// The timer fired.
    Tick,
    /// A reload finished: the state to continue from, or `None` when it failed.
    Loaded(Option<KvState>),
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
    fn from(error: CallError) -> Self {
        Status::unavailable(match error {
            CallError::Overloaded => "the replica's request queue is full",
            CallError::Closed => "the server is shutting down",
            CallError::Abandoned => "the request was dropped before it was answered",
        })
    }
}

/// How the services reach the driver. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Handle {
    events: mpsc::Sender<Event>,
    telemetry: Arc<Telemetry>,
}

impl Handle {
    /// The metrics the services record for this server.
    pub fn telemetry(&self) -> &Telemetry {
        &self.telemetry
    }

    /// Asks the driver to tick now, in addition to its timer.
    pub fn tick(&self) {
        let _ = self.events.try_send(Event::Tick);
    }

    /// Sends `req` to the driver and waits for its answer. Does not wait for room in the queue.
    pub async fn call(&self, req: ReplicaRequest) -> Result<ReplicaResult, CallError> {
        let (reply, answer) = oneshot::channel();
        self.events
            .try_send(Event::Call { req, reply })
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => {
                    self.telemetry.event_queue_full.increment(1);
                    CallError::Overloaded
                }
                mpsc::error::TrySendError::Closed(_) => CallError::Closed,
            })?;
        answer.await.map_err(|_| CallError::Abandoned)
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

/// The task that owns the replica.
#[derive(Debug)]
pub struct Driver {
    replica: pulicat_core::Replica,
    clock: Clock,
    stores: Stores,
    tick: Duration,
    events: mpsc::Receiver<Event>,
    /// Lets the timer and the store tasks report back without keeping the channel open: the
    /// driver stops once every `Handle` is gone.
    events_tx: mpsc::WeakSender<Event>,
    responders: BTreeMap<CallId, Responder>,
    next_call: u64,
    ticks_since_sweep: u32,
    snapshots: Option<Snapshots>,
    /// How old the replica's copy of the chain may get before it reads it again, in nanoseconds.
    chain_max_age: u64,
    ids: ReplicaIds,
    /// True while a reload task runs, or when there is nothing to reload from.
    reloading: bool,
    metrics: DriverMetrics,
    /// Time spent handling events since the last tick.
    busy: Duration,
    /// The client service's request slots, to report how many are taken.
    requests: Option<Arc<Semaphore>>,
    /// How long one store request may take; a failed call that took this long timed out.
    store_timeout: Duration,
}

/// Where to send the answer of one call.
#[derive(Debug)]
struct Responder {
    reply: oneshot::Sender<ReplicaResult>,
    deadline: tokio::time::Instant,
}

impl Driver {
    /// A driver over a fresh replica with id `replica`, and the handle that reaches it.
    pub fn new(replica: ReplicaId, stores: Stores, tick: Duration) -> (Self, Handle) {
        let (events_tx, events) = mpsc::channel(EVENT_QUEUE);
        let telemetry = Arc::new(Telemetry::new(&stores.factory.virtual_table));
        let driver = Self {
            replica: Replica::new(VirtualLog::new(replica)),
            clock: Clock::start(),
            stores,
            tick,
            events,
            events_tx: events_tx.downgrade(),
            responders: BTreeMap::new(),
            next_call: 0,
            ticks_since_sweep: 0,
            snapshots: None,
            chain_max_age: CHAIN_MAX_AGE_NANOS,
            ids: ReplicaIds::random(),
            reloading: false,
            metrics: DriverMetrics::new(&telemetry),
            busy: Duration::ZERO,
            requests: None,
            store_timeout: Duration::MAX,
        };
        let handle = Handle {
            events: events_tx,
            telemetry,
        };
        (driver, handle)
    }

    /// The same driver, reporting how many of `requests`, the client service's request slots,
    /// are taken.
    #[must_use]
    pub fn with_requests(mut self, requests: Arc<Semaphore>) -> Self {
        self.requests = Some(requests);
        self
    }

    /// The same driver, recording a failed store call that took `timeout` or longer as timed out.
    #[must_use]
    pub fn with_store_timeout(mut self, timeout: Duration) -> Self {
        self.store_timeout = timeout;
        self
    }

    /// The same driver drawing the ids of its replicas from `ids`.
    #[must_use]
    pub fn with_ids(mut self, ids: ReplicaIds) -> Self {
        self.ids = ids;
        self
    }

    /// The same driver, reloading its replica from snapshots in `snapshots` whenever the replica
    /// falls behind the trimmed log.
    #[must_use]
    pub fn with_snapshots(mut self, snapshots: Snapshots) -> Self {
        self.snapshots = Some(snapshots);
        self
    }

    /// The same driver whose replica reads the chain again once its copy is `age` old. This
    /// bounds how long a replica that stopped applying can go on without noticing that the log
    /// below it was trimmed.
    #[must_use]
    pub fn with_chain_max_age(mut self, age: Duration) -> Self {
        self.chain_max_age = u64::try_from(age.as_nanos()).unwrap_or(u64::MAX);
        self.replica = self.fresh_replica(KvState::default());
        self
    }

    /// A replica over a new virtual log with a new id, starting from `kv`.
    fn fresh_replica(&self, kv: KvState) -> Replica {
        let log = VirtualLog::new(self.ids.next()).with_chain_max_age(self.chain_max_age);
        Replica::from_state(log, kv)
    }

    /// The same driver, starting from `kv` instead of an empty state.
    #[must_use]
    pub fn with_state(mut self, kv: KvState) -> Self {
        self.replica = self.fresh_replica(kv);
        self
    }

    /// Runs until every `Handle` is dropped. Spawns the timer, then loops over events.
    pub async fn run(mut self) {
        tokio::spawn(timer(self.events_tx.clone(), self.tick));
        while let Some(event) = self.events.recv().await {
            let started = tokio::time::Instant::now();
            self.on_event(event);
            if self.replica.needs_reload() && !self.reloading {
                self.start_reload();
            }
            self.busy += started.elapsed();
        }
    }

    fn on_event(&mut self, event: Event) {
        let now = self.clock.now();
        let outbox = match event {
            Event::Call { req, reply } => {
                let call = CallId::new(self.next_call);
                self.next_call = self.next_call.wrapping_add(1);
                let deadline = tokio::time::Instant::now() + RESPONDER_TTL;
                self.responders.insert(call, Responder { reply, deadline });
                self.replica.receive(ReplicaMsg::Call { call, req }, now)
            }
            Event::Store(msg, call) => {
                self.metrics.store_call(&call);
                self.replica.receive(msg, now)
            }
            Event::Loaded(state) => {
                self.reloading = false;
                if let Some(kv) = state {
                    let keys = kv.iter().count();
                    self.metrics.replaced(&self.replica);
                    self.replica = self.fresh_replica(kv);
                    tracing::info!(keys, "reloaded from a snapshot");
                }
                return;
            }
            Event::Tick => {
                self.ticks_since_sweep += 1;
                if self.ticks_since_sweep >= SWEEP_EVERY_TICKS {
                    self.ticks_since_sweep = 0;
                    self.sweep();
                    self.metrics.memory();
                }
                let (requests, busy) = (self.requests.as_deref(), std::mem::take(&mut self.busy));
                self.metrics
                    .tick(&self.replica, now, self.events.len(), requests, busy);
                self.replica.tick(now)
            }
        };
        self.route(outbox);
    }

    /// Delivers `Done` messages to responders and starts store calls, one spawned task each.
    fn route(&mut self, outbox: Outbox<ReplicaMsg, ReplicaDest>) {
        for (msg, dest) in outbox {
            match (dest, msg) {
                (ReplicaDest::Caller, ReplicaMsg::Done { call, result }) => {
                    if let Some(responder) = self.responders.remove(&call) {
                        // A closed receiver means the client left; there is nobody to tell.
                        let _ = responder.reply.send(result);
                    }
                }
                (
                    ReplicaDest::Log(VirtualDest::Meta),
                    ReplicaMsg::Log(VirtualMsg::ToMeta { id, req }),
                ) => {
                    let store = Some(Arc::clone(&self.stores.meta));
                    let reply = move |resp| VirtualMsg::FromMeta { id, resp };
                    self.spawn_call("meta", store, req, reply);
                }
                (
                    ReplicaDest::Log(VirtualDest::Loglet(config)),
                    ReplicaMsg::Log(VirtualMsg::ToLoglet { loglet, id, req }),
                ) => {
                    let store = self.stores.for_loglet(&config);
                    self.spawn_call("log", store, req, move |resp| VirtualMsg::FromLoglet {
                        loglet,
                        id,
                        resp,
                    });
                }
                // The replica sends nothing else.
                _ => {}
            }
        }
    }

    /// Runs `req` on `store`, the `meta` or a `log` store, in its own task and reports the answer,
    /// wrapped by `reply`, as an event with the call's measurements. Without a store, the answer
    /// is the backend-unavailable error.
    fn spawn_call(
        &self,
        name: &'static str,
        store: Option<Arc<AnyStore>>,
        req: StoreRequest,
        reply: impl FnOnce(Timed<StoreResponse>) -> VirtualMsg + Send + 'static,
    ) {
        let Some(events) = self.events_tx.upgrade() else {
            return;
        };
        let timeout = self.store_timeout;
        // Runs in the span of the driver, so the store's events carry its fields.
        tokio::spawn(
            async move {
                let mut call = StoreCall::start(name, &req);
                let resp = match store {
                    Some(store) => store.execute(req).await,
                    None => backend_unavailable(&req),
                };
                call.end(&resp.value, timeout);
                let _ = events
                    .send(Event::Store(ReplicaMsg::Log(reply(resp)), call))
                    .await;
            }
            .instrument(tracing::Span::current()),
        );
    }

    /// Starts the task that loads the published snapshot. Without a snapshot store there is
    /// nothing to load from: the replica stays refusing, and the error is logged once.
    fn start_reload(&mut self) {
        self.reloading = true;
        let (Some(snapshots), Some(events)) = (self.snapshots.clone(), self.events_tx.upgrade())
        else {
            tracing::error!("the log below this replica was trimmed and no snapshot store is set");
            return;
        };
        let meta = Arc::clone(&self.stores.meta);
        tracing::warn!("the log below this replica was trimmed; reloading from a snapshot");
        tokio::spawn(
            async move {
                let read = || {
                    let meta = Arc::clone(&meta);
                    async move { read_chain(&meta).await }
                };
                let loaded =
                    load_current(&*snapshots.store, read, LOAD_ATTEMPTS, LOAD_BACKOFF).await;
                let state = if let Ok(Some(kv)) = loaded {
                    Some(kv)
                } else {
                    tracing::error!(result = ?loaded.err(), "no snapshot could be loaded");
                    tokio::time::sleep(RELOAD_PAUSE).await;
                    None
                };
                let _ = events.send(Event::Loaded(state)).await;
            }
            .instrument(tracing::Span::current()),
        );
    }

    /// Drops responders whose client has gone or whose deadline has passed.
    fn sweep(&mut self) {
        let now = tokio::time::Instant::now();
        self.responders
            .retain(|_, r| !r.reply.is_closed() && r.deadline > now);
    }
}

/// Sends a tick event every `period` until the driver is gone. A tick that finds the queue full
/// is skipped.
async fn timer(events: mpsc::WeakSender<Event>, period: Duration) {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let Some(events) = events.upgrade() else {
            return;
        };
        let _ = events.try_send(Event::Tick);
    }
}
