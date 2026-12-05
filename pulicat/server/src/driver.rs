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
use crate::env::{DynStore, Injected, ReplicaIds};
use crate::snapshots::{LOAD_ATTEMPTS, LOAD_BACKOFF, Snapshots, load_current, read_chain};
use pulicat_adapters::{
    DynamoClient, DynamoStore, PostgresClient, PostgresStore, S3Endpoint, S3Store, connect_s3,
};
use pulicat_core::{
    CHAIN_MAX_AGE_NANOS, CallId, Chain, Instant, KvState, LogletConfig, Outbox, PutIfAbsentOutcome,
    ReadError, Replica, ReplicaDest, ReplicaId, ReplicaMsg, ReplicaRequest, ReplicaResult,
    StateMachine, StoreKey, StoreRequest, StoreResponse, TrimError, TrimStore, VirtualDest,
    VirtualLog, VirtualMsg, WriteError, chain_create_request,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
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
    /// A store's reply for the nested log: `ReplicaMsg::Log` carrying `FromMeta` or `FromLoglet`.
    Store(ReplicaMsg),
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
}

impl Handle {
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
                mpsc::error::TrySendError::Full(_) => CallError::Overloaded,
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

/// A random id for this run of the process. Uses the `getrandom` crate (operating-system
/// randomness, 16 bytes).
///
/// # Panics
/// If the operating system cannot provide random bytes.
pub fn random_replica_id() -> ReplicaId {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).expect("the operating system provides random bytes");
    ReplicaId::new(u128::from_le_bytes(bytes))
}

/// One backend client. A new backend is a new variant, and the compiler then lists every
/// place to handle it.
#[derive(Clone, Debug)]
pub enum AnyStore {
    Dynamo(DynamoStore),
    Postgres(PostgresStore),
    S3(S3Store),
    /// A store the caller supplied.
    Injected(Arc<dyn DynStore>),
}

impl AnyStore {
    /// Runs `req` and wraps the result as the matching response.
    pub async fn execute(&self, req: StoreRequest) -> StoreResponse {
        match self {
            Self::Dynamo(store) => pulicat_adapters::execute(store, req).await,
            Self::Postgres(store) => pulicat_adapters::execute(store, req).await,
            Self::S3(store) => pulicat_adapters::execute(store, req).await,
            Self::Injected(store) => store.execute(req).await,
        }
    }

    /// Deletes the slot keys of one loglet from `from` through `to`.
    pub async fn delete_run(&self, from: StoreKey, to: StoreKey) -> Result<(), TrimError> {
        match self {
            Self::Dynamo(store) => TrimStore::delete_run(store, from, to).await,
            Self::Postgres(store) => TrimStore::delete_run(store, from, to).await,
            Self::S3(store) => TrimStore::delete_run(store, from, to).await,
            Self::Injected(store) => store.delete_run(from, to).await,
        }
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

/// The one backend client a process runs on.
#[derive(Clone, Debug)]
pub enum BackendClient {
    Dynamo(DynamoClient),
    Postgres(PostgresClient),
    /// S3 has one client per bucket; each is built when a loglet config first names its bucket.
    S3 {
        endpoint: S3Endpoint,
    },
    /// Stores the caller supplied.
    Injected(Injected),
}

/// Builds loglet stores that share one backend client and one virtual table.
#[derive(Clone, Debug)]
pub struct StoreFactory {
    pub client: BackendClient,
    pub virtual_table: pulicat_core::VirtualTableId,
}

impl BackendClient {
    /// The backend's name, as the configuration spells it.
    fn name(&self) -> &'static str {
        match self {
            Self::Dynamo(_) => "dynamo",
            Self::Postgres(_) => "postgres",
            Self::S3 { .. } => "s3",
            Self::Injected(_) => "injected",
        }
    }
}

/// The backend a loglet config names, as the configuration spells it.
fn loglet_backend_name(config: &LogletConfig) -> &'static str {
    match config {
        LogletConfig::Dynamo { .. } => "dynamo",
        LogletConfig::Postgres { .. } => "postgres",
        LogletConfig::S3 { .. } => "s3",
    }
}

impl StoreFactory {
    /// The store for the loglet `config` names, on the backend this process runs. The error says
    /// why there is none: `config` names another backend, or a table name or prefix the backend
    /// cannot hold, or an S3 bucket the endpoint cannot make a client for.
    pub fn build(&self, config: &LogletConfig) -> Result<AnyStore, String> {
        let virtual_table = self.virtual_table.clone();
        match (&self.client, config) {
            (BackendClient::Dynamo(client), LogletConfig::Dynamo { table }) => {
                DynamoStore::new(client.clone(), table.clone(), virtual_table)
                    .map(AnyStore::Dynamo)
                    .map_err(|e| format!("dynamo loglet table {table:?} cannot be used: {e}"))
            }
            (BackendClient::Postgres(client), LogletConfig::Postgres { table }) => {
                PostgresStore::new(client.clone(), table.clone(), virtual_table)
                    .map(AnyStore::Postgres)
                    .map_err(|e| format!("postgres loglet table {table:?} cannot be used: {e}"))
            }
            (BackendClient::S3 { endpoint }, LogletConfig::S3 { bucket, prefix }) => {
                let client = connect_s3(endpoint, bucket)
                    .map_err(|e| format!("s3 client for bucket {bucket:?} cannot be built: {e}"))?;
                S3Store::new(client, prefix.clone(), virtual_table)
                    .map(AnyStore::S3)
                    .map_err(|e| format!("s3 loglet prefix {prefix:?} cannot be used: {e}"))
            }
            (BackendClient::Injected(injected), config) => (injected.loglets)(config)
                .map(AnyStore::Injected)
                .ok_or_else(|| {
                    format!(
                        "loglet backend {} is not served by this process",
                        loglet_backend_name(config)
                    )
                }),
            (client, config) => Err(format!(
                "loglet backend {} is not served by this process, which runs {}",
                loglet_backend_name(config),
                client.name()
            )),
        }
    }

    /// Whether the loglet `config` names can be used: this process can build its store, and the
    /// store can be read. The read is a `get` of the slot of loglet 0, position 0, which no
    /// loglet uses; it finds nothing there, and fails when the table or bucket is missing or
    /// the backend cannot be reached. Nothing is written.
    pub async fn check(&self, config: &LogletConfig) -> Result<(), Status> {
        let store = self.build(config).map_err(Status::invalid_argument)?;
        let key = StoreKey::try_from(PROBE_KEY.to_vec())
            .map_err(|e| Status::internal(format!("the probe key is not a store key: {e:?}")))?;
        match store.execute(StoreRequest::Get { key }).await {
            StoreResponse::Get(Ok(_)) => Ok(()),
            _ => Err(Status::failed_precondition(format!(
                "the storage of the new {} loglet cannot be read (a missing bucket or table, or an \
                 unreachable backend); nothing was written",
                loglet_backend_name(config)
            ))),
        }
    }
}

/// `<loglet 0>/<position 0>`, a slot key no loglet uses: loglet ids start at 1.
const PROBE_KEY: &[u8] = b"00000000000000000000/00000000000000000000";

impl Stores {
    /// The store for `config`; `None` when this process cannot serve it: a loglet on the
    /// backend the process does not run, or with a name the backend cannot hold (under 3
    /// characters for DynamoDB, too long for PostgreSQL, a `.` or `..` segment in an S3 prefix),
    /// has no store.
    pub fn for_loglet(&mut self, config: &LogletConfig) -> Option<Arc<AnyStore>> {
        if let Some(store) = self.loglets.get(config) {
            return Some(Arc::clone(store));
        }
        let store = match self.factory.build(config) {
            Ok(store) => Arc::new(store),
            Err(reason) => {
                tracing::warn!(%reason, "loglet store cannot be built");
                return None;
            }
        };
        self.loglets.insert(config.clone(), Arc::clone(&store));
        Some(store)
    }
}

/// Creates the chain record, holding `first_loglet` as its one loglet, if it does not exist.
/// Run once before serving; when another process created it first, that record stands.
pub async fn bootstrap(meta: &AnyStore, first_loglet: LogletConfig) -> Result<(), Status> {
    let genesis = Chain::genesis(first_loglet);
    let create = chain_create_request(&genesis)
        .map_err(|e| Status::internal(format!("cannot encode the first chain: {e}")))?;
    match meta.execute(create).await {
        StoreResponse::PutIfAbsent(Ok(
            PutIfAbsentOutcome::Written(_) | PutIfAbsentOutcome::AlreadyExists,
        )) => Ok(()),
        StoreResponse::PutIfAbsent(Err(e)) => Err(Status::unavailable(format!(
            "cannot create the chain record: {e:?}"
        ))),
        other => Err(Status::internal(format!(
            "unexpected store answer: {other:?}"
        ))),
    }
}

/// The answer for a store call that cannot be made because no adapter exists for its backend.
fn backend_unavailable(req: &StoreRequest) -> StoreResponse {
    match req {
        StoreRequest::PutIfAbsent { .. } => {
            StoreResponse::PutIfAbsent(Err(WriteError::Unavailable))
        }
        StoreRequest::PutIfVersion { .. } => {
            StoreResponse::PutIfVersion(Err(WriteError::Unavailable))
        }
        StoreRequest::Get { .. } => StoreResponse::Get(Err(ReadError::Unavailable)),
        StoreRequest::ListFrom { .. } => StoreResponse::ListFrom(Err(ReadError::Unavailable)),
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
        };
        (driver, Handle { events: events_tx })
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
            self.on_event(event);
            if self.replica.needs_reload() && !self.reloading {
                self.start_reload();
            }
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
            Event::Store(msg) => self.replica.receive(msg, now),
            Event::Loaded(state) => {
                self.reloading = false;
                if let Some(kv) = state {
                    let keys = kv.iter().count();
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
                }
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
                    self.spawn_call(store, req, move |resp| VirtualMsg::FromMeta { id, resp });
                }
                (
                    ReplicaDest::Log(VirtualDest::Loglet(config)),
                    ReplicaMsg::Log(VirtualMsg::ToLoglet { loglet, id, req }),
                ) => {
                    let store = self.stores.for_loglet(&config);
                    self.spawn_call(store, req, move |resp| VirtualMsg::FromLoglet {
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

    /// Runs `req` on `store` in its own task and reports the answer, wrapped by `reply`, as an
    /// event. Without a store, the answer is the backend-unavailable error.
    fn spawn_call(
        &self,
        store: Option<Arc<AnyStore>>,
        req: StoreRequest,
        reply: impl FnOnce(StoreResponse) -> VirtualMsg + Send + 'static,
    ) {
        let Some(events) = self.events_tx.upgrade() else {
            return;
        };
        // Runs in the span of the driver, so the store's events carry its fields.
        tokio::spawn(
            async move {
                let resp = match store {
                    Some(store) => store.execute(req).await,
                    None => backend_unavailable(&req),
                };
                let _ = events
                    .send(Event::Store(ReplicaMsg::Log(reply(resp))))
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
