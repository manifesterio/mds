//! One broker process and its runs. [`start`] opens the cluster; [`Process::run`] then serves run
//! after run: each run registers, reads the live brokers, serves and keeps itself alive until it
//! ends, and the next run starts on the same listener.
use crate::config::BrokerConfig;
use crate::env::Env;
use crate::gate::ReadGate;
use crate::groups::Groups;
use crate::jobs::Jobs;
use crate::listener::{Accepted, serve};
use crate::reader::Reader;
use crate::segments::Segments;
use crate::state::BrokerState;
use crate::tls::{Tls, TlsError};
use crate::topics::ProduceTopics;
use crate::watermarks::Watermarks;
use crate::writer::{Tools, Writer};
use mds_kafka_broker_core::cluster::{BROKER_DEAD_AFTER, HEARTBEAT_INTERVAL};
use mds_kafka_broker_core::cluster::{Broker, Cluster, ClusterDefaults};
use mds_kafka_broker_core::ids::{NodeId, RunId};
use mds_kafka_broker_storage::catalog::Catalog;
use mds_kafka_broker_storage::commits::Commits;
use mds_kafka_broker_storage::files::Files;
use mds_kafka_broker_storage::garbage::Garbage;
use mds_kafka_broker_storage::groups::GroupTable;
use mds_kafka_broker_storage::kv::{Kv, StoreError};
use mds_kafka_broker_storage::log::Logs;
use mds_kafka_broker_storage::owners::Owners;
use mds_kafka_broker_storage::producer_ids::ProducerIds;
use mds_kafka_broker_storage::registry::{HeartbeatError, RegisterError, Registered};
use mds_kafka_broker_storage::registry::{Registration, Registry};
use object_store::ObjectStore;
use pulicat_proto::v1::Version;
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at, sleep, timeout, timeout_at};
use tokio_stream::Stream;

/// The pause before the cluster record is opened again.
const READY_PAUSE: Duration = Duration::from_millis(500);

/// The most calls that clients and the background jobs cause may have in progress on the connection
/// to pulicat, so that heartbeats and reads of the brokers always find room.
const CLIENT_CALLS: usize = 48;

/// A broker process that has opened its cluster. [`Process::run`] serves it.
#[derive(Debug)]
pub struct Process {
    config: BrokerConfig,
    registry: Registry,
    catalog: Catalog,
    producer_ids: Arc<ProducerIds>,
    files: Files,
    logs: Logs,
    commits: Commits,
    owners: Owners,
    garbage: Garbage,
    groups: GroupTable,
    /// The client whose calls wait for the [`CLIENT_CALLS`] slots.
    clients: Kv,
    cluster: Cluster,
    env: Env,
    tls: Option<Tls>,
    gate: ReadGate,
    fetch_gate: ReadGate,
}

/// The broker records as this process has read them: each node's version, and when a read first
/// returned it.
#[derive(Debug, Default)]
struct Sightings(BTreeMap<NodeId, (Version, Instant)>);

/// Why a broker could not start.
#[derive(Debug)]
pub enum StartError {
    /// Pulicat did not answer within the ready timeout, which is given.
    NotReady(Duration),
    Store(StoreError),
    /// The certificate and key files cannot be used.
    Tls(TlsError),
}

/// Opens the cluster record, writing it from the configuration if this is the first broker, and
/// keeps trying while pulicat does not answer, until `config.ready_timeout` has passed. The
/// broker puts its files in `store`, under the cluster's id. The room for the requests it holds,
/// `config.request_memory_bytes`, and for the fetched records of the answers it has not sent,
/// `config.fetch_memory_bytes`, is shared by all its runs. `cluster` is the client of the table
/// of the catalog and the registry, `groups` of the table of the consumer groups.
///
/// # Errors
/// `NotReady` when pulicat did not answer in time; `Store` when it refused or the record is
/// corrupt; `Tls` when the certificate and key files cannot be used.
pub async fn start(
    config: BrokerConfig,
    cluster: Kv,
    groups: Kv,
    store: Arc<dyn ObjectStore>,
    env: Env,
) -> Result<Process, StartError> {
    let tls = config.tls.as_ref().map(Tls::load).transpose();
    let tls = tls.map_err(StartError::Tls)?;
    if tls.is_some() {
        tracing::info!("the listener serves TLS only; a plaintext client is closed");
    }
    let clients = cluster.sharing(CLIENT_CALLS);
    let commits = Commits::new(cluster.clone());
    let registry = Registry::new(cluster.clone());
    let defaults = ClusterDefaults {
        num_partitions: config.num_partitions,
        auto_create: config.auto_create_topics,
    };
    let open = async {
        loop {
            match registry.open_cluster(defaults).await {
                Err(e @ (StoreError::Unavailable(_) | StoreError::OutcomeUnknown)) => {
                    tracing::warn!(error = %e, "pulicat is not ready");
                    sleep(READY_PAUSE).await;
                }
                other => return other,
            }
        }
    };
    let opened = timeout(config.ready_timeout, open)
        .await
        .map_err(|_| StartError::NotReady(config.ready_timeout))?
        .map_err(StartError::Store)?;
    let files = Files::new(store, &opened.cluster_id);
    let limit = config.request_memory_bytes;
    let fetch_limit = config.fetch_memory_bytes;
    let history = config.producer_history;
    tracing::info!(limit, fetch_limit, "the bytes the broker may hold");
    Ok(Process {
        gate: ReadGate::new(
            limit,
            "kafka_request_bytes_limit",
            "kafka_request_bytes_held",
        ),
        fetch_gate: ReadGate::new(
            fetch_limit,
            "kafka_fetch_bytes_limit",
            "kafka_fetch_bytes_held",
        ),
        config,
        catalog: Catalog::new(clients.clone()),
        producer_ids: Arc::new(ProducerIds::new(clients.clone())),
        logs: Logs::new(clients.clone()),
        garbage: Garbage::new(cluster.clone()),
        owners: Owners::new(cluster, files.clone(), history),
        groups: GroupTable::new(groups),
        clients,
        files,
        commits,
        registry,
        cluster: opened,
        env,
        tls,
    })
}

impl Process {
    pub fn cluster(&self) -> &Cluster {
        &self.cluster
    }

    /// Serves the connections `incoming` yields, run after run, until `stop` completes.
    ///
    /// Each run registers as soon as pulicat answers (fencing the run before it), reads the live
    /// brokers, and serves with a state and a writer of its own. Every 2 s it heartbeats; beside
    /// that, every 2 s it reads the live brokers again and hands those whose record has not
    /// changed for 9 s to be fenced, so that how fresh the live brokers are does not depend on how
    /// long a commit takes. A run ends when its heartbeat or its writer finds that it was fenced,
    /// or when 9 s have passed since the start of its last heartbeat that succeeded (its
    /// registration counts as the first): then every connection is closed and the next run
    /// registers and serves on the same `incoming`. Other errors are logged and tried again at the
    /// next beat.
    ///
    /// When `stop` completes, or `incoming` ends, the run stops serving and deregisters, so that
    /// a restart does not wait.
    pub async fn run<S, Io>(self, mut incoming: S, stop: impl Future<Output = ()>)
    where
        S: Stream<Item = io::Result<Accepted<Io>>> + Unpin,
        Io: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        tokio::pin!(stop);
        let (watermarks, polling) = Watermarks::new(self.logs.clone());
        let segments = Segments::new(self.files.clone(), self.config.segment_cache_bytes);
        let (logs, files) = (self.logs.clone(), self.files.clone());
        let reader = Reader::new(watermarks.clone(), logs, segments.clone(), files);
        // The work of the watermarks lasts as long as the process serves.
        let polling = async {
            polling.await;
            std::future::pending::<()>().await;
        };
        let mut polling = Box::pin(polling);
        let mut replaces = None;
        // Kept from run to run, so that a new run does not start to watch a dead peer afresh.
        let mut seen = Sightings::default();
        loop {
            let mut registered = tokio::select! {
                registered = self.register(replaces) => registered,
                () = &mut stop => return,
            };
            let run = registered.broker.run;
            replaces = Some(run);
            let topics = Arc::new(ProduceTopics::new(self.catalog.clone()));
            let (writer, writing) = Writer::new(Tools {
                run,
                files: self.files.clone(),
                segments: segments.clone(),
                commits: self.commits.clone(),
                owners: self.owners.clone(),
                registry: self.registry.clone(),
                garbage: self.garbage.clone(),
                orphan_sweep_delay: self.config.orphan_sweep_delay,
                topics: Arc::clone(&topics),
            });
            let writing = Box::pin(writing);
            let this = registered.broker.clone();
            let group = self.config.group;
            let (groups, grouping) = Groups::new(
                self.groups.clone(),
                self.catalog.clone(),
                this.clone(),
                group,
                self.config.group_retention_interval,
                self.env.clone(),
            );
            let grouping = Box::pin(grouping);
            let state = Arc::new(self.state(this, topics, writer, reader.clone(), groups));
            let jobs = self.jobs(Arc::clone(&state), watermarks.clone());
            let working = Box::pin(jobs.run());
            let _ = timeout(HEARTBEAT_INTERVAL, self.refresh(&state, &mut seen)).await;
            tracing::info!(run = run.0, "registered; serving");
            let ended = tokio::select! {
                () = serve(&mut incoming, Arc::clone(&state), self.gate.clone()) => false,
                () = self.keep_alive(&state, &mut registered, &mut seen) => true,
                () = writing => true,
                () = grouping => true,
                () = working => true,
                () = &mut polling => false,
                () = &mut stop => false,
            };
            if !ended {
                if let Err(error) = self.registry.deregister(registered).await {
                    tracing::warn!(%error, run = run.0, "could not deregister");
                }
                return;
            }
            tracing::warn!(run = run.0, "the run ended; its connections are closed");
        }
    }

    fn state(
        &self,
        this: Broker,
        topics: Arc<ProduceTopics>,
        writer: Writer,
        reader: Reader,
        groups: Groups,
    ) -> BrokerState {
        let (catalog, cluster) = (self.catalog.clone(), self.cluster.clone());
        let ids = Arc::clone(&self.producer_ids);
        let wall = self.env.wall.clone();
        BrokerState::new(
            catalog,
            ids,
            topics,
            writer,
            reader,
            self.fetch_gate.clone(),
            groups,
            cluster,
            this,
            wall,
            self.tls.clone(),
        )
    }

    /// The background jobs of the run `state`.
    fn jobs(&self, state: Arc<BrokerState>, watermarks: Watermarks) -> Jobs {
        let (clients, files) = (self.clients.clone(), self.files.clone());
        let history = self.config.producer_history;
        Jobs {
            state,
            gate: self.gate.clone(),
            watermarks,
            logs: self.logs.clone(),
            garbage: Garbage::new(clients.clone()),
            owners: Owners::new(clients, files.clone(), history),
            files,
            interval: self.config.retention_interval,
            gc_delay: self.config.gc_delay,
            orphan_sweep_delay: self.config.orphan_sweep_delay,
        }
    }

    /// Registers a new run, trying again every heartbeat interval until pulicat takes it.
    async fn register(&self, replaces: Option<RunId>) -> Registered {
        let registration = Registration {
            node_id: self.config.node_id,
            host: self.config.advertised_host.clone(),
            port: self.config.advertised_port,
            zone: self.config.zone.clone(),
            replaces,
        };
        loop {
            match self.registry.register(&registration).await {
                Ok(registered) => return registered,
                Err(RegisterError::Store(error)) => {
                    tracing::warn!(%error, "could not register; trying again");
                    sleep(HEARTBEAT_INTERVAL).await;
                }
            }
        }
    }

    /// Heartbeats, reads the live brokers and fences the dead, each at its own pace, until `beat`
    /// returns: then the run must stop serving, and the reads and fences stop with it.
    async fn keep_alive(
        &self,
        state: &BrokerState,
        registered: &mut Registered,
        seen: &mut Sightings,
    ) {
        let (found, dead) = watch::channel(Vec::new());
        let watching = async {
            tokio::join!(
                self.read_live(state, seen, &found),
                self.fence(dead, state.node_id())
            );
        };
        tokio::select! {
            biased;
            () = self.beat(registered) => {}
            () = watching => {}
        }
    }

    /// Heartbeats at a fixed rate. Returns when the run must stop serving: its heartbeat answered
    /// that it was fenced, or 9 s have passed since the start of its last heartbeat that
    /// succeeded. No beat is waited on past that time.
    async fn beat(&self, registered: &mut Registered) {
        let mut beats = every_beat();
        loop {
            let deadline = registered.sent + BROKER_DEAD_AFTER;
            let beat = async {
                beats.tick().await;
                self.registry.heartbeat(registered).await
            };
            let Ok(beaten) = timeout_at(deadline, beat).await else {
                tracing::warn!("no heartbeat succeeded for {BROKER_DEAD_AFTER:?}");
                return;
            };
            if let Err(error) = beaten {
                tracing::warn!(?error, "heartbeat failed");
                if let HeartbeatError::Fenced = error {
                    return;
                }
            }
        }
    }

    /// Refreshes the live brokers at the heartbeat rate, and hands every other run whose record
    /// has not changed for 9 s to `found`. A read waits for no commit.
    async fn read_live(
        &self,
        state: &BrokerState,
        seen: &mut Sightings,
        found: &watch::Sender<Vec<Registered>>,
    ) {
        let mut reads = every_beat();
        loop {
            reads.tick().await;
            let dead = self.refresh(state, seen).await;
            if !dead.is_empty() {
                found.send_replace(dead);
            }
        }
    }

    /// Fences the runs `dead` was last handed, one at a time, each time it is handed some. A run
    /// handed again while its fence is in progress is fenced again only after that fence.
    async fn fence(&self, mut dead: watch::Receiver<Vec<Registered>>, by: NodeId) {
        while dead.changed().await.is_ok() {
            let runs = dead.borrow_and_update().clone();
            for run in &runs {
                let (node, id) = (run.broker.node_id.0, run.broker.run.0);
                let fenced = self.registry.fence(run, by).await;
                tracing::info!(
                    node,
                    run = id,
                    ?fenced,
                    "fenced a run whose record did not change for 9 s"
                );
            }
        }
    }

    /// Reads the broker records (stale) and sets the live brokers of `state`. Returns the other
    /// runs whose record has not changed for 9 s.
    async fn refresh(&self, state: &BrokerState, seen: &mut Sightings) -> Vec<Registered> {
        let listed = match self.registry.brokers().await {
            Ok(listed) => listed,
            Err(error) => {
                tracing::warn!(%error, "could not read the brokers");
                return Vec::new();
            }
        };
        let (live, mut dead) = seen.judge(listed);
        state.set_live(live);
        state.groups().live_changed(&state.live());
        dead.retain(|run| run.broker.node_id != state.node_id());
        dead
    }
}

impl Sightings {
    /// Splits the broker records just read into the live brokers and the dead runs: those whose
    /// record has not changed for 9 s of this process's monotonic clock. A broker whose wall clock
    /// is wrong is therefore live for as long as it heartbeats.
    ///
    /// The 9 s run from the end of the first read that returned the version to the start of this
    /// one, so a run is never found dead before it has stopped serving by its own 9 s.
    fn judge(&mut self, listed: Vec<Registered>) -> (Vec<Broker>, Vec<Registered>) {
        let now = Instant::now();
        let before = std::mem::take(&mut self.0);
        let (mut live, mut dead) = (Vec::new(), Vec::new());
        for run in listed {
            let node = run.broker.node_id;
            let since = before
                .get(&node)
                .filter(|(version, _)| *version == run.version)
                .map_or(now, |(_, first)| *first);
            self.0.insert(node, (run.version, since));
            if run.sent.duration_since(since) >= BROKER_DEAD_AFTER {
                dead.push(run);
            } else {
                live.push(run.broker);
            }
        }
        (live, dead)
    }
}

/// A fixed-rate tick every heartbeat interval from one interval from now, skipping the ticks
/// missed while a beat or a read took longer.
fn every_beat() -> Interval {
    let mut ticks = interval_at(Instant::now() + HEARTBEAT_INTERVAL, HEARTBEAT_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticks
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotReady(waited) => write!(f, "pulicat did not answer within {waited:?}"),
            Self::Store(e) => write!(f, "could not open the cluster: {e}"),
            Self::Tls(e) => write!(f, "could not set up TLS: {e}"),
        }
    }
}

impl std::error::Error for StartError {}
