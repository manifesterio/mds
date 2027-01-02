//! A broker process on a simulated host, put together as the `manifester` binary puts one
//! together: `lifecycle::start`, then `Process::run` on the Kafka listener until stopped. Its
//! connection to pulicat goes through the proxy, which runs on the same host.
use super::group_proxy::GroupProxy;
use super::link::{Faults, Lag, Link};
use super::proxy::{Process, Proxy, Setup};
use super::record::{Recorder, Table, now_ms};
use super::s3::{Bucket, S3};
use super::{
    Bugs, GROUP_RETENTION_INTERVAL_MS, JOB_TIMES, PRODUCER_HISTORY_MS, SEGMENT_CACHE, fetch_memory,
    group_config, request_memory,
};
use crate::history::GateClosed;
use crate::rng::{Rng, derive};
use mds_kafka_broker_core::group;
use mds_kafka_broker_core::ids::{NodeId, RunId, Zone};
use mds_kafka_broker_server::config::BrokerConfig;
use mds_kafka_broker_server::env::Env;
use mds_kafka_broker_server::lifecycle;
use mds_kafka_broker_server::listener::Accepted;
use mds_kafka_broker_storage::kv::{Kv, RandomBytes, WallClock};
use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, Key, KeyName, Metadata, SharedString, Unit,
};
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_proto::v1::kv_server::{self, KvServer};
use pulicat_server_sim::Signal;
use pulicat_server_sim::harness::EPOCH_MS;
use pulicat_server_sim::net::{self, Closing};
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::task::JoinHandle;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use turmoil::net::TcpListener;

/// Where brokers listen for Kafka clients.
pub const KAFKA_PORT: u16 = 9092;

/// How long a broker sends a write again while its outcome is unknown, as the `manifester`
/// binary sets it.
const RETRY_FOR: Duration = Duration::from_secs(10);

/// One broker host: a node's own, or a second process with a running node's id.
#[derive(Debug)]
pub struct BrokerHost {
    pub host: &'static str,
    pub node: NodeId,
    pub zone: Option<Zone>,
    /// How far its wall clock is from simulated time.
    pub skew_ms: i64,
    pub duplicate: bool,
    pub closing: Arc<Closing>,
    /// The faults on the broker's calls to the `cluster` table, and to the `groups` table.
    pub faults: Arc<Faults>,
    pub group_faults: Arc<Faults>,
    /// Completing it stops the current process cleanly.
    pub stop: Mutex<Signal>,
    /// When the current process started.
    pub started_ms: AtomicU64,
    starts: AtomicU64,
    /// The host's number, for its random streams.
    index: u64,
}

/// What every broker host of a run shares.
#[derive(Clone, Debug)]
pub struct Shared {
    pub seed: u64,
    pub bugs: Bugs,
    pub recorder: Recorder,
    pub replicas: Vec<&'static str>,
    /// The replicas of the `groups` table.
    pub group_replicas: Vec<&'static str>,
    /// The replicas of each table that are behind.
    pub lag: Arc<Lag>,
    pub group_lag: Arc<Lag>,
    pub zones: Vec<String>,
    /// The node whose proxy hides another broker's record, and the node it hides.
    pub hiding: Option<(NodeId, NodeId)>,
    /// The bucket every broker of the cluster puts its files in.
    pub s3: Arc<S3>,
}

impl BrokerHost {
    pub fn new(
        host: &'static str,
        node: NodeId,
        zone: Option<Zone>,
        skew_ms: i64,
        duplicate: bool,
        index: u64,
    ) -> Self {
        Self {
            host,
            node,
            zone,
            skew_ms,
            duplicate,
            closing: Arc::default(),
            faults: Arc::default(),
            group_faults: Arc::default(),
            stop: Mutex::new(Signal::new()),
            started_ms: AtomicU64::new(0),
            starts: AtomicU64::new(0),
            index,
        }
    }

    /// Stops the current process cleanly: it deregisters and returns.
    pub fn stop(&self) {
        self.stop
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .set();
    }

    /// The process this host runs, each time it starts.
    pub async fn serve(self: Arc<Self>, shared: Shared) -> turmoil::Result {
        self.closing.finish();
        self.started_ms.store(now_ms(), Ordering::SeqCst);
        let incarnation = self.starts.fetch_add(1, Ordering::SeqCst);
        let stop = Signal::new();
        *self.stop.lock().unwrap_or_else(PoisonError::into_inner) = stop.clone();
        let seed = derive(derive(shared.seed, 0x6272_6f6b + self.index), incarnation);
        let process = Arc::new(Mutex::new(Process::default()));
        let listener = TcpListener::bind((IpAddr::from(Ipv4Addr::UNSPECIFIED), KAFKA_PORT)).await?;
        let hides = shared
            .hiding
            .filter(|(by, _)| *by == self.node && !self.duplicate)
            .map(|(_, hidden)| hidden);
        let setup = Setup {
            host: self.host,
            node: self.node,
            duplicate: self.duplicate,
            bugs: shared.bugs,
            zones: shared.zones.clone(),
            hides,
            lag: Arc::clone(&shared.lag),
        };
        let link = Link::new(
            Table::Cluster,
            self.node,
            shared.replicas.clone(),
            derive(seed, 1),
            shared.recorder.clone(),
            Arc::clone(&self.faults),
            Arc::clone(&self.closing),
        );
        let proxy = Proxy::new(setup, shared.recorder.clone(), link, Arc::clone(&process));
        let channel = serve_in_process(proxy);
        let group_link = Link::new(
            Table::Groups,
            self.node,
            shared.group_replicas.clone(),
            derive(seed, 3),
            shared.recorder.clone(),
            Arc::clone(&self.group_faults),
            Arc::clone(&self.closing),
        );
        let group_proxy = GroupProxy::new(
            (self.host, self.node),
            shared.bugs,
            Arc::clone(&process),
            shared.recorder.clone(),
            group_link,
            Arc::clone(&shared.group_lag),
        );
        let group_channel = serve_in_process(group_proxy);
        let env = self.env(derive(seed, 2));
        let kv = Kv::new(
            KvClient::new(channel),
            env.random.clone(),
            env.wall.clone(),
            RETRY_FOR,
        );
        let groups = Kv::new(
            KvClient::new(group_channel),
            env.random.clone(),
            env.wall.clone(),
            RETRY_FOR,
        );
        let mut config = BrokerConfig::new(self.node, self.host.to_owned(), KAFKA_PORT);
        config.zone = self.zone.clone();
        let limit = request_memory(shared.bugs, self.node);
        config.request_memory_bytes = usize::try_from(limit).unwrap_or(usize::MAX);
        let fetch_limit = fetch_memory(shared.bugs, self.node);
        config.fetch_memory_bytes = usize::try_from(fetch_limit).unwrap_or(usize::MAX);
        config.segment_cache_bytes = usize::try_from(SEGMENT_CACHE).unwrap_or(usize::MAX);
        config.group = group_settings(shared.bugs);
        set_job_times(&mut config);
        let started = loop {
            let bucket = Arc::new(Bucket::new(Arc::clone(&shared.s3), self.host, &env.wall));
            let started = lifecycle::start(
                config.clone(),
                kv.clone(),
                groups.clone(),
                bucket.clone(),
                bucket,
                env.clone(),
            );
            if let Ok(started) = started.await {
                break started;
            }
            shared.recorder.bump("broker.start_failures");
            tokio::time::sleep(Duration::from_secs(1)).await;
        };
        let incoming = accepting(listener, Arc::clone(&self.closing));
        let kafka = Kafka {
            inner: incoming,
            host: self.host,
            process,
            recorder: shared.recorder.clone(),
        };
        started.run(kafka, stop.wait()).await;
        shared.recorder.lock().exited.push(self.host);
        Ok(())
    }

    /// A wall clock `skew_ms` off simulated time, and random bytes from `seed`.
    fn env(&self, seed: u64) -> Env {
        let skew = self.skew_ms;
        let rng = Mutex::new(Rng::new(seed));
        Env {
            wall: WallClock::from_fn(move || {
                let at = i128::from(EPOCH_MS) + i128::from(now_ms()) + i128::from(skew);
                u64::try_from(at).unwrap_or(0)
            }),
            random: RandomBytes::from_fn(move |bytes| {
                let mut rng = rng.lock().unwrap_or_else(PoisonError::into_inner);
                for chunk in bytes.chunks_mut(8) {
                    let next = rng.next_u64().to_le_bytes();
                    chunk.copy_from_slice(&next[..chunk.len()]);
                }
            }),
        }
    }

    /// The wall clock minus simulated time.
    pub fn clock_offset_ms(&self) -> i64 {
        i64::try_from(EPOCH_MS).unwrap_or(i64::MAX) + self.skew_ms
    }
}

/// Sets the times a broker runs its background jobs by.
fn set_job_times(config: &mut BrokerConfig) {
    config.retention_interval = Duration::from_millis(JOB_TIMES.interval_ms);
    config.gc_delay = Duration::from_millis(JOB_TIMES.gc_delay_ms);
    config.orphan_sweep_delay = Duration::from_millis(JOB_TIMES.orphan_sweep_delay_ms);
    config.producer_history = Duration::from_millis(PRODUCER_HISTORY_MS);
    config.group_retention_interval = Duration::from_millis(GROUP_RETENTION_INTERVAL_MS);
}

/// The settings the brokers run their groups with: those the history reports, or the wrong ones a
/// bug gives them.
fn group_settings(bugs: Bugs) -> group::Config {
    let mut settings = group_config();
    if bugs.no_initial_rebalance_delay {
        settings.initial_rebalance_delay_ms = 0;
    }
    if bugs.short_retention {
        settings.offsets_retention_ms = 2_000;
    }
    settings
}

/// Serves `proxy` over an in-process connection, and returns the channel a client of the broker
/// reaches it by.
fn serve_in_process(proxy: impl kv_server::Kv) -> tonic::transport::Channel {
    let (incoming, channel) = pulicat_proto::in_process::pair();
    tokio::spawn(async move {
        let server = tonic::transport::Server::builder().add_service(KvServer::new(proxy));
        let _ = server.serve_with_incoming(incoming).await;
    });
    channel
}

/// The connections a listener accepts, as the simulation's `net::incoming` takes them, except that
/// one that finds no room among those nobody has taken yet is closed. A broker that registers
/// again takes no connection for as long as it takes, and clients that keep trying would
/// otherwise fill the queue of the simulated network, which ends the simulation.
struct Accepting {
    accepted: ReceiverStream<io::Result<net::Accepted>>,
    task: JoinHandle<()>,
}

fn accepting(listener: TcpListener, closing: Arc<Closing>) -> Accepting {
    let (send, accepted) = mpsc::channel(16);
    let task = tokio::spawn(async move {
        loop {
            let next = listener
                .accept()
                .await
                .map(|(stream, peer)| closing.track(stream, peer));
            if matches!(send.try_send(next), Err(TrySendError::Closed(_))) {
                break;
            }
        }
    });
    Accepting {
        accepted: ReceiverStream::new(accepted),
        task,
    }
}

impl Stream for Accepting {
    type Item = io::Result<net::Accepted>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.accepted).poll_next(cx)
    }
}

impl Drop for Accepting {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The Kafka connections a broker takes, each marked with the run that takes it: a run takes
/// connections only while it serves, and closes them all when it ends.
struct Kafka {
    inner: Accepting,
    host: &'static str,
    process: Arc<Mutex<Process>>,
    recorder: Recorder,
}

impl Stream for Kafka {
    type Item = io::Result<Accepted<Served>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = ready!(Pin::new(&mut self.inner).poll_next(cx));
        Poll::Ready(next.map(|accepted| {
            let accepted = accepted?;
            let peer = accepted.peer();
            let run = self
                .process
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .current;
            if let Some(run) = run {
                self.recorder
                    .lock()
                    .connections
                    .insert((self.host, peer), run);
            }
            Ok(Accepted {
                io: Served {
                    io: accepted,
                    run,
                    recorder: self.recorder.clone(),
                },
                peer: peer.ip(),
            })
        }))
    }
}

/// A client connection, which notes when its run writes an answer.
struct Served {
    io: net::Accepted,
    run: Option<RunId>,
    recorder: Recorder,
}

impl AsyncRead for Served {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Served {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = ready!(Pin::new(&mut self.io).poll_write(cx, buf));
        if let (Ok(n), Some(run)) = (&written, self.run)
            && *n > 0
        {
            let now = now_ms();
            self.recorder
                .run(run, |facts| facts.last_answer_ms = Some(now));
        }
        Poll::Ready(written)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// A broker process's future, polled with [`Held`] as its recorder of metrics, so that the read
/// gate it makes reports the bytes it holds to the simulation.
pub struct Measured<F> {
    inner: Pin<Box<F>>,
    held: Held,
}

impl<F: Future> Measured<F> {
    pub fn new(inner: F, held: Held) -> Self {
        Self {
            inner: Box::pin(inner),
            held,
        }
    }
}

impl<F: Future> Future for Measured<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.get_mut();
        metrics::with_local_recorder(&this.held, || this.inner.as_mut().poll(cx))
    }
}

/// The gauge of the bytes a read gate holds; every other metric goes nowhere.
#[derive(Clone, Debug)]
pub struct Held {
    pub host: &'static str,
    pub node: NodeId,
    /// The bytes of requests the broker may hold.
    pub limit: u64,
    /// The bytes of fetched records the broker may hold.
    pub fetch_limit: u64,
    pub recorder: Recorder,
}

/// How close to its limit a gate's bytes come for the largest request of a producer to wait.
const LARGEST_REQUEST: u64 = 8 * 1024;

/// How close to its limit the bytes of fetched records come for the gate to count as full.
const FULL: u64 = 1024;

/// Which gate a gauge counts the bytes of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Gate {
    Requests,
    Fetches,
}

/// One process's bytes held: the value, the most so far, and whether the gate filled since it
/// last held nothing.
#[derive(Debug)]
struct HeldGauge {
    held: Held,
    gate: Gate,
    state: Mutex<(f64, u64, bool)>,
    /// Which of the times noted this gate has been closed through until now, if it is closed.
    closed: Mutex<Option<usize>>,
}

impl HeldGauge {
    /// Notes each new high, and a gate that filled and then held nothing.
    // The gauge counts whole KiB, far below 2^53, and never below zero.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    fn change(&self, change: impl FnOnce(f64) -> f64) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (value, most, filled) = &mut *state;
        *value = change(*value);
        let bytes = value.max(0.0).round() as u64;
        if bytes > *most {
            *most = bytes;
            let now = now_ms();
            let mut records = self.held.recorder.lock();
            let seen = match self.gate {
                Gate::Requests => &mut records.held,
                Gate::Fetches => &mut records.fetch_held,
            };
            seen.push((self.held.node, now, bytes));
        }
        let (limit, near, name) = match self.gate {
            Gate::Requests => (self.held.limit, LARGEST_REQUEST, "gate.closed_then_opened"),
            Gate::Fetches => (self.held.fetch_limit, FULL, "gate.fetch_closed_then_opened"),
        };
        self.note_closed(bytes >= limit);
        if bytes + near > limit {
            *filled = true;
        } else if bytes == 0 && *filled {
            *filled = false;
            self.held.recorder.bump(name);
        }
    }

    /// Notes when the gate closes and when it opens. It is closed when it holds all it may, so that
    /// no unit of its room is free. It is closed too while something waits for the units that are
    /// left, and then the gauge does not show it: each time noted is true, and some are missed.
    fn note_closed(&self, is_full: bool) {
        let mut closed = self.closed.lock().unwrap_or_else(PoisonError::into_inner);
        let times = &mut self.held.recorder.lock().gates_closed;
        match *closed {
            None if is_full => {
                *closed = Some(times.len());
                times.push(GateClosed {
                    host: self.held.host,
                    from_ms: now_ms(),
                    until_ms: None,
                });
            }
            Some(at) if !is_full => {
                times[at].until_ms.get_or_insert_with(now_ms);
                *closed = None;
            }
            _ => {}
        }
    }
}

impl GaugeFn for HeldGauge {
    fn increment(&self, value: f64) {
        self.change(|v| v + value);
    }

    fn decrement(&self, value: f64) {
        self.change(|v| v - value);
    }

    fn set(&self, value: f64) {
        self.change(|_| value);
    }
}

impl metrics::Recorder for Held {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        let name = match key.name() {
            "kafka_file_gets_total" => "fetch.file_gets",
            "kafka_file_cache_hits_total" => "fetch.file_cache_hits",
            _ => return Counter::noop(),
        };
        Counter::from_arc(Arc::new(Tally {
            recorder: self.recorder.clone(),
            name,
        }))
    }

    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        let gate = match key.name() {
            "kafka_request_bytes_held" => Gate::Requests,
            "kafka_fetch_bytes_held" => Gate::Fetches,
            _ => return Gauge::noop(),
        };
        Gauge::from_arc(Arc::new(HeldGauge {
            held: self.clone(),
            gate,
            state: Mutex::new((0.0, 0, false)),
            closed: Mutex::default(),
        }))
    }

    fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

/// A counter of the broker that the simulation counts under a name of its own.
#[derive(Debug)]
struct Tally {
    recorder: Recorder,
    name: &'static str,
}

impl CounterFn for Tally {
    fn increment(&self, value: u64) {
        *self.recorder.lock().counters.entry(self.name).or_default() += value;
    }

    fn absolute(&self, _: u64) {}
}
