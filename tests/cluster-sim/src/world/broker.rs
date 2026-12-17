//! A broker process on a simulated host, put together as the `manifester` binary puts one
//! together: `lifecycle::start`, then `Process::run` on the Kafka listener until stopped. Its
//! connection to pulicat goes through the proxy, which runs on the same host.
use super::Bugs;
use super::proxy::{Faults, Process, Proxy, Setup};
use super::record::{Recorder, now_ms};
use crate::rng::{Rng, derive};
use mds_kafka_broker_core::ids::{NodeId, RunId, Zone};
use mds_kafka_broker_server::config::BrokerConfig;
use mds_kafka_broker_server::env::Env;
use mds_kafka_broker_server::lifecycle;
use mds_kafka_broker_server::listener::Accepted;
use mds_kafka_broker_storage::kv::{Kv, RandomBytes, WallClock};
use object_store::ObjectStore;
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_proto::v1::kv_server::KvServer;
use pulicat_server_sim::Signal;
use pulicat_server_sim::harness::EPOCH_MS;
use pulicat_server_sim::net::{self, Closing};
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_stream::Stream;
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
    pub faults: Arc<Faults>,
    /// Completing it stops the current process cleanly.
    pub stop: Mutex<Signal>,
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
    pub zones: Vec<String>,
    /// The node whose proxy hides another broker's record, and the node it hides.
    pub hiding: Option<(NodeId, NodeId)>,
    /// The bucket every broker of the cluster puts its files in.
    pub bucket: Arc<dyn ObjectStore>,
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
            stop: Mutex::new(Signal::new()),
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
        let incarnation = self.starts.fetch_add(1, Ordering::SeqCst);
        let stop = Signal::new();
        *self.stop.lock().unwrap_or_else(PoisonError::into_inner) = stop.clone();
        let seed = derive(derive(shared.seed, 0x6272_6f6b + self.index), incarnation);
        let listener = TcpListener::bind((IpAddr::from(Ipv4Addr::UNSPECIFIED), KAFKA_PORT)).await?;
        let process = Arc::new(Mutex::new(Process::default()));
        let (incoming, channel) = pulicat_proto::in_process::pair();
        let hides = shared
            .hiding
            .filter(|(by, _)| *by == self.node && !self.duplicate)
            .map(|(_, hidden)| hidden);
        let setup = Setup {
            host: self.host,
            node: self.node,
            duplicate: self.duplicate,
            replicas: shared.replicas.clone(),
            seed: derive(seed, 1),
            bugs: shared.bugs,
            zones: shared.zones.clone(),
            hides,
        };
        let proxy = Proxy::new(
            setup,
            shared.recorder.clone(),
            Arc::clone(&self.faults),
            Arc::clone(&process),
            Arc::clone(&self.closing),
        );
        tokio::spawn(async move {
            let server = tonic::transport::Server::builder().add_service(KvServer::new(proxy));
            let _ = server.serve_with_incoming(incoming).await;
        });
        let env = self.env(derive(seed, 2));
        let kv = Kv::new(
            KvClient::new(channel),
            env.random.clone(),
            env.wall.clone(),
            RETRY_FOR,
        );
        let mut config = BrokerConfig::new(self.node, self.host.to_owned(), KAFKA_PORT);
        config.zone = self.zone.clone();
        let started = loop {
            let bucket = Arc::clone(&shared.bucket);
            if let Ok(started) =
                lifecycle::start(config.clone(), kv.clone(), bucket, env.clone()).await
            {
                break started;
            }
            shared.recorder.bump("broker.start_failures");
            tokio::time::sleep(Duration::from_secs(1)).await;
        };
        let kafka = Kafka {
            inner: net::incoming(Arc::new(listener), Arc::clone(&self.closing)),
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

/// The Kafka connections a broker takes, each marked with the run that takes it: a run takes
/// connections only while it serves, and closes them all when it ends.
struct Kafka {
    inner: net::Incoming,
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
