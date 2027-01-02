//! The fake `Kv` service of the storage crate's tests, brokers started and run on it, and a
//! client that speaks raw frames over `tokio::io::duplex`.
use bytes::Bytes;
use mds_kafka_broker_core::advertised::advertised;
use mds_kafka_broker_core::cluster::Broker;
use mds_kafka_broker_core::ids::{NodeId, RunId, Zone};
use mds_kafka_broker_server::config::{BrokerConfig, TlsFiles};
use mds_kafka_broker_server::env::Env;
use mds_kafka_broker_server::lifecycle::{Process, StartError, start};
use mds_kafka_broker_server::listener::Accepted;
use mds_kafka_broker_storage::kv::{Kv, WallClock};
use mds_kafka_broker_storage::values::BrokerValue;
use mds_kafka_protocol::{ApiKey, ApiVersionsRequest, ApiVersionsResponse, Frame, Header, Request};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle, PrometheusRecorder};
use prost::Message as _;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, ServerName};
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_stream::wrappers::ReceiverStream;

// The storage crate's helpers that only its own tests call are unused here.
#[allow(dead_code)]
#[path = "../../../../storage/tests/it/common/mod.rs"]
mod store;

pub use store::{Bucket, EPOCH_MS, Fake, Fault, Step, counting};

/// How long a broker's `Kv` sends a write again while its outcome is unknown.
const RETRY_FOR: Duration = Duration::from_secs(1);

/// A recorder for this test's thread, and the way to read it.
pub fn recorder() -> (PrometheusRecorder, PrometheusHandle) {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    (recorder, handle)
}

/// The value of the metric `name` without labels, 0 when it was never recorded.
pub fn value(metrics: &PrometheusHandle, name: &str) -> f64 {
    let text = metrics.render();
    let found = text
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
    found.map_or(0.0, |v| v.parse().unwrap())
}

/// Starts broker `node` of `zone` on `fake`, with `ready_timeout` to reach it.
pub async fn start_as(
    fake: &Fake,
    node: i32,
    zone: Option<&str>,
    ready_timeout: Duration,
) -> Result<Process, StartError> {
    let kv = fake.kv(RETRY_FOR, counting());
    let bucket = Bucket::default();
    let groups = Fake::default();
    start_with(kv, &bucket, &groups, fake.wall(), node, zone, ready_timeout).await
}

/// Starts broker `node` of `zone` on `kv`, `bucket` and the `groups` table with the wall clock
/// `wall`, with `ready_timeout` to reach pulicat.
pub async fn start_with(
    kv: Kv,
    bucket: &Bucket,
    groups: &Fake,
    wall: WallClock,
    node: i32,
    zone: Option<&str>,
    ready_timeout: Duration,
) -> Result<Process, StartError> {
    let mut config = BrokerConfig::new(NodeId(node), format!("host-{node}"), 9092);
    config.zone = zone.map(Zone::from);
    config.ready_timeout = ready_timeout;
    start_configured(kv, bucket, groups, wall, config).await
}

/// Starts a broker of `config` on `kv`, `bucket` and the `groups` table with the wall clock `wall`.
pub async fn start_configured(
    kv: Kv,
    bucket: &Bucket,
    groups: &Fake,
    wall: WallClock,
    config: BrokerConfig,
) -> Result<Process, StartError> {
    let env = Env {
        wall,
        random: counting(),
    };
    let groups = groups.kv_at(RETRY_FOR, counting(), env.wall.clone());
    start(config, kv, groups, bucket.store(), env).await
}

/// A `Kv` of broker 0 on `fake` that connects through `channel`.
pub fn kv_over(fake: &Fake, channel: tonic::transport::Channel) -> Kv {
    let client = pulicat_proto::v1::kv_client::KvClient::new(channel);
    Kv::new(client, counting(), fake.wall(), RETRY_FOR)
}

/// Starts broker 0 on `fake`, with `ready_timeout` to reach it.
pub async fn start_on(fake: &Fake, ready_timeout: Duration) -> Result<Process, StartError> {
    start_as(fake, 0, None, ready_timeout).await
}

/// A broker `node` of `zone`, as broker `0` of `zone_0` registers itself or another broker is
/// registered in `fake`.
pub fn broker(node: i32, zone: Option<&str>) -> Broker {
    Broker {
        node_id: NodeId(node),
        run: RunId(1),
        host: format!("host-{node}"),
        port: 9092,
        zone: zone.map(Zone::from),
        heartbeat_ms: EPOCH_MS,
    }
}

/// Broker 0 of `zone_0` running on a fake that also holds live brokers `others`.
pub async fn cluster(zone_0: Option<&str>, others: &[(i32, Option<&str>)]) -> Serving {
    let fake = Fake::default();
    for &(node, zone) in others {
        let record = BrokerValue::from_broker(&broker(node, zone)).encode_to_vec();
        fake.put(format!("b/{node}").as_bytes(), &record);
    }
    Serving::on(&fake, 0, zone_0).await
}

/// A broker run, serving the connections `connect` makes.
#[derive(Debug)]
pub struct Serving {
    pub task: JoinHandle<()>,
    pub fake: Fake,
    /// The `groups` table, which every broker started beside this one shares.
    pub groups: Fake,
    pub bucket: Bucket,
    feed: mpsc::Sender<io::Result<Accepted<ServerEnd>>>,
    stop: oneshot::Sender<()>,
}

impl Serving {
    /// Broker 0 on a new fake.
    pub async fn start() -> Self {
        Self::on(&Fake::default(), 0, None).await
    }

    /// Broker `node` of `zone` on `fake`, running.
    pub async fn on(fake: &Fake, node: i32, zone: Option<&str>) -> Self {
        let (kv, bucket) = (fake.kv(RETRY_FOR, counting()), Bucket::default());
        let ready = Duration::from_secs(30);
        let groups = Fake::default();
        let process = start_with(kv, &bucket, &groups, fake.wall(), node, zone, ready).await;
        Self::running(fake, &groups, &bucket, process.unwrap())
    }

    /// Broker 0 on a new fake, with the settings that `change` leaves, running.
    pub async fn configured(change: impl FnOnce(&mut BrokerConfig)) -> Self {
        let fake = Fake::default();
        let (kv, bucket) = (fake.kv(RETRY_FOR, counting()), Bucket::default());
        let mut config = BrokerConfig::new(NodeId(0), "host-0".to_owned(), 9092);
        change(&mut config);
        let groups = Fake::default();
        let process = start_configured(kv, &bucket, &groups, fake.wall(), config).await;
        Self::running(&fake, &groups, &bucket, process.unwrap())
    }

    /// Broker 0 on a new fake that holds at most `request_memory_bytes` of requests, running.
    pub async fn limited(request_memory_bytes: usize) -> Self {
        Self::configured(|config| config.request_memory_bytes = request_memory_bytes).await
    }

    /// Broker 0 on a new fake whose groups keep offsets for `retention`, and which looks for those
    /// to delete every `interval`, running.
    pub async fn retaining(retention: Duration, interval: Duration) -> Self {
        Self::configured(|config| {
            config.group.offsets_retention_ms = u64::try_from(retention.as_millis()).unwrap();
            config.group_retention_interval = interval;
        })
        .await
    }

    /// Broker 0 on a new fake that holds at most `request_memory_bytes` of requests and
    /// `fetch_memory_bytes` of fetched records, running.
    pub async fn with_limits(request_memory_bytes: usize, fetch_memory_bytes: usize) -> Self {
        Self::configured(|config| {
            config.request_memory_bytes = request_memory_bytes;
            config.fetch_memory_bytes = fetch_memory_bytes;
        })
        .await
    }

    /// Broker 0 on a new fake that keeps at most `segment_cache_bytes` of files for reads, running.
    pub async fn caching(segment_cache_bytes: usize) -> Self {
        Self::configured(|config| config.segment_cache_bytes = segment_cache_bytes).await
    }

    /// Another broker, `node`, on the same pulicat and bucket, running.
    pub async fn beside(&self, node: i32) -> Self {
        let kv = self.fake.kv(RETRY_FOR, counting());
        let ready = Duration::from_secs(30);
        let wall = self.fake.wall();
        let process = start_with(kv, &self.bucket, &self.groups, wall, node, None, ready).await;
        Self::running(&self.fake, &self.groups, &self.bucket, process.unwrap())
    }

    /// Broker 0 on `fake` with the wall clock `wall`, running.
    pub async fn with_wall(fake: &Fake, wall: WallClock) -> Self {
        let (kv, bucket) = (
            fake.kv_at(RETRY_FOR, counting(), wall.clone()),
            Bucket::default(),
        );
        let ready = Duration::from_secs(30);
        let groups = Fake::default();
        let process = start_with(kv, &bucket, &groups, wall, 0, None, ready).await;
        Self::running(fake, &groups, &bucket, process.unwrap())
    }

    fn running(fake: &Fake, groups: &Fake, bucket: &Bucket, process: Process) -> Self {
        let (feed, accepted) = mpsc::channel(8);
        let (stop, stopped) = oneshot::channel::<()>();
        let stopped = async {
            let _ = stopped.await;
        };
        let task = tokio::spawn(process.run(ReceiverStream::new(accepted), stopped));
        Self {
            task,
            fake: fake.clone(),
            groups: groups.clone(),
            bucket: bucket.clone(),
            feed,
            stop,
        }
    }

    /// Stops the broker and waits until it has.
    pub async fn stop(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap();
    }

    /// A new connection to the broker.
    pub async fn connect(&self) -> Conn {
        self.connect_with(false, 64 * 1024).await
    }

    /// A new connection that holds at most `buffer` bytes in each direction.
    pub async fn connect_buffered(&self, buffer: usize) -> Conn {
        self.connect_with(false, buffer).await
    }

    /// A new connection whose broker end panics when the broker reads it.
    pub async fn connect_panicking(&self) -> Conn {
        self.connect_with(true, 64 * 1024).await
    }

    async fn connect_with(&self, panics: bool, buffer: usize) -> Conn {
        let (client, io) = tokio::io::duplex(buffer);
        let peer = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let server = ServerEnd { io, panics };
        self.feed
            .send(Ok(Accepted { io: server, peer }))
            .await
            .unwrap();
        Conn(client)
    }

    /// An error from the listener's accept.
    pub async fn accept_fails(&self) {
        self.feed
            .send(Err(io::Error::other("accept failed")))
            .await
            .unwrap();
    }
}

/// The broker's end of a connection.
#[derive(Debug)]
pub struct ServerEnd {
    io: DuplexStream,
    panics: bool,
}

impl AsyncRead for ServerEnd {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        assert!(!self.panics, "this connection panics when it is read");
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for ServerEnd {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// The client end of a connection.
#[derive(Debug)]
pub struct Conn<Io = DuplexStream>(pub Io);

impl<Io: AsyncRead + AsyncWrite + Unpin> Conn<Io> {
    pub async fn send(&mut self, bytes: &[u8]) {
        self.0.write_all(bytes).await.unwrap();
        self.0.flush().await.unwrap();
    }

    /// One whole frame, size prefix included; `None` when the broker closed the connection.
    pub async fn read_frame(&mut self) -> Option<Bytes> {
        let mut size = [0_u8; 4];
        self.0.read_exact(&mut size).await.ok()?;
        let mut frame = size.to_vec();
        frame.resize(4 + usize::try_from(i32::from_be_bytes(size)).unwrap(), 0);
        self.0.read_exact(&mut frame[4..]).await.ok()?;
        Some(Bytes::from(frame))
    }

    /// Sends `request` at `version` with `client_id`, and returns the answer.
    pub async fn call<Q: Request>(
        &mut self,
        client_id: &str,
        version: i16,
        request: Q,
    ) -> Q::Response {
        let header = Header::Request {
            api_key: Q::KEY,
            api_version: version,
            correlation_id: 77,
            client_id: Some(client_id.to_owned()),
        };
        self.send(&Frame::request(header, request.into()).unwrap())
            .await;
        let frame = self.read_frame().await.unwrap_or_else(|| {
            panic!(
                "expected an answer to key {} v{version}, the connection closed",
                Q::KEY
            )
        });
        let key = <Q::Response as ApiKey>::KEY;
        let frame = Frame::response_from_bytes(frame, key, version).unwrap();
        assert_eq!(frame.correlation_id().unwrap(), 77, "the correlation id");
        let Ok(answer) = Q::Response::try_from(frame.body) else {
            panic!("the answer to key {key} v{version} is not its response");
        };
        answer
    }

    /// Sends an `ApiVersions` request and returns the answer decoded at `version`.
    pub async fn api_versions(
        &mut self,
        version: i16,
        correlation_id: i32,
    ) -> (i32, ApiVersionsResponse) {
        self.send(&api_versions_request(version, correlation_id))
            .await;
        let frame = self
            .read_frame()
            .await
            .expect("an answer, not a closed connection");
        decode_answer(frame, version)
    }
}

/// A self-signed certificate for `localhost` and its key, in a temporary folder of their own that
/// is removed on drop.
#[derive(Debug)]
pub struct Certified {
    folder: PathBuf,
    /// The certificate and the key, each in a file of its own.
    pub files: TlsFiles,
    pub cert_pem: String,
    pub key_pem: String,
    der: CertificateDer<'static>,
}

impl Certified {
    pub fn localhost() -> Self {
        let made = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        Self::of(made.cert.pem(), made.key_pair.serialize_pem())
    }

    /// This certificate for `localhost` and this key, each written to a file.
    pub fn of(cert_pem: String, key_pem: String) -> Self {
        static MADE: AtomicU32 = AtomicU32::new(0);
        let der = CertificateDer::from_pem_slice(cert_pem.as_bytes()).unwrap();
        let name = format!(
            "mds-tls-{}-{}",
            std::process::id(),
            MADE.fetch_add(1, SeqCst)
        );
        let folder = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&folder).unwrap();
        let files = TlsFiles {
            cert: folder.join("cert.pem"),
            key: folder.join("key.pem"),
            key_passphrase: None,
        };
        std::fs::write(&files.cert, &cert_pem).unwrap();
        std::fs::write(&files.key, &key_pem).unwrap();
        Self {
            folder,
            files,
            cert_pem,
            key_pem,
            der,
        }
    }

    /// The path of `name` in the folder, which nothing has written.
    pub fn path(&self, name: &str) -> PathBuf {
        self.folder.join(name)
    }

    /// A file `name` in the folder that holds `content`.
    pub fn file(&self, name: &str, content: &str) -> PathBuf {
        let path = self.path(name);
        std::fs::write(&path, content).unwrap();
        path
    }

    /// A broker on a new fake that serves TLS with this certificate, running.
    pub async fn serving(&self) -> Serving {
        let files = self.files.clone();
        Serving::configured(|config| config.tls = Some(files)).await
    }

    /// The TLS handshake of a client that trusts only this certificate. A failure hands back the
    /// connection under it.
    pub async fn handshake(
        &self,
        conn: Conn,
    ) -> Result<Conn<TlsStream<DuplexStream>>, (io::Error, DuplexStream)> {
        self.handshake_with(rustls::DEFAULT_VERSIONS, conn).await
    }

    /// The same handshake by a client that speaks only the TLS `versions`.
    pub async fn handshake_with(
        &self,
        versions: &[&'static rustls::SupportedProtocolVersion],
        conn: Conn,
    ) -> Result<Conn<TlsStream<DuplexStream>>, (io::Error, DuplexStream)> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(self.der.clone()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let name = ServerName::try_from("localhost").unwrap();
        let connecting = TlsConnector::from(Arc::new(config)).connect(name, conn.0);
        connecting.into_fallible().await.map(Conn)
    }

    /// A TLS connection to `serving`.
    pub async fn connect(&self, serving: &Serving) -> Conn<TlsStream<DuplexStream>> {
        let conn = serving.connect().await;
        let handshake = self.handshake(conn).await;
        handshake.unwrap_or_else(|(error, _)| panic!("expected a TLS handshake, got {error}"))
    }
}

impl Drop for Certified {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.folder);
    }
}

/// An encoded `ApiVersions` request.
pub fn api_versions_request(version: i16, correlation_id: i32) -> Bytes {
    let header = Header::Request {
        api_key: ApiVersionsRequest::KEY,
        api_version: version,
        correlation_id,
        client_id: Some("test".to_owned()),
    };
    let request = ApiVersionsRequest::default()
        .client_software_name(Some("test".to_owned()))
        .client_software_version(Some("1".to_owned()));
    Frame::request(header, request.into()).unwrap()
}

/// The correlation id and the response of an answer frame encoded at `version`.
pub fn decode_answer(frame: Bytes, version: i16) -> (i32, ApiVersionsResponse) {
    let frame = Frame::response_from_bytes(frame, ApiVersionsResponse::KEY, version).unwrap();
    (
        frame.correlation_id().unwrap(),
        ApiVersionsResponse::try_from(frame.body).unwrap(),
    )
}

/// A frame with this size prefix and these bytes.
pub fn framed(size: i32, bytes: &[u8]) -> Vec<u8> {
    let mut frame = size.to_be_bytes().to_vec();
    frame.extend_from_slice(bytes);
    frame
}

/// The (key, min, max) of each API the broker advertises.
pub fn advertised_ranges() -> Vec<(i16, i16, i16)> {
    advertised()
        .map(|(key, versions)| (key, versions.min, versions.max))
        .collect()
}
