//! What the load measurements share: a bucket in memory with a set delay for each call, pulicat on
//! in-memory stores, brokers started on them, and readers of the process's metrics and memory.
use bytes::Bytes;
use futures::stream::BoxStream;
use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_broker_server::{config::BrokerConfig, env::Env as BrokerEnv, lifecycle, listener};
use mds_kafka_broker_storage::kv::Kv;
use mds_kafka_conformance::Client;
use mds_kafka_protocol::create_topics_request::CreatableTopic;
use mds_kafka_protocol::{CreateTopicsRequest, Frame};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use object_store::memory::InMemory;
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartId, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_server::config::{Config, Listen};
use pulicat_server::env::{DynStore, Env, Injected};
use pulicat_server::run::{Connections, Running, serve_with};
use pulicat_server_sim::SimStore;
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::tcp::OwnedReadHalf;
use tokio::time::sleep;
use tonic::transport::{Channel, Endpoint};

/// A bucket in memory whose puts take `put`, whose gets take `get`, and whose puts fail while
/// `failing` is set.
#[derive(Debug)]
pub struct SlowBucket {
    objects: InMemory,
    put: Duration,
    get: Duration,
    pub failing: AtomicBool,
}

impl SlowBucket {
    pub fn new(put: Duration, get: Duration, failing: bool) -> Arc<Self> {
        Arc::new(Self {
            objects: InMemory::new(),
            put,
            get,
            failing: AtomicBool::new(failing),
        })
    }
}

impl fmt::Display for SlowBucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SlowBucket")
    }
}

#[async_trait::async_trait]
impl ObjectStore for SlowBucket {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        sleep(self.put).await;
        if self.failing.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "SlowBucket",
                source: "the bucket is failing".into(),
            });
        }
        self.objects.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        refused("written in parts")
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        sleep(self.get).await;
        self.objects.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        refused("deleted")
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        refused("listed")
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        refused("listed")
    }

    async fn copy_opts(
        &self,
        _: &Path,
        _: &Path,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        refused("copied")
    }
}

#[async_trait::async_trait]
impl MultipartStore for SlowBucket {
    async fn create_multipart(&self, _: &Path) -> object_store::Result<MultipartId> {
        refused("written in parts")
    }

    async fn put_part(
        &self,
        _: &Path,
        _: &MultipartId,
        _: usize,
        _: PutPayload,
    ) -> object_store::Result<PartId> {
        refused("written in parts")
    }

    async fn complete_multipart(
        &self,
        _: &Path,
        _: &MultipartId,
        _: Vec<PartId>,
    ) -> object_store::Result<PutResult> {
        refused("written in parts")
    }

    async fn abort_multipart(&self, _: &Path, _: &MultipartId) -> object_store::Result<()> {
        refused("written in parts")
    }
}

fn refused<T>(what: &str) -> T {
    panic!("the files of a broker are never {what}")
}

/// The metrics of this process, installed once.
pub fn metrics() -> &'static PrometheusHandle {
    static METRICS: OnceLock<PrometheusHandle> = OnceLock::new();
    METRICS.get_or_init(|| PrometheusBuilder::new().install_recorder().unwrap())
}

/// The value of `name` from the environment, else `default`.
pub fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

/// The value of the metric `name` without labels, 0 when it was never recorded.
pub fn value(metrics: &PrometheusHandle, name: &str) -> f64 {
    let text = metrics.render();
    let found = text
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
    found.map_or(0.0, |v| v.parse().unwrap())
}

/// The resident memory of this process, in bytes, and its CPU use, in percent of one core, as
/// `ps` reports them.
pub fn resident() -> (u64, f64) {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=,%cpu=", "-p", &pid])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    let mut fields = text.split_whitespace();
    let rss: u64 = fields.next().unwrap().parse().unwrap();
    let cpu: f64 = fields.next().unwrap().replace(',', ".").parse().unwrap();
    (rss * 1024, cpu)
}

/// Pulicat on in-memory stores, one server for each table, and the bucket the brokers started on
/// it put their files in.
pub struct Cluster {
    _pulicat: [Running; 2],
    /// Channels to the servers of the `cluster` and `groups` tables.
    channels: [Channel; 2],
    bucket: Arc<SlowBucket>,
}

/// Starts a pulicat server of the table `table` on in-memory stores, on localhost, and returns it
/// with a channel to its clients.
async fn pulicat(table: &str) -> (Running, Channel) {
    let config = Config::from_lookup(|name| match name {
        "PULICAT_VIRTUAL_TABLE" => Some(table.to_owned()),
        "PULICAT_META_TABLE" => Some("meta".to_owned()),
        "PULICAT_LOGLET_TABLE" => Some("loglet".to_owned()),
        _ => None,
    })
    .unwrap();
    let loglets = SimStore::new(1);
    let injected = Injected {
        meta: Arc::new(SimStore::new(2)),
        loglets: Arc::new(move |_| Some(Arc::new(loglets.clone()) as Arc<dyn DynStore>)),
        snapshots: None,
    };
    let env = Env {
        backend: Some(injected),
        ..Env::real()
    };
    let localhost: SocketAddr = ([127, 0, 0, 1], 0).into();
    let listen = Listen {
        client: localhost,
        admin: localhost,
    };
    let (connections, bound) = Connections::bind(&listen).unwrap();
    let server = serve_with(env, connections, config).await.unwrap();
    let address = format!("http://{}", bound.client_addr);
    (
        server,
        Endpoint::from_shared(address).unwrap().connect_lazy(),
    )
}

impl Cluster {
    /// Starts pulicat on localhost.
    pub async fn start(bucket: Arc<SlowBucket>) -> Self {
        let (cluster_server, cluster) = pulicat("cluster").await;
        let (groups_server, groups) = pulicat("groups").await;
        Self {
            _pulicat: [cluster_server, groups_server],
            channels: [cluster, groups],
            bucket,
        }
    }

    /// Starts broker `node` on this cluster, with `configure` applied to its settings, and returns
    /// its address.
    pub async fn broker(&self, node: i32, configure: impl FnOnce(&mut BrokerConfig)) -> String {
        let localhost: SocketAddr = ([127, 0, 0, 1], 0).into();
        let env = BrokerEnv::real();
        let client = |channel: &Channel| {
            let (random, wall) = (env.random.clone(), env.wall.clone());
            let retry_for = Duration::from_secs(10);
            Kv::new(KvClient::new(channel.clone()), random, wall, retry_for)
        };
        let [cluster, groups] = self.channels.each_ref().map(client);
        let (incoming, addr) = listener::bind(localhost).await.unwrap();
        let mut config = BrokerConfig::new(NodeId(node), addr.ip().to_string(), addr.port());
        configure(&mut config);
        let bucket = Arc::clone(&self.bucket);
        let process = lifecycle::start(config, cluster, groups, bucket.clone(), bucket, env)
            .await
            .unwrap();
        tokio::spawn(process.run(incoming, std::future::pending()));
        addr.to_string()
    }
}

/// Creates topic `name` with `partitions` partitions.
pub async fn create_topic(admin: &mut Client, name: &str, partitions: i32) {
    let mut topic = CreatableTopic::default();
    name.clone_into(&mut topic.name);
    topic.num_partitions = partitions;
    topic.replication_factor = 1;
    topic.assignments = Some(Vec::new());
    topic.configs = Some(Vec::new());
    let mut request = CreateTopicsRequest::default().topics(Some(vec![topic]));
    request.timeout_ms = 30_000;
    request.validate_only = Some(false);
    let answer = admin.call(7, request).await.unwrap();
    assert_eq!(answer.topics.unwrap()[0].error_code, 0);
}

/// The next answer on `read`, to a request of `api_key` at `version`; `None` when the connection
/// ended.
pub async fn read_answer(read: &mut OwnedReadHalf, api_key: i16, version: i16) -> Option<Frame> {
    let size = read.read_i32().await.ok()?;
    let mut answer = vec![0; 4 + usize::try_from(size).ok()?];
    answer[..4].copy_from_slice(&size.to_be_bytes());
    read.read_exact(&mut answer[4..]).await.ok()?;
    Frame::response_from_bytes(Bytes::from(answer), api_key, version).ok()
}
