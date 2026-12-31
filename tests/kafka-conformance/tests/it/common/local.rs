//! Two clusters in this process on localhost TCP ports, for a `manifester` run without
//! `KAFKA_BOOTSTRAP`: one with a plaintext broker and one with a TLS broker. Each has a pulicat
//! server for each of the `cluster` and `groups` tables and one broker. The pulicat servers run on
//! in-memory stores and a broker puts its files in an in-memory bucket, so the suite needs no
//! database; a broker dials pulicat over TCP as in production.
use std::{error::Error, fs, net::SocketAddr, path::Path, sync::Arc, time::Duration};

use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_broker_server::{
    config::{BrokerConfig, TlsFiles},
    env::Env as BrokerEnv,
    lifecycle, listener,
};
use mds_kafka_broker_storage::kv::Kv;
use mds_kafka_conformance::TlsEndpoint;
use object_store::memory::InMemory;
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_server::{
    config::{Config, Listen},
    env::{DynStore, Env, Injected},
    run::{Connections, Running, serve_with},
};
use pulicat_server_sim::SimStore;
use tokio::task::JoinHandle;
use tonic::transport::Endpoint;

type BoxError = Box<dyn Error + Send + Sync>;

/// How long the broker sends a write to pulicat again while its outcome is unknown.
const RETRY_FOR: Duration = Duration::from_secs(10);

/// The two clusters. They run until this is dropped or the process exits.
#[derive(Debug)]
pub struct Local {
    /// The plaintext broker's `host:port`.
    pub bootstrap: String,
    /// The TLS broker, or why it did not start.
    pub tls: Result<TlsEndpoint, String>,
    _plaintext: Cluster,
    _tls: Option<Cluster>,
}

/// One broker and its pulicat servers.
#[derive(Debug)]
struct Cluster {
    bootstrap: String,
    _pulicat: [Running; 2],
    _broker: JoinHandle<()>,
}

/// Starts a pulicat server of the table `table` on in-memory stores, and returns it with the
/// endpoint of its clients.
async fn pulicat(table: &str) -> Result<(Running, Endpoint), BoxError> {
    let config = Config::from_lookup(|name| match name {
        "PULICAT_VIRTUAL_TABLE" => Some(table.to_owned()),
        "PULICAT_META_TABLE" => Some("meta".to_owned()),
        "PULICAT_LOGLET_TABLE" => Some("loglet".to_owned()),
        _ => None,
    })?;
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
    let (connections, bound) = Connections::bind(&listen)?;
    let server = serve_with(env, connections, config).await?;
    let endpoint = Endpoint::from_shared(format!("http://{}", bound.client_addr))?;
    Ok((server, endpoint))
}

/// Starts the pulicat servers, then the broker on them. With `tls`, the broker serves TLS.
async fn cluster(tls: Option<TlsFiles>) -> Result<Cluster, BoxError> {
    let (cluster, cluster_endpoint) = pulicat("cluster").await?;
    let (groups, groups_endpoint) = pulicat("groups").await?;
    let env = BrokerEnv::real();
    let client = |endpoint: Endpoint| {
        let channel = endpoint.connect_lazy();
        let (random, wall) = (env.random.clone(), env.wall.clone());
        Kv::new(KvClient::new(channel), random, wall, RETRY_FOR)
    };
    let (cluster_kv, groups_kv) = (client(cluster_endpoint), client(groups_endpoint));
    let localhost: SocketAddr = ([127, 0, 0, 1], 0).into();
    let (incoming, addr) = listener::bind(localhost).await?;
    let mut config = BrokerConfig::new(NodeId(0), addr.ip().to_string(), addr.port());
    config.tls = tls;
    let bucket = Arc::new(InMemory::new());
    let process = lifecycle::start(config, cluster_kv, groups_kv, bucket, env).await?;
    let broker = tokio::spawn(process.run(incoming, std::future::pending()));
    Ok(Cluster {
        bootstrap: addr.to_string(),
        _pulicat: [cluster, groups],
        _broker: broker,
    })
}

/// Writes a new self-signed certificate for localhost and 127.0.0.1, and its key, to a folder of
/// this run under the build folder.
fn certificate() -> Result<TlsFiles, BoxError> {
    let names = ["localhost".to_owned(), "127.0.0.1".to_owned()];
    let made = rcgen::generate_simple_self_signed(names)?;
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("tls-{}", std::process::id()));
    fs::create_dir_all(&folder)?;
    let files = TlsFiles {
        cert: folder.join("cert.pem"),
        key: folder.join("key.pem"),
        key_passphrase: None,
    };
    fs::write(&files.cert, made.cert.pem())?;
    fs::write(&files.key, made.key_pair.serialize_pem())?;
    Ok(files)
}

/// Starts both clusters on `runtime`. A TLS broker that does not start, even by a panic, fails only
/// the cases that need it.
pub fn start(runtime: &tokio::runtime::Runtime) -> Result<Local, BoxError> {
    runtime.block_on(async {
        let plaintext = cluster(None).await?;
        let files = certificate()?;
        let ca = files.cert.clone();
        let tls = match tokio::spawn(cluster(Some(files))).await {
            Ok(Ok(cluster)) => Ok(cluster),
            Ok(Err(e)) => Err(e.to_string()),
            Err(e) => Err(e.to_string()),
        };
        let endpoint = match &tls {
            Ok(cluster) => Ok(TlsEndpoint {
                bootstrap: cluster.bootstrap.clone(),
                ca,
            }),
            Err(why) => Err(format!("the TLS broker did not start: {why}")),
        };
        Ok(Local {
            bootstrap: plaintext.bootstrap.clone(),
            tls: endpoint,
            _plaintext: plaintext,
            _tls: tls.ok(),
        })
    })
}
