//! A pulicat server for each of the `cluster` and `groups` tables and a broker, all in this process
//! on localhost TCP ports, for a `manifester` run without `KAFKA_BOOTSTRAP`. The pulicat servers
//! run on in-memory stores and the broker puts its files in an in-memory bucket, so the suite needs
//! no database; the broker dials pulicat over TCP as in production.
use std::{error::Error, net::SocketAddr, sync::Arc, time::Duration};

use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_broker_server::{config::BrokerConfig, env::Env as BrokerEnv, lifecycle, listener};
use mds_kafka_broker_storage::kv::Kv;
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

/// The servers. They run until this is dropped or the process exits.
#[derive(Debug)]
pub struct Local {
    /// The broker's `host:port`.
    pub bootstrap: String,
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

/// Starts the pulicat servers, then the broker on them, on `runtime`.
pub fn start(runtime: &tokio::runtime::Runtime) -> Result<Local, BoxError> {
    runtime.block_on(async {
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
        let config = BrokerConfig::new(NodeId(0), addr.ip().to_string(), addr.port());
        let bucket = Arc::new(InMemory::new());
        let process =
            lifecycle::start(config, cluster_kv, groups_kv, bucket.clone(), bucket, env).await?;
        let broker = tokio::spawn(process.run(incoming, std::future::pending()));
        Ok(Local {
            bootstrap: addr.to_string(),
            _pulicat: [cluster, groups],
            _broker: broker,
        })
    })
}
