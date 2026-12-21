//! A pulicat server of the `cluster` table and a broker, both in this process on localhost TCP
//! ports, for a `manifester` run without `KAFKA_BOOTSTRAP`. The pulicat server runs on in-memory
//! stores and the broker puts its files in an in-memory bucket, so the suite needs no database;
//! the broker dials pulicat over TCP as in production.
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

/// The two servers. They run until this is dropped or the process exits.
#[derive(Debug)]
pub struct Local {
    /// The broker's `host:port`.
    pub bootstrap: String,
    _pulicat: Running,
    _broker: JoinHandle<()>,
}

/// Starts the pulicat server, then the broker on it, on `runtime`.
pub fn start(runtime: &tokio::runtime::Runtime) -> Result<Local, BoxError> {
    runtime.block_on(async {
        let config = Config::from_lookup(|name| match name {
            "PULICAT_VIRTUAL_TABLE" => Some("cluster".to_owned()),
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
        let pulicat = serve_with(env, connections, config).await?;

        let channel = Endpoint::from_shared(format!("http://{}", bound.client_addr))?;
        let env = BrokerEnv::real();
        let kv = Kv::new(
            KvClient::new(channel.connect_lazy()),
            env.random.clone(),
            env.wall.clone(),
            RETRY_FOR,
        );
        let (incoming, addr) = listener::bind(localhost).await?;
        let config = BrokerConfig::new(NodeId(0), addr.ip().to_string(), addr.port());
        let process = lifecycle::start(config, kv, Arc::new(InMemory::new()), env).await?;
        let broker = tokio::spawn(process.run(incoming, std::future::pending()));
        Ok(Local {
            bootstrap: addr.to_string(),
            _pulicat: pulicat,
            _broker: broker,
        })
    })
}
