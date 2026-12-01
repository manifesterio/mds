//! Starts a server from a [`Config`]: connects, builds the stores, bootstraps the chain record,
//! starts the driver and serves both gRPC services. `main` and the tests use the same code.
use crate::config::{BackendConfig, Config};
use crate::driver::{
    AnyStore, BackendClient, Driver, StoreFactory, Stores, bootstrap, random_replica_id,
};
use crate::pb::{admin_server::AdminServer, kv_server::KvServer};
use crate::service::{AdminService, KvService};
use pulicat_adapters::{DynamoStore, PostgresStore, connect, connect_postgres};
use pulicat_core::{CasStore, LogletConfig};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// A running server. Dropping it does not stop it; call [`Running::stop`].
#[derive(Debug)]
pub struct Running {
    /// Where the `Kv` service listens (the real port when the config asked for port 0).
    pub client_addr: SocketAddr,
    /// Where the `Admin` service listens.
    pub admin_addr: SocketAddr,
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

/// Brings a server up. Returns once both services accept connections.
pub async fn start(config: Config) -> Result<Running, BoxError> {
    let (client, meta, first_loglet) = match &config.backend {
        BackendConfig::Dynamo(endpoint) => {
            let client = connect(endpoint).await;
            let meta = AnyStore::Dynamo(DynamoStore::new(
                client.clone(),
                config.meta_table.clone(),
                config.virtual_table.clone(),
            )?);
            let first = LogletConfig::Dynamo {
                table: config.first_loglet_table.clone(),
            };
            (BackendClient::Dynamo(client), meta, first)
        }
        BackendConfig::Postgres(endpoint) => {
            let client = connect_postgres(endpoint)?;
            let meta = AnyStore::Postgres(PostgresStore::new(
                client.clone(),
                config.meta_table.clone(),
                config.virtual_table.clone(),
            )?);
            let first = LogletConfig::Postgres {
                table: config.first_loglet_table.clone(),
            };
            (BackendClient::Postgres(client), meta, first)
        }
    };
    let meta = Arc::new(meta);
    bootstrap(&meta, first_loglet).await?;
    let stores = Stores {
        meta,
        loglets: BTreeMap::new(),
        factory: StoreFactory {
            client,
            virtual_table: config.virtual_table.clone(),
        },
    };
    let (driver, handle) = Driver::new(random_replica_id(), stores, config.tick);

    let kv_incoming = TcpIncoming::bind(config.listen)?;
    let admin_incoming = TcpIncoming::bind(config.admin_listen)?;
    let client_addr = kv_incoming.local_addr()?;
    let admin_addr = admin_incoming.local_addr()?;

    let (stop, stopped) = watch::channel(false);
    let kv = Server::builder()
        .add_service(KvServer::new(KvService::new(handle.clone())))
        .serve_with_incoming_shutdown(kv_incoming, wait_for(stopped.clone()));
    let admin = Server::builder()
        .add_service(AdminServer::new(AdminService::new(handle)))
        .serve_with_incoming_shutdown(admin_incoming, wait_for(stopped));
    let tasks = vec![
        tokio::spawn(driver.run()),
        tokio::spawn(async move {
            if let Err(e) = kv.await {
                eprintln!("client service stopped: {e}");
            }
        }),
        tokio::spawn(async move {
            if let Err(e) = admin.await {
                eprintln!("admin service stopped: {e}");
            }
        }),
    ];
    Ok(Running {
        client_addr,
        admin_addr,
        stop,
        tasks,
    })
}

/// Hands out the stores a server runs on, so a test can supply in-memory ones.
pub trait StoreProvider {
    type Store: CasStore + 'static;
    /// The store that holds the chain record.
    fn meta_store(&self) -> Arc<Self::Store>;
    /// The store for the loglet with this configuration.
    fn loglet_store(&self, config: &LogletConfig) -> Arc<Self::Store>;
}

/// Like [`start`], but serves on the given incoming connections (client service first, admin
/// service second) and takes its stores from `stores`, so a whole server can run in simulation.
#[allow(clippy::unused_async)]
pub async fn start_with<S: StoreProvider, I>(
    _stores: S,
    _client_incoming: I,
    _admin_incoming: I,
    _tick: Duration,
) -> Result<Running, BoxError> {
    unimplemented!(
        "starting a server on injected connections and stores, for whole-server simulation"
    )
}

async fn wait_for(mut stopped: watch::Receiver<bool>) {
    // The sender lives in `Running`; if it is dropped the server stops too.
    let _ = stopped.wait_for(|stop| *stop).await;
}

impl Running {
    /// Stops accepting requests, lets requests in progress finish, and waits for the driver to
    /// exit.
    pub async fn stop(self) {
        let _ = self.stop.send(true);
        for task in self.tasks {
            let _ = task.await;
        }
    }
}
