//! Starts a server from a [`Config`]: connects, builds the stores, bootstraps the chain record,
//! starts the driver and serves both gRPC services. `main` and the tests use the same code.
use crate::config::Config;
use crate::driver::{AnyStore, Driver, StoreFactory, Stores, bootstrap, random_replica_id};
use crate::pb::{admin_server::AdminServer, kv_server::KvServer};
use crate::service::{AdminService, KvService};
use pulicat_adapters::{DynamoStore, connect};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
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
    let client = connect(&config.dynamo).await;
    let meta = Arc::new(AnyStore::Dynamo(DynamoStore::new(
        client.clone(),
        config.meta_table.clone(),
        config.virtual_table.clone(),
    )));
    bootstrap(&meta, &config.first_loglet_table).await?;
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
