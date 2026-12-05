//! Serves a pulicat server on connections the caller supplies: [`serve`] connects to the backend
//! from a [`Config`], builds the stores, bootstraps the chain record, starts the driver and
//! serves both gRPC services. The connections can be TCP listeners ([`Connections::bind`]) or any
//! other stream tonic accepts, such as `pulicat_proto::in_process`.
use crate::config::{BackendConfig, Config, Listen};
use crate::driver::{
    AnyStore, BackendClient, Driver, StoreFactory, Stores, bootstrap, random_replica_id,
};
use crate::pb::{admin_server::AdminServer, kv_server::KvServer};
use crate::service::{AdminService, KvService};
use crate::snapshots::{self, Snapshots};
use pulicat_adapters::{
    DynamoStore, PostgresStore, S3Store, connect, connect_postgres, connect_s3,
};
use pulicat_core::{CasStore, KeyPrefix, LogletConfig, TableName};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_stream::Stream;
use tonic::transport::Server;
use tonic::transport::server::{Connected, TcpIncoming};
use tracing::{Instrument, Span};

/// The error type of the start-up calls.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// A running server. Dropping it does not stop it; call [`Running::stop`].
#[derive(Debug)]
pub struct Running {
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
    span: Span,
}

/// Incoming connections for the two services. Any stream tonic's `serve_with_incoming` accepts.
#[derive(Debug)]
pub struct Connections<C, A> {
    /// Connections to the `Kv` service.
    pub client: C,
    /// Connections to the `Admin` service.
    pub admin: A,
}

/// The addresses [`Connections::bind`] bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bound {
    /// Where the `Kv` service listens (the real port when the address asked for port 0).
    pub client_addr: SocketAddr,
    /// Where the `Admin` service listens.
    pub admin_addr: SocketAddr,
}

impl Connections<TcpIncoming, TcpIncoming> {
    /// Binds both TCP listeners; also returns the bound addresses (port 0 resolves here).
    pub fn bind(listen: &Listen) -> Result<(Self, Bound), BoxError> {
        let client = TcpIncoming::bind(listen.client)?;
        let admin = TcpIncoming::bind(listen.admin)?;
        let bound = Bound {
            client_addr: client.local_addr()?,
            admin_addr: admin.local_addr()?,
        };
        Ok((Self { client, admin }, bound))
    }
}

/// Brings a server up on `connections`. Returns once the driver runs and both services are
/// started.
///
/// Logs go through `tracing`; the host process installs the subscriber. Every event the server
/// emits while serving is inside a `pulicat` span with the `virtual_table` field.
pub async fn serve<C, A, CIo, CErr, AIo, AErr>(
    connections: Connections<C, A>,
    config: Config,
) -> Result<Running, BoxError>
where
    C: Stream<Item = Result<CIo, CErr>> + Send + 'static,
    CIo: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
    CIo::ConnectInfo: Clone + Send + Sync + 'static,
    CErr: Into<BoxError> + Send + 'static,
    A: Stream<Item = Result<AIo, AErr>> + Send + 'static,
    AIo: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
    AIo::ConnectInfo: Clone + Send + Sync + 'static,
    AErr: Into<BoxError> + Send + 'static,
{
    let span = tracing::info_span!("pulicat", virtual_table = config.virtual_table.as_str());
    start(connections, config, span.clone())
        .instrument(span)
        .await
}

async fn start<C, A, CIo, CErr, AIo, AErr>(
    connections: Connections<C, A>,
    config: Config,
    span: Span,
) -> Result<Running, BoxError>
where
    C: Stream<Item = Result<CIo, CErr>> + Send + 'static,
    CIo: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
    CIo::ConnectInfo: Clone + Send + Sync + 'static,
    CErr: Into<BoxError> + Send + 'static,
    A: Stream<Item = Result<AIo, AErr>> + Send + 'static,
    AIo: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
    AIo::ConnectInfo: Clone + Send + Sync + 'static,
    AErr: Into<BoxError> + Send + 'static,
{
    let (client, meta, first_loglet) = Box::pin(connect_backend(&config)).await?;
    let meta = Arc::new(meta);
    bootstrap(&meta, first_loglet).await?;
    let factory = StoreFactory {
        client,
        virtual_table: config.virtual_table.clone(),
    };
    let stores = Stores {
        meta,
        loglets: BTreeMap::new(),
        factory: factory.clone(),
    };
    let admin = snapshots::admin_from(&config)?;
    let snapshot_store = admin.as_ref().map(|a| Arc::clone(&a.store));
    let read_chain = || {
        let meta = Arc::clone(&stores.meta);
        async move { snapshots::read_chain(&meta).await }
    };
    let start_state = Box::pin(snapshots::startup_state(
        snapshot_store.as_deref(),
        read_chain,
    ))
    .await?;
    let meta = Arc::clone(&stores.meta);
    let (mut driver, handle) = Driver::new(random_replica_id(), stores, config.tick);
    if let Some(kv) = start_state {
        driver = driver.with_state(kv);
    }
    if let Some(store) = snapshot_store {
        driver = driver.with_snapshots(Snapshots { store });
    }

    let (stop, stopped) = watch::channel(false);
    let kv = Server::builder()
        .add_service(KvServer::new(KvService::new(handle.clone())))
        .serve_with_incoming_shutdown(connections.client, wait_for(stopped.clone()));
    let admin = Server::builder()
        .add_service(AdminServer::new(AdminService::new(
            handle, factory, meta, admin,
        )))
        .serve_with_incoming_shutdown(connections.admin, wait_for(stopped));
    let tasks = vec![
        tokio::spawn(driver.run().instrument(span.clone())),
        tokio::spawn(
            async move {
                if let Err(e) = kv.await {
                    tracing::error!(service = "client", error = %e, "service stopped with an error");
                }
            }
            .instrument(span.clone()),
        ),
        tokio::spawn(
            async move {
                if let Err(e) = admin.await {
                    tracing::error!(service = "admin", error = %e, "service stopped with an error");
                }
            }
            .instrument(span.clone()),
        ),
    ];
    tracing::info!("serving");
    Ok(Running { stop, tasks, span })
}

/// Connects to the backend `config` names: its client, the store of the chain record and the
/// configuration of the first loglet.
async fn connect_backend(
    config: &Config,
) -> Result<(BackendClient, AnyStore, LogletConfig), BoxError> {
    let parts = match &config.backend {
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
        BackendConfig::S3 { endpoint, bucket } => {
            let client = connect_s3(endpoint, bucket)?;
            let meta = AnyStore::S3(S3Store::new(
                client,
                key_prefix(&config.meta_table)?,
                config.virtual_table.clone(),
            )?);
            let first = LogletConfig::S3 {
                bucket: bucket.clone(),
                prefix: key_prefix(&config.first_loglet_table)?,
            };
            (
                BackendClient::S3 {
                    endpoint: endpoint.clone(),
                },
                meta,
                first,
            )
        }
    };
    Ok(parts)
}

/// The S3 key prefix a table name stands for.
fn key_prefix(table: &TableName) -> Result<KeyPrefix, BoxError> {
    KeyPrefix::try_from(table.as_str().to_owned()).map_err(|e| e.to_string().into())
}

/// Hands out the stores a server runs on, so a test can supply in-memory ones.
pub trait StoreProvider {
    type Store: CasStore + 'static;
    /// The store that holds the chain record.
    fn meta_store(&self) -> Arc<Self::Store>;
    /// The store for the loglet with this configuration.
    fn loglet_store(&self, config: &LogletConfig) -> Arc<Self::Store>;
}

/// Like [`serve`], but takes its stores from `stores`, so a whole server can run in simulation.
#[allow(clippy::unused_async)]
pub async fn serve_with_stores<S: StoreProvider, C, A>(
    _stores: S,
    _connections: Connections<C, A>,
    _tick: Duration,
) -> Result<Running, BoxError> {
    unimplemented!("serving a server from injected stores, for whole-server simulation")
}

async fn wait_for(mut stopped: watch::Receiver<bool>) {
    // The sender lives in `Running`; if it is dropped the server stops too.
    let _ = stopped.wait_for(|stop| *stop).await;
}

impl Running {
    /// Stops accepting requests, lets requests in progress finish, and waits for the driver to
    /// exit.
    pub async fn stop(self) {
        async {
            let _ = self.stop.send(true);
            for task in self.tasks {
                let _ = task.await;
            }
            tracing::info!("stopped");
        }
        .instrument(self.span)
        .await;
    }
}
