//! Serves a pulicat server on connections the caller supplies: [`serve`] connects to the backend
//! from a [`Config`], builds the stores, bootstraps the chain record, starts the driver and
//! serves both gRPC services. The connections can be TCP listeners ([`Connections::bind`]) or any
//! other stream tonic accepts, such as `pulicat_proto::in_process`.
use crate::BoxError;
use crate::admin::{PulicatAdmin, admin_from};
use crate::config::{BackendConfig, Config, Listen};
use crate::driver::Driver;
use crate::env::Env;
use crate::pb::{admin_server::AdminServer, kv_server::KvServer};
use crate::service::{AdminService, KvService};
use crate::snapshots::{self, Snapshots};
use crate::stores::{AnyStore, BackendClient, StoreFactory, Stores, bootstrap};
use pulicat_adapters::{
    DynamoStore, PostgresStore, S3Store, connect, connect_postgres, connect_s3,
};
use pulicat_core::{KeyPrefix, LogletConfig, TableName};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_stream::Stream;
use tonic::transport::Server;
use tonic::transport::server::{Connected, TcpIncoming};
use tracing::{Instrument, Span};

/// The most `Kv` requests one client connection may have in progress. A request over it is
/// refused at once with `RESOURCE_EXHAUSTED` rather than queued, so that under overload a caller
/// hears no instead of waiting until its own deadline passes.
pub const MAX_REQUESTS_PER_CONNECTION: usize = 256;

/// A running server. Dropping it does not stop it; call [`Running::stop`].
#[derive(Debug)]
pub struct Running {
    stop: watch::Sender<bool>,
    /// The driver and the two services, by name. A task is taken out once it is seen to end.
    tasks: Vec<(&'static str, Option<JoinHandle<()>>)>,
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
        // Without this the kernel can hold the end of a reply until the client acknowledges the
        // start of it, which takes a Linux client about 40 ms.
        let client = TcpIncoming::bind(listen.client)?.with_nodelay(Some(true));
        let admin = TcpIncoming::bind(listen.admin)?;
        let bound = Bound {
            client_addr: client.local_addr()?,
            admin_addr: admin.local_addr()?,
        };
        Ok((Self { client, admin }, bound))
    }
}

/// Brings a server up on `connections` with real ids and the real backend. Returns once the
/// driver runs and both services are started.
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
    serve_with(Env::real(), connections, config).await
}

/// Like [`serve`], but takes the replica ids, the snapshot encoder and optionally the stores from
/// `env`.
pub async fn serve_with<C, A, CIo, CErr, AIo, AErr>(
    env: Env,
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
    let serving = span.clone();
    let start = async move {
        let (client, meta, first_loglet) = Box::pin(connect_backend(&config, &env)).await?;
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
        let admin = admin_from(&config, &env)?;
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
        let (driver, handle) = Driver::new(env.ids.next(), stores, config.tick);
        let kv_service = KvService::new(handle.clone());
        let mut driver = driver
            .with_ids(env.ids.clone())
            .with_requests(kv_service.requests())
            .with_store_timeout(config.request_timeout());
        if let Some(kv) = start_state {
            driver = driver.with_state(kv);
        }
        if let Some(store) = snapshot_store {
            driver = driver.with_snapshots(Snapshots { store });
        }

        let (stop, stopped) = watch::channel(false);
        let received = handle.telemetry().received.clone();
        // Load shedding refuses a request over the limit at once. Without it the request would
        // wait for a free slot, and its deadline only starts counting once it has one. The trace
        // hook runs for every request before that limit, so it counts them all as they arrive;
        // the span it returns is the empty one tonic uses without a hook.
        let kv = Server::builder()
            .concurrency_limit_per_connection(MAX_REQUESTS_PER_CONNECTION)
            .load_shed(true)
            .trace_fn(move |_| {
                received.increment(1);
                Span::none()
            })
            .add_service(KvServer::new(kv_service))
            .serve_with_incoming_shutdown(connections.client, wait_for(stopped.clone()));
        let admin = Server::builder()
            .add_service(AdminServer::new(AdminService::new(PulicatAdmin::new(
                handle, factory, meta, admin,
            ))))
            .serve_with_incoming_shutdown(connections.admin, wait_for(stopped));
        let driver = tokio::spawn(driver.run().instrument(span.clone()));
        let kv = tokio::spawn(
            async move {
                if let Err(e) = kv.await {
                    tracing::error!(service = "client", error = %e, "service stopped with an error");
                }
            }
            .instrument(span.clone()),
        );
        let admin = tokio::spawn(
            async move {
                if let Err(e) = admin.await {
                    tracing::error!(service = "admin", error = %e, "service stopped with an error");
                }
            }
            .instrument(span.clone()),
        );
        let tasks = vec![
            ("driver", Some(driver)),
            ("client service", Some(kv)),
            ("admin service", Some(admin)),
        ];
        tracing::info!("serving");
        Ok(Running { stop, tasks, span })
    };
    Box::pin(start).instrument(serving).await
}

/// Connects to the backend `config` names, or takes `env`'s stores: its client, the store of
/// the chain record and the configuration of the first loglet.
async fn connect_backend(
    config: &Config,
    env: &Env,
) -> Result<(BackendClient, AnyStore, LogletConfig), BoxError> {
    let table = config.first_loglet_table.clone();
    let first = match &config.backend {
        BackendConfig::Dynamo(_) => LogletConfig::Dynamo { table },
        BackendConfig::Postgres(_) => LogletConfig::Postgres { table },
        BackendConfig::S3 { bucket, .. } => LogletConfig::S3 {
            bucket: bucket.clone(),
            prefix: key_prefix(&table)?,
        },
    };
    if let Some(injected) = &env.backend {
        let meta = AnyStore::Injected(Arc::clone(&injected.meta));
        return Ok((BackendClient::Injected(injected.clone()), meta, first));
    }
    let (client, meta) = match &config.backend {
        BackendConfig::Dynamo(endpoint) => {
            let client = connect(endpoint).await;
            let meta = DynamoStore::new(
                client.clone(),
                config.meta_table.clone(),
                config.virtual_table.clone(),
            )?;
            (BackendClient::Dynamo(client), AnyStore::Dynamo(meta))
        }
        BackendConfig::Postgres(endpoint) => {
            let client = connect_postgres(endpoint)?;
            let meta = PostgresStore::new(
                client.clone(),
                config.meta_table.clone(),
                config.virtual_table.clone(),
            )?;
            (BackendClient::Postgres(client), AnyStore::Postgres(meta))
        }
        BackendConfig::S3 { endpoint, bucket } => {
            let meta = S3Store::new(
                connect_s3(endpoint, bucket)?,
                key_prefix(&config.meta_table)?,
                config.virtual_table.clone(),
            )?;
            let client = BackendClient::S3 {
                endpoint: endpoint.clone(),
            };
            (client, AnyStore::S3(meta))
        }
    };
    Ok((client, meta, first))
}

/// The S3 key prefix a table name stands for.
fn key_prefix(table: &TableName) -> Result<KeyPrefix, BoxError> {
    KeyPrefix::try_from(table.as_str().to_owned()).map_err(|e| e.to_string().into())
}

async fn wait_for(mut stopped: watch::Receiver<bool>) {
    // The sender lives in `Running`; if it is dropped the server stops too.
    let _ = stopped.wait_for(|stop| *stop).await;
}

impl Running {
    /// Waits until the driver or one of the two services ends, logs which one, and returns an
    /// error naming it. None of them ends before [`Running::stop`] unless it fails (the driver by
    /// panicking), and the server cannot serve after that, so the caller should exit. Never
    /// resolves while all three run. Dropping the future is safe, and `stop` may still be called
    /// afterwards.
    pub async fn failed(&mut self) -> BoxError {
        let (name, result) = std::future::poll_fn(|cx| {
            for (name, task) in &mut self.tasks {
                if let Some(handle) = task
                    && let Poll::Ready(result) = Pin::new(handle).poll(cx)
                {
                    *task = None;
                    return Poll::Ready((*name, result));
                }
            }
            Poll::Pending
        })
        .await;
        let error = match result {
            Ok(()) => format!("the {name} stopped before the server was stopped"),
            Err(e) => format!("the {name} failed: {e}"),
        };
        self.span
            .in_scope(|| tracing::error!(task = name, %error, "the server cannot serve"));
        error.into()
    }

    /// Stops accepting requests, lets requests in progress finish, and waits for the driver to
    /// exit.
    pub async fn stop(self) {
        async {
            let _ = self.stop.send(true);
            for task in self.tasks.into_iter().filter_map(|(_, task)| task) {
                let _ = task.await;
            }
            tracing::info!("stopped");
        }
        .instrument(self.span)
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_stream::StreamExt;

    #[tokio::test]
    async fn accepted_client_connections_have_tcp_nodelay_set() {
        let any_port = "127.0.0.1:0".parse().unwrap();
        let (mut connections, bound) = Connections::bind(&Listen {
            client: any_port,
            admin: any_port,
        })
        .unwrap();
        let _client = std::net::TcpStream::connect(bound.client_addr).unwrap();
        let accepted = connections.client.next().await.unwrap().unwrap();
        assert!(accepted.nodelay().unwrap());
    }
}
