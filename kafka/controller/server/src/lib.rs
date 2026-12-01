//! The controller's gRPC service. The controller reaches its pulicat store only through the
//! generated `pulicat.v1` clients in [`Pulicat`]; it links no other pulicat crate.
//!
//! The library installs no `tracing` subscriber; the host process does.
#![forbid(unsafe_code)]
#![allow(clippy::missing_errors_doc)]

mod not_built;
mod service;

use mds_kafka_proto::v1::controller_server::ControllerServer;
use pulicat_proto::v1::{
    GetRequest, ReadConsistency, Stale, admin_client::AdminClient, kv_client::KvClient,
    read_consistency::Level,
};
use service::ControllerService;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_stream::Stream;
use tonic::transport::server::Connected;
use tonic::transport::{Channel, Server};

/// The error type of the start-up call.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The pause between two tries while waiting for pulicat to answer.
const READY_RETRY: Duration = Duration::from_millis(50);

/// The key the readiness probe reads. Nothing is ever written under it.
const READY_KEY: &[u8] = b"controller/ready";

/// The controller's view of its pulicat store: generated `pulicat.v1` clients.
#[derive(Clone, Debug)]
pub struct Pulicat {
    /// Reads and writes of the store.
    pub kv: KvClient<Channel>,
    /// Operator calls of the store.
    pub admin: AdminClient<Channel>,
}

/// A running controller. Dropping it does not stop it; call [`Running::stop`].
#[derive(Debug)]
pub struct Running {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

/// Waits until pulicat answers (a stale `Get` of a fixed key, retried with a short pause, bounded
/// by `ready_timeout`), then serves the `Controller` service on `incoming` (TCP or any stream
/// tonic accepts).
pub async fn serve<I, IO, IE>(
    incoming: I,
    pulicat: Pulicat,
    ready_timeout: Duration,
) -> Result<Running, BoxError>
where
    I: Stream<Item = Result<IO, IE>> + Send + 'static,
    IO: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
    IO::ConnectInfo: Clone + Send + Sync + 'static,
    IE: Into<BoxError> + Send + 'static,
{
    wait_until_ready(&pulicat, ready_timeout).await?;
    let (stop, mut stopped) = watch::channel(false);
    let server = Server::builder()
        .add_service(ControllerServer::new(ControllerService::new(pulicat)))
        .serve_with_incoming_shutdown(incoming, async move {
            // The sender lives in `Running`; if it is dropped the server stops too.
            let _ = stopped.wait_for(|stop| *stop).await;
        });
    let task = tokio::spawn(async move {
        if let Err(e) = server.await {
            tracing::error!(error = %e, "controller service stopped with an error");
        }
    });
    tracing::info!("controller serving");
    Ok(Running { stop, task })
}

async fn wait_until_ready(pulicat: &Pulicat, ready_timeout: Duration) -> Result<(), BoxError> {
    let mut kv = pulicat.kv.clone();
    let probe = async {
        loop {
            let request = GetRequest {
                key: READY_KEY.to_vec(),
                consistency: Some(ReadConsistency {
                    level: Some(Level::Stale(Stale {})),
                }),
            };
            match kv.get(request).await {
                Ok(_) => return,
                Err(status) => {
                    tracing::debug!(%status, "pulicat is not answering yet");
                    tokio::time::sleep(READY_RETRY).await;
                }
            }
        }
    };
    tokio::time::timeout(ready_timeout, probe)
        .await
        .map_err(|_| format!("pulicat did not answer within {ready_timeout:?}").into())
}

impl Running {
    /// Stops accepting requests, lets requests in progress finish and waits for the service to
    /// exit.
    pub async fn stop(self) {
        let _ = self.stop.send(true);
        let _ = self.task.await;
        tracing::info!("controller stopped");
    }
}
