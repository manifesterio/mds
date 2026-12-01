//! The broker process side: registers with the controller over gRPC and (not built yet) serves
//! the Kafka protocol to clients.
//!
//! The library installs no `tracing` subscriber; the host process does.
#![forbid(unsafe_code)]
#![allow(clippy::missing_errors_doc)]

mod not_built;

use mds_kafka_proto::v1::{RegisterBrokerRequest, controller_client::ControllerClient};
use not_built::not_built;
use tonic::transport::Channel;
use tonic::{Code, Status};

/// The error type of the start-up call.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// A running broker. Dropping it does not stop it; call [`Running::stop`].
#[derive(Debug)]
pub struct Running {
    broker_id: u64,
    registration: Result<(), Status>,
}

/// Starts the broker: registers with the controller over gRPC once, keeps the answer, and (not
/// built yet) would serve the Kafka protocol to clients.
///
/// A controller that answers with an error status, such as `UNIMPLEMENTED`, is not an error of
/// `start`: the status is logged and kept in [`Running::registration`]. A failure to reach the
/// controller at all (status `UNAVAILABLE`) is an error of `start`.
pub async fn start(controller: Channel, broker_id: u64) -> Result<Running, BoxError> {
    let registration = ControllerClient::new(controller)
        .register_broker(RegisterBrokerRequest { broker_id })
        .await
        .map(|_| ());
    match &registration {
        Ok(()) => tracing::info!(broker_id, "registered with the controller"),
        Err(status) if status.code() == Code::Unavailable => {
            return Err(format!("could not reach the controller: {status}").into());
        }
        Err(status) => {
            tracing::warn!(broker_id, %status, "the controller did not accept the registration");
        }
    }
    not_built("serving the Kafka protocol to clients");
    Ok(Running {
        broker_id,
        registration,
    })
}

impl Running {
    /// The controller's answer to this broker's registration.
    pub fn registration(&self) -> &Result<(), Status> {
        &self.registration
    }

    /// Stops the broker.
    #[allow(clippy::unused_async)]
    pub async fn stop(self) {
        tracing::info!(broker_id = self.broker_id, "broker stopped");
    }
}
