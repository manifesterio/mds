//! Brings the chosen roles up and stops them.
use crate::config::{BrokerConfig, Config, ControllerConfig};
use mds_kafka_broker_server as broker;
use mds_kafka_controller_server as controller;
use pulicat_proto::in_process;
use pulicat_proto::v1::{admin_client::AdminClient, kv_client::KvClient};
use pulicat_server::run::{Connections, serve as serve_pulicat};
use std::net::{IpAddr, SocketAddr};
use tonic::transport::Endpoint;
use tonic::transport::server::TcpIncoming;

pub use broker::BoxError;

/// The roles of a running process. Dropping it does not stop them; call [`Running::stop`].
#[derive(Debug, Default)]
pub struct Running {
    pulicat: Option<pulicat_server::run::Running>,
    controller: Option<controller::Running>,
    controller_addr: Option<SocketAddr>,
    broker: Option<broker::Running>,
}

/// Starts the roles `config` names: the controller (with the pulicat store it runs on) first,
/// then the broker. A failure stops whatever had started.
pub async fn start(config: Config) -> Result<Running, BoxError> {
    config.validate()?;
    let mut running = Running::default();
    if let Err(e) = start_roles(config, &mut running).await {
        running.stop().await;
        return Err(e);
    }
    Ok(running)
}

async fn start_roles(config: Config, running: &mut Running) -> Result<(), BoxError> {
    if let Some(config) = config.controller {
        start_controller(config, running).await?;
    }
    if let Some(config) = config.broker {
        start_broker(&config, running).await?;
    }
    Ok(())
}

async fn start_controller(config: ControllerConfig, running: &mut Running) -> Result<(), BoxError> {
    let (kv_incoming, kv_channel) = in_process::pair();
    let (admin_incoming, admin_channel) = in_process::pair();
    let connections = Connections {
        client: kv_incoming,
        admin: admin_incoming,
    };
    running.pulicat = Some(serve_pulicat(connections, config.pulicat).await?);
    let pulicat = controller::Pulicat {
        kv: KvClient::new(kv_channel),
        admin: AdminClient::new(admin_channel),
    };
    let incoming = TcpIncoming::bind(config.listen)?;
    let bound = incoming.local_addr()?;
    running.controller = Some(controller::serve(incoming, pulicat, config.ready_timeout).await?);
    running.controller_addr = Some(bound);
    tracing::info!(addr = %bound, "controller listening");
    Ok(())
}

async fn start_broker(config: &BrokerConfig, running: &mut Running) -> Result<(), BoxError> {
    let address = match (running.controller_addr, &config.controller_addr) {
        (Some(bound), _) => reachable(bound).to_string(),
        (None, Some(address)) => address.clone(),
        (None, None) => return Err("the broker has no controller address".into()),
    };
    let channel = Endpoint::from_shared(format!("http://{address}"))?
        .connect()
        .await
        .map_err(|e| format!("could not connect to the controller at {address}: {e}"))?;
    running.broker = Some(broker::start(channel, config.broker_id).await?);
    Ok(())
}

/// The address to dial for a listener bound at `bound`: an unspecified address (`0.0.0.0`)
/// accepts connections on loopback.
fn reachable(bound: SocketAddr) -> SocketAddr {
    let ip = match bound.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    SocketAddr::new(ip, bound.port())
}

impl Running {
    /// The address the controller service is bound to (the real port when the config asked for
    /// port 0), if this process runs the controller.
    pub fn controller_addr(&self) -> Option<SocketAddr> {
        self.controller_addr
    }

    /// The broker, if this process runs one.
    pub fn broker(&self) -> Option<&broker::Running> {
        self.broker.as_ref()
    }

    /// Waits until the pulicat server this process runs cannot serve any more, and returns the
    /// error that says why (see [`pulicat_server::run::Running::failed`]). Never resolves when
    /// the process runs no pulicat server.
    pub async fn failed(&mut self) -> BoxError {
        match &mut self.pulicat {
            Some(pulicat) => pulicat.failed().await,
            None => std::future::pending().await,
        }
    }

    /// Stops the broker, then the controller, then pulicat.
    pub async fn stop(self) {
        if let Some(broker) = self.broker {
            broker.stop().await;
        }
        if let Some(controller) = self.controller {
            controller.stop().await;
        }
        if let Some(pulicat) = self.pulicat {
            pulicat.stop().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unspecified_addresses_are_dialled_on_loopback() {
        let any: SocketAddr = "0.0.0.0:9093".parse().unwrap();
        assert_eq!(reachable(any), "127.0.0.1:9093".parse().unwrap());
        let host: SocketAddr = "10.1.2.3:9093".parse().unwrap();
        assert_eq!(reachable(host), host);
    }
}
