//! Brings the chosen roles up and stops them.
use crate::config::{BrokerRole, CLUSTER, Config, GROUPS};
use mds_kafka_broker_core::cluster::Cluster;
use mds_kafka_broker_server::env::Env;
use mds_kafka_broker_server::lifecycle;
use mds_kafka_broker_server::listener;
use mds_kafka_broker_storage::kv::Kv;
use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::{ClientOptions, RetryConfig};
use pulicat_adapters::S3Endpoint;
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_server::run::{Bound, Connections, serve};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::transport::Endpoint;

/// The error type of [`start`].
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// How long the broker sends a write to pulicat again while its outcome is unknown.
const RETRY_FOR: Duration = Duration::from_secs(10);

/// How long the broker waits for a TCP connection to pulicat.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The roles of a running process. Dropping it does not stop them; call [`Running::stop`].
#[derive(Debug, Default)]
pub struct Running {
    /// Each table's name, where its server is bound, and the server.
    pulicat: Vec<(String, Bound, pulicat_server::run::Running)>,
    broker: Option<Broker>,
}

#[derive(Debug)]
struct Broker {
    addr: SocketAddr,
    cluster: Cluster,
    stop: oneshot::Sender<()>,
    /// The broker's task, until `failed` sees it end.
    running: Option<JoinHandle<()>>,
}

/// Starts the roles `config` names: the pulicat servers first, then the broker, which dials the
/// pulicat servers of `cluster` and `groups` over TCP. A failure stops whatever had started.
pub async fn start(config: Config) -> Result<Running, BoxError> {
    let mut running = Running::default();
    if let Err(e) = start_roles(config, &mut running).await {
        running.stop().await;
        return Err(e);
    }
    Ok(running)
}

async fn start_roles(config: Config, running: &mut Running) -> Result<(), BoxError> {
    for table in config.tables {
        let name = table.pulicat.virtual_table.as_str().to_owned();
        let (connections, bound) = Connections::bind(&table.listen)?;
        let server = serve(connections, table.pulicat).await;
        let server = server.map_err(|e| format!("the pulicat server of {name}: {e}"))?;
        tracing::info!(table = name, addr = %bound.client_addr, "pulicat listening");
        running.pulicat.push((name, bound, server));
    }
    if let Some(role) = config.broker {
        let local = |table| running.pulicat_addr(table).map(|bound| bound.client_addr);
        let locals = (local(CLUSTER), local(GROUPS));
        running.broker = Some(start_broker(role, locals).await?);
    }
    Ok(())
}

/// Binds the Kafka listener, opens the cluster through pulicat at the local servers of `cluster`
/// and `groups` or the configured addresses, and only then runs the broker, which registers and
/// serves.
async fn start_broker(
    role: BrokerRole,
    (cluster, groups): (Option<SocketAddr>, Option<SocketAddr>),
) -> Result<Broker, BoxError> {
    let address = |local: Option<SocketAddr>, configured: Option<String>| match (local, configured)
    {
        (Some(bound), _) => Ok(reachable(bound).to_string()),
        (None, Some(address)) => Ok(address),
        (None, None) => Err("the broker has no address of a pulicat server"),
    };
    let cluster_address = address(cluster, role.cluster_addr)?;
    let groups_address = address(groups, role.groups_addr)?;
    let store = bucket(&role.bucket, &role.s3)?;
    let (incoming, addr) = listener::bind(role.listen).await?;
    let mut config = role.broker;
    if config.advertised_port == 0 {
        config.advertised_port = addr.port();
    }
    let env = Env::real();
    let client = |address: &str| -> Result<Kv, BoxError> {
        let channel = Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(CONNECT_TIMEOUT)
            .connect_lazy();
        let (random, wall) = (env.random.clone(), env.wall.clone());
        Ok(Kv::new(KvClient::new(channel), random, wall, RETRY_FOR))
    };
    let (cluster_kv, groups_kv) = (client(&cluster_address)?, client(&groups_address)?);
    let parts = store.clone();
    let process = lifecycle::start(config, cluster_kv, groups_kv, store, parts, env)
        .await
        .map_err(|e| {
            format!("the broker could not open the cluster at pulicat {cluster_address}: {e}")
        })?;
    tracing::info!(%addr, "broker listening");
    let cluster = process.cluster().clone();
    let (stop, stopped) = oneshot::channel();
    let stopped = async {
        if stopped.await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    let running = tokio::spawn(process.run(incoming, stopped));
    Ok(Broker {
        addr,
        cluster,
        stop,
        running: Some(running),
    })
}

/// The bucket `name` at `s3`, reached as the pulicat role reaches its own: path-style requests,
/// conditional puts, and no retries of the client's own, since the broker sends a put again
/// itself. An object is deleted with a request of its own, by its name, never with the one that
/// deletes many. No request is made until the first put.
pub fn bucket(name: &str, s3: &S3Endpoint) -> Result<Arc<AmazonS3>, BoxError> {
    let mut builder = match &s3.static_credentials {
        Some(fixed) => AmazonS3Builder::new()
            .with_access_key_id(&fixed.access_key)
            .with_secret_access_key(&fixed.secret_key),
        None => AmazonS3Builder::from_env(),
    }
    .with_bucket_name(name)
    .with_region(&s3.region)
    .with_virtual_hosted_style_request(false)
    .with_conditional_put(S3ConditionalPut::ETagMatch)
    .with_disable_bulk_delete(true)
    .with_retry(RetryConfig {
        max_retries: 0,
        retry_timeout: s3.request_timeout,
        ..RetryConfig::default()
    })
    .with_client_options(
        ClientOptions::new()
            .with_timeout(s3.request_timeout)
            .with_connect_timeout(s3.request_timeout),
    );
    if let Some(url) = &s3.endpoint_url {
        builder = builder
            .with_endpoint(url)
            .with_allow_http(url.starts_with("http://"));
    }
    Ok(Arc::new(builder.build()?))
}

/// The address to dial for a listener bound at `bound`: an unspecified address accepts
/// connections on loopback.
fn reachable(bound: SocketAddr) -> SocketAddr {
    let ip = match bound.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    SocketAddr::new(ip, bound.port())
}

impl Running {
    /// Where the Kafka listener is bound, if this process runs the broker.
    pub fn kafka_addr(&self) -> Option<SocketAddr> {
        self.broker.as_ref().map(|broker| broker.addr)
    }

    /// Where the pulicat server of `table` is bound, if this process runs it.
    pub fn pulicat_addr(&self, table: &str) -> Option<Bound> {
        let mut servers = self.pulicat.iter();
        servers
            .find(|(name, ..)| name == table)
            .map(|(_, bound, _)| *bound)
    }

    /// The cluster record the broker opened, if this process runs the broker.
    pub fn cluster(&self) -> Option<&Cluster> {
        self.broker.as_ref().map(|broker| &broker.cluster)
    }

    /// Waits until a role this process runs cannot serve any more, and returns the error that
    /// says which and why: a pulicat server (see [`pulicat_server::run::Running::failed`]), or the
    /// broker, whose task ended or panicked before [`Running::stop`]. Never resolves while they
    /// all run. `stop` may still be called afterwards.
    pub async fn failed(&mut self) -> BoxError {
        let mut waits: Vec<_> = self
            .pulicat
            .iter_mut()
            .map(|(name, _, server)| {
                Box::pin(async move {
                    format!("the pulicat server of {name}: {}", server.failed().await)
                })
            })
            .collect();
        let mut broker = self.broker.as_mut().map(|broker| &mut broker.running);
        let error = std::future::poll_fn(|cx| {
            for wait in &mut waits {
                if let Poll::Ready(error) = wait.as_mut().poll(cx) {
                    return Poll::Ready(error);
                }
            }
            if let Some(running) = broker.as_deref_mut()
                && let Some(task) = running
                && let Poll::Ready(ended) = Pin::new(task).poll(cx)
            {
                *running = None;
                return Poll::Ready(match ended {
                    Ok(()) => "the broker stopped before the process was stopped".to_owned(),
                    Err(e) => format!("the broker failed: {e}"),
                });
            }
            Poll::Pending
        })
        .await;
        error.into()
    }

    /// Stops the broker, which closes its connections and deregisters, then the pulicat servers.
    pub async fn stop(self) {
        if let Some(broker) = self.broker {
            let _ = broker.stop.send(());
            if let Some(running) = broker.running {
                let _ = running.await;
            }
        }
        for (_, _, server) in self.pulicat {
            server.stop().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unspecified_addresses_are_dialled_on_loopback() {
        let any: SocketAddr = "0.0.0.0:50051".parse().unwrap();
        assert_eq!(reachable(any), "127.0.0.1:50051".parse().unwrap());
        let any6: SocketAddr = "[::]:50051".parse().unwrap();
        assert_eq!(reachable(any6), "[::1]:50051".parse().unwrap());
        let host: SocketAddr = "10.1.2.3:50051".parse().unwrap();
        assert_eq!(reachable(host), host);
    }

    /// A process that runs only a broker, whose task is `task`.
    fn broker_only(stop: oneshot::Sender<()>, task: JoinHandle<()>) -> Running {
        let cluster = Cluster {
            cluster_id: "c".repeat(22),
            layout_format: 1,
            num_partitions: 1,
            auto_create: false,
            created_ms: 0,
        };
        let broker = Broker {
            addr: "127.0.0.1:9092".parse().unwrap(),
            cluster,
            stop,
            running: Some(task),
        };
        Running {
            pulicat: Vec::new(),
            broker: Some(broker),
        }
    }

    #[tokio::test]
    async fn a_broker_that_ends_or_panics_fails_the_process() {
        let ends = tokio::spawn(async {});
        let panics: JoinHandle<()> = tokio::spawn(async { panic!("the broker broke") });
        for (task, says) in [(ends, "stopped"), (panics, "the broker broke")] {
            let (stop, _stopped) = oneshot::channel();
            let mut running = broker_only(stop, task);
            let failed = tokio::time::timeout(Duration::from_secs(5), running.failed()).await;
            let error = failed.expect("the broker's end is reported").to_string();
            assert!(error.contains("broker") && error.contains(says), "{error}");
            running.stop().await;
        }
    }

    #[tokio::test]
    async fn a_serving_broker_is_not_failed_and_stops() {
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async {
            let _ = stopped.await;
        });
        let mut running = broker_only(stop, task);
        let failed = tokio::time::timeout(Duration::from_millis(200), running.failed()).await;
        assert!(
            failed.is_err(),
            "reported failed: {:?}",
            failed.map(|e| e.to_string())
        );
        running.stop().await;
    }
}
