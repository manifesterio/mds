//! What one broker process is told to be.
use mds_kafka_broker_core::group;
use mds_kafka_broker_core::ids::{NodeId, Zone};
use std::path::PathBuf;
use std::time::Duration;

/// The certificate chain and the private key, as PEM files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsFiles {
    pub cert: PathBuf,
    pub key: PathBuf,
    /// The file that holds the passphrase of the key, `None` for a key that has none.
    pub key_passphrase: Option<PathBuf>,
}

impl TlsFiles {
    /// The files that `MDS_KAFKA_TLS_CERT`, `MDS_KAFKA_TLS_KEY` and
    /// `MDS_KAFKA_TLS_KEY_PASSPHRASE_FILE` name, as `get` reads them; `None` when none is set.
    ///
    /// # Errors
    /// The variable that is missing, and why it is needed.
    pub fn from_lookup(
        get: impl Fn(&str) -> Option<String>,
    ) -> Result<Option<Self>, (&'static str, &'static str)> {
        let path = |variable| get(variable).map(PathBuf::from);
        let key_passphrase = path("MDS_KAFKA_TLS_KEY_PASSPHRASE_FILE");
        let problem = "is not set; TLS needs both the certificate and the key";
        match (path("MDS_KAFKA_TLS_CERT"), path("MDS_KAFKA_TLS_KEY")) {
            (Some(cert), Some(key)) => Ok(Some(Self {
                cert,
                key,
                key_passphrase,
            })),
            (Some(_), None) => Err(("MDS_KAFKA_TLS_KEY", problem)),
            (None, Some(_)) => Err(("MDS_KAFKA_TLS_CERT", problem)),
            (None, None) if key_passphrase.is_some() => Err(("MDS_KAFKA_TLS_KEY", problem)),
            (None, None) => Ok(None),
        }
    }
}

/// The settings of one broker process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerConfig {
    pub node_id: NodeId,
    /// The host and port that clients are told to connect to.
    pub advertised_host: String,
    pub advertised_port: u16,
    /// With `None` the listener is plaintext; with `Some` it serves TLS only.
    pub tls: Option<TlsFiles>,
    /// The zone this broker is in, if it has one.
    pub zone: Option<Zone>,
    /// The partition count of an auto-created topic. Only the first broker to start sets it for
    /// the cluster.
    pub num_partitions: u32,
    /// Whether Metadata may create a topic that does not exist. Only the first broker to start
    /// sets it for the cluster.
    pub auto_create_topics: bool,
    /// How long a broker that cannot reach pulicat keeps trying to start before it gives up.
    pub ready_timeout: Duration,
    /// The most bytes of requests the broker holds at once; past them it stops reading.
    pub request_memory_bytes: usize,
    /// The most bytes of fetched records the broker holds in answers not yet sent; past them a
    /// connection that has fetched reads no further request until some are sent.
    pub fetch_memory_bytes: usize,
    /// The most bytes of level-0 files the broker keeps in memory for reads.
    pub segment_cache_bytes: usize,
    /// How this broker runs the groups it owns.
    pub group: group::Config,
    /// How often the offsets of the groups this broker owns are looked at for those to delete.
    pub group_retention_interval: Duration,
    /// How long the broker waits between two passes of its background jobs.
    pub retention_interval: Duration,
    /// How long the object of a file is kept once nothing points at it, and the data of a topic
    /// once it is deleted, for reads that have started. Never below `producer_history`: the
    /// footers of files that old are read to rebuild producers.
    pub gc_delay: Duration,
    /// How long after a run is fenced, or gives a file up, the objects it never committed are
    /// deleted. Never below `producer_history`: `collected` in the run record may pass every file
    /// the run committed before them, and a rebuild reads no file up to it.
    pub orphan_sweep_delay: Duration,
    /// How far back the files of a producer are read to rebuild it on another broker: at least as
    /// long as a producer retries.
    pub producer_history: Duration,
}

impl BrokerConfig {
    /// A broker with one partition per auto-created topic, auto-creation on, 30 seconds to reach
    /// pulicat, 128 MiB of requests, 128 MiB of fetched records, 128 MiB of files kept for reads,
    /// Kafka's defaults for groups, a look at their offsets every 10 minutes, a pass of the
    /// background jobs every 5 minutes, 10 minutes before a dead file is deleted, 1 hour before a
    /// fenced run is swept, and 5 minutes of producer history.
    pub fn new(node_id: NodeId, advertised_host: String, advertised_port: u16) -> Self {
        Self {
            node_id,
            advertised_host,
            advertised_port,
            tls: None,
            zone: None,
            num_partitions: 1,
            auto_create_topics: true,
            ready_timeout: Duration::from_secs(30),
            request_memory_bytes: 128 * 1024 * 1024,
            fetch_memory_bytes: 128 * 1024 * 1024,
            segment_cache_bytes: 128 * 1024 * 1024,
            group: group::Config::default(),
            group_retention_interval: Duration::from_secs(600),
            retention_interval: Duration::from_mins(5),
            gc_delay: Duration::from_mins(10),
            orphan_sweep_delay: Duration::from_hours(1),
            producer_history: Duration::from_mins(5),
        }
    }
}
