//! What one broker process is told to be.
use mds_kafka_broker_core::group;
use mds_kafka_broker_core::ids::{NodeId, Zone};
use std::time::Duration;

/// The settings of one broker process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerConfig {
    pub node_id: NodeId,
    /// The host and port that clients are told to connect to.
    pub advertised_host: String,
    pub advertised_port: u16,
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
}

impl BrokerConfig {
    /// A broker with one partition per auto-created topic, auto-creation on, 30 seconds to reach
    /// pulicat, 128 MiB of requests, 128 MiB of fetched records, 128 MiB of files kept for reads, Kafka's defaults for groups and a look at their offsets every 10 minutes.
    pub fn new(node_id: NodeId, advertised_host: String, advertised_port: u16) -> Self {
        Self {
            node_id,
            advertised_host,
            advertised_port,
            zone: None,
            num_partitions: 1,
            auto_create_topics: true,
            ready_timeout: Duration::from_secs(30),
            request_memory_bytes: 128 * 1024 * 1024,
            fetch_memory_bytes: 128 * 1024 * 1024,
            segment_cache_bytes: 128 * 1024 * 1024,
            group: group::Config::default(),
            group_retention_interval: Duration::from_secs(600),
        }
    }
}
