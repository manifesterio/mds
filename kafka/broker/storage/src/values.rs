//! The values of the `cluster` table and the footer of a file: protobuf messages written with
//! `prost` derives, and the 20-digit counters.
use crate::files::Slice;
use mds_kafka_broker_core::cluster::{Broker, Cluster};
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::ids::{
    FileName, NodeId, RunId, TopicId, TopicName, TopicNum, TopicPartition, Zone,
};
use mds_kafka_broker_core::topic::Topic;
use std::collections::BTreeMap;
use std::fmt;

/// A stored value that cannot be read back as the type it should be.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValueError {
    pub problem: String,
}

impl fmt::Display for ValueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.problem)
    }
}

impl std::error::Error for ValueError {}

/// The text of a counter: `n` as 20 decimal digits, zero-padded.
pub fn encode_counter(n: u64) -> Vec<u8> {
    format!("{n:020}").into_bytes()
}

/// The number in a counter's text.
///
/// # Errors
/// The text is not 20 decimal digits that fit in a `u64`.
pub fn decode_counter(text: &[u8]) -> Result<u64, ValueError> {
    let digits = text.len() == 20 && text.iter().all(u8::is_ascii_digit);
    let parsed = digits
        .then(|| std::str::from_utf8(text).ok()?.parse().ok())
        .flatten();
    parsed.ok_or_else(|| ValueError {
        problem: format!(
            "{:?} is not 20 digits that fit in 64 bits",
            String::from_utf8_lossy(text)
        ),
    })
}

/// The `cluster` record.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ClusterValue {
    #[prost(string, tag = "1")]
    pub cluster_id: String,
    #[prost(uint32, tag = "2")]
    pub layout_format: u32,
    #[prost(uint32, tag = "3")]
    pub num_partitions: u32,
    #[prost(bool, tag = "4")]
    pub auto_create: bool,
    #[prost(uint64, tag = "5")]
    pub created_ms: u64,
}

/// A `t/{num}` record. The number is in the key.
#[derive(Clone, PartialEq, prost::Message)]
pub struct TopicValue {
    #[prost(string, tag = "1")]
    pub name: String,
    /// 16 bytes.
    #[prost(bytes = "vec", tag = "2")]
    pub topic_id: Vec<u8>,
    #[prost(uint32, tag = "3")]
    pub partitions: u32,
    #[prost(int32, tag = "4")]
    pub replication_factor: i32,
    /// The config overrides, by name.
    #[prost(btree_map = "string, string", tag = "5")]
    pub configs: BTreeMap<String, String>,
    #[prost(uint64, tag = "6")]
    pub created_ms: u64,
}

/// A `td/{num}` record: the topic as it was, and when it was deleted.
#[derive(Clone, PartialEq, prost::Message)]
pub struct DeletedTopicValue {
    #[prost(message, optional, tag = "1")]
    pub topic: Option<TopicValue>,
    #[prost(uint64, tag = "2")]
    pub deleted_ms: u64,
}

/// A `b/{node}` record. The node id is in the key.
#[derive(Clone, PartialEq, prost::Message)]
pub struct BrokerValue {
    #[prost(uint64, tag = "1")]
    pub run: u64,
    #[prost(string, tag = "2")]
    pub host: String,
    #[prost(uint32, tag = "3")]
    pub port: u32,
    /// The zone; absent when the broker has none.
    #[prost(string, optional, tag = "4")]
    pub rack: Option<String>,
    #[prost(uint64, tag = "5")]
    pub heartbeat_ms: u64,
}

/// An `r/{run}` record. The run is in the key.
#[derive(Clone, PartialEq, prost::Message)]
pub struct RunValue {
    #[prost(int32, tag = "1")]
    pub node_id: i32,
    #[prost(string, tag = "2")]
    pub host: String,
    #[prost(uint32, tag = "3")]
    pub port: u32,
    #[prost(uint64, tag = "4")]
    pub started_ms: u64,
    /// How many segment numbers the run may have used.
    #[prost(uint64, tag = "5")]
    pub reserved: u64,
}

/// An `f/{run}` record.
#[derive(Clone, PartialEq, prost::Message)]
pub struct FenceValue {
    #[prost(uint64, tag = "1")]
    pub fenced_ms: u64,
    /// The node whose registration or whose scan fenced the run.
    #[prost(int32, tag = "2")]
    pub by_node: i32,
}

/// An `i/{seq}` record: one committed file.
#[derive(Clone, PartialEq, prost::Message)]
pub struct FileRecordValue {
    #[prost(uint64, tag = "1")]
    pub run: u64,
    #[prost(uint64, tag = "2")]
    pub file: u64,
    /// In file order. A partition may be listed more than once; its offsets run on.
    #[prost(message, repeated, tag = "3")]
    pub slices: Vec<SliceValue>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SliceValue {
    #[prost(uint64, tag = "1")]
    pub topic: u64,
    #[prost(uint32, tag = "2")]
    pub partition: u32,
    #[prost(uint64, tag = "3")]
    pub start: u64,
    #[prost(uint64, tag = "4")]
    pub len: u64,
    #[prost(uint32, tag = "5")]
    pub records: u32,
}

/// A `w/{run}/{seq}` record.
#[derive(Clone, PartialEq, prost::Message)]
pub struct FileValue {
    #[prost(uint64, tag = "1")]
    pub bytes: u64,
    #[prost(uint64, tag = "2")]
    pub created_ms: u64,
    /// When nothing pointed at the file any more.
    #[prost(uint64, optional, tag = "3")]
    pub dead_ms: Option<u64>,
    /// The batches of the footer that were not stored, each the index of its `FooterBatch`
    /// counted over all parts in order, ascending. Normally empty.
    #[prost(uint32, repeated, tag = "4")]
    pub refused: Vec<u32>,
}

/// The footer of a file: everything in it, whether it was committed or not.
#[derive(Clone, PartialEq, prost::Message)]
pub struct FooterValue {
    #[prost(message, repeated, tag = "1")]
    pub parts: Vec<FooterPart>,
}

/// One partition's batches. Only those with a producer are listed in `producers`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct FooterPart {
    #[prost(message, optional, tag = "1")]
    pub slice: Option<SliceValue>,
    #[prost(int64, tag = "2")]
    pub max_timestamp_ms: i64,
    #[prost(message, repeated, tag = "3")]
    pub producers: Vec<FooterBatch>,
}

/// One batch with a producer.
#[derive(Clone, PartialEq, prost::Message)]
pub struct FooterBatch {
    #[prost(int64, tag = "1")]
    pub producer: i64,
    #[prost(int32, tag = "2")]
    pub epoch: i32,
    #[prost(int32, tag = "3")]
    pub first_seq: i32,
    #[prost(int32, tag = "4")]
    pub last_seq: i32,
}

/// A `po/{pid}` record. The producer id is in the key.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OwnerValue {
    /// The run that owns the producer.
    #[prost(uint64, tag = "1")]
    pub run: u64,
    /// The runs that owned it in the last 5 minutes, oldest first.
    #[prost(message, repeated, tag = "2")]
    pub earlier: Vec<EarlierOwner>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct EarlierOwner {
    #[prost(uint64, tag = "1")]
    pub run: u64,
    /// When another run took the producer from it.
    #[prost(uint64, tag = "2")]
    pub replaced_ms: u64,
}

/// A `pt/{run}` record: the last time a producer was taken from the run. The run is in the key.
#[derive(Clone, PartialEq, prost::Message)]
pub struct TakenValue {
    #[prost(uint64, tag = "1")]
    pub taken_ms: u64,
    /// The run that took it.
    #[prost(uint64, tag = "2")]
    pub by_run: u64,
}

impl ClusterValue {
    pub fn from_cluster(cluster: &Cluster) -> Self {
        Self {
            cluster_id: cluster.cluster_id.clone(),
            layout_format: cluster.layout_format,
            num_partitions: cluster.num_partitions,
            auto_create: cluster.auto_create,
            created_ms: cluster.created_ms,
        }
    }

    pub fn into_cluster(self) -> Cluster {
        Cluster {
            cluster_id: self.cluster_id,
            layout_format: self.layout_format,
            num_partitions: self.num_partitions,
            auto_create: self.auto_create,
            created_ms: self.created_ms,
        }
    }
}

impl TopicValue {
    pub fn from_topic(topic: &Topic) -> Self {
        let configs = topic.configs.iter();
        Self {
            name: topic.name.to_string(),
            topic_id: topic.id.0.to_vec(),
            partitions: topic.partitions,
            replication_factor: i32::from(topic.replication_factor),
            configs: configs.map(|(n, v)| (n.to_owned(), v.to_owned())).collect(),
            created_ms: topic.created_ms,
        }
    }

    /// # Errors
    /// The name is not a valid topic name, the id is not 16 bytes, a config is not valid, or a
    /// number does not fit its type.
    pub fn into_topic(self, num: TopicNum) -> Result<Topic, ValueError> {
        let refused = |problem: String| ValueError { problem };
        let name = TopicName::parse(&self.name).map_err(|e| refused(e.to_string()))?;
        let id = self.topic_id.as_slice().try_into();
        let id =
            id.map_err(|_| refused(format!("the topic id has {} bytes", self.topic_id.len())))?;
        let factor = self.replication_factor;
        let replication_factor = i16::try_from(factor).map_err(|_| {
            refused(format!(
                "the replication factor {factor} does not fit 16 bits"
            ))
        })?;
        let configs = ConfigOverrides::from_entries(self.configs);
        Ok(Topic {
            num,
            name,
            id: TopicId(id),
            partitions: self.partitions,
            replication_factor,
            configs: configs.map_err(|e| refused(e.to_string()))?,
            created_ms: self.created_ms,
        })
    }
}

impl BrokerValue {
    pub fn from_broker(broker: &Broker) -> Self {
        Self {
            run: broker.run.0,
            host: broker.host.clone(),
            port: u32::from(broker.port),
            rack: broker.zone.as_ref().map(ToString::to_string),
            heartbeat_ms: broker.heartbeat_ms,
        }
    }

    /// # Errors
    /// The port does not fit 16 bits.
    pub fn into_broker(self, node_id: NodeId) -> Result<Broker, ValueError> {
        let port = u16::try_from(self.port).map_err(|_| ValueError {
            problem: format!("the port {} does not fit 16 bits", self.port),
        })?;
        Ok(Broker {
            node_id,
            run: RunId(self.run),
            host: self.host,
            port,
            zone: self.rack.map(Zone),
            heartbeat_ms: self.heartbeat_ms,
        })
    }
}

impl SliceValue {
    pub fn from_slice(slice: &Slice) -> Self {
        Self {
            topic: slice.at.topic.0,
            partition: slice.at.partition,
            start: slice.start,
            len: slice.len,
            records: slice.records,
        }
    }

    pub fn into_slice(self) -> Slice {
        let at = TopicPartition {
            topic: TopicNum(self.topic),
            partition: self.partition,
        };
        Slice {
            at,
            start: self.start,
            len: self.len,
            records: self.records,
        }
    }
}

impl FileRecordValue {
    /// The record of `file`, whose batches are stored in `slices`.
    pub fn from_slices(file: FileName, slices: &[Slice]) -> Self {
        Self {
            run: file.run.0,
            file: file.seq,
            slices: slices.iter().map(SliceValue::from_slice).collect(),
        }
    }

    pub fn into_slices(self) -> (FileName, Vec<Slice>) {
        let file = FileName {
            run: RunId(self.run),
            seq: self.file,
        };
        (
            file,
            self.slices
                .into_iter()
                .map(SliceValue::into_slice)
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_are_20_digits() {
        assert_eq!(encode_counter(42), b"00000000000000000042");
        assert_eq!(encode_counter(u64::MAX), b"18446744073709551615");
        for n in [0, 1, 42, u64::MAX] {
            assert_eq!(decode_counter(&encode_counter(n)), Ok(n));
        }
    }

    #[test]
    fn a_counter_that_is_not_20_digits_is_refused() {
        for text in [
            &b""[..],
            b"42",
            b"0000000000000000004x",
            b"-0000000000000000042",
            b"000000000000000000042",
            b"99999999999999999999",
        ] {
            assert!(
                decode_counter(text).is_err(),
                "{:?} was accepted",
                String::from_utf8_lossy(text)
            );
        }
    }

    #[test]
    fn the_cluster_record_round_trips() {
        let cluster = Cluster {
            cluster_id: "abc".to_owned(),
            layout_format: 1,
            num_partitions: 3,
            auto_create: false,
            created_ms: 9,
        };
        assert_eq!(ClusterValue::from_cluster(&cluster).into_cluster(), cluster);
    }

    #[test]
    fn the_broker_record_round_trips_with_and_without_a_zone() {
        let broker = Broker {
            node_id: NodeId(3),
            run: RunId(42),
            host: "10.0.4.17".to_owned(),
            port: 9092,
            zone: Some(Zone::from("use1-az2")),
            heartbeat_ms: 1_764_979_260_000,
        };
        let value = BrokerValue::from_broker(&broker);
        assert_eq!(
            (value.run, value.port, value.rack.as_deref()),
            (42, 9092, Some("use1-az2"))
        );
        assert_eq!(value.into_broker(NodeId(3)), Ok(broker.clone()));
        let zoneless = Broker {
            zone: None,
            ..broker
        };
        let value = BrokerValue::from_broker(&zoneless);
        assert_eq!(value.into_broker(NodeId(3)), Ok(zoneless));
    }

    #[test]
    fn the_topic_record_round_trips_and_a_bad_one_is_refused() {
        let entries = [("retention.ms".to_owned(), "1".to_owned())];
        let topic = Topic {
            num: TopicNum(17),
            name: TopicName::parse("orders").unwrap(),
            id: TopicId([7; 16]),
            partitions: 12,
            replication_factor: 3,
            configs: ConfigOverrides::from_entries(entries).unwrap(),
            created_ms: 9,
        };
        let value = TopicValue::from_topic(&topic);
        assert_eq!(value.clone().into_topic(TopicNum(17)), Ok(topic));
        let unknown = [("no.such.config".to_owned(), "1".to_owned())];
        for bad in [
            TopicValue {
                name: "bad name".to_owned(),
                ..value.clone()
            },
            TopicValue {
                topic_id: vec![7; 15],
                ..value.clone()
            },
            TopicValue {
                replication_factor: 40_000,
                ..value.clone()
            },
            TopicValue {
                configs: unknown.into(),
                ..value.clone()
            },
        ] {
            assert!(bad.clone().into_topic(TopicNum(17)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_port_past_16_bits_is_refused() {
        let value = BrokerValue {
            run: 1,
            host: "h".to_owned(),
            port: 65_536,
            rack: None,
            heartbeat_ms: 0,
        };
        assert!(value.into_broker(NodeId(1)).is_err());
    }
}
