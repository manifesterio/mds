//! The values of the `cluster` and `groups` tables and the footer of a file: protobuf messages written with
//! `prost` derives, and the 20-digit counters.
use bytes::Bytes;
use mds_kafka_broker_core::cluster::{Broker, Cluster};
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::group::{CommittedOffset, GroupRecord, MemberRecord};
use mds_kafka_broker_core::ids::{
    InstanceId, MemberId, NodeId, RunId, TopicId, TopicName, TopicNum, Zone,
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
    /// The highest file number whose object and `w/` record are deleted; 0 when none are. Every
    /// file before it that the run committed is older than the producer history, so a rebuild of
    /// a producer reads none of them; the objects of some may be there still.
    #[prost(uint64, tag = "6")]
    pub collected: u64,
    /// When the objects that the run left in S3 without committing them were deleted; absent
    /// until then, and never set while the run is not fenced.
    #[prost(uint64, optional, tag = "7")]
    pub swept_ms: Option<u64>,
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
    /// When the file was committed, by the clock of the broker that committed it. 0 in a record
    /// written before the field was added, which makes the file older than any retention.
    #[prost(uint64, tag = "4")]
    pub created_ms: u64,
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

/// A `d/{topic}/{partition}/l/{end}` record: a run of a partition's records in an object that is
/// not a file of a broker. Its offsets are `end - records..end`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct EntryValue {
    /// The name of the object below the cluster id.
    #[prost(string, tag = "1")]
    pub object: String,
    /// Where the records start in the object, in bytes.
    #[prost(uint64, tag = "2")]
    pub start: u64,
    #[prost(uint64, tag = "3")]
    pub len: u64,
    #[prost(uint32, tag = "4")]
    pub records: u32,
    #[prost(int64, tag = "5")]
    pub max_timestamp_ms: i64,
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
    /// The runs that owned it within the producer history, oldest first.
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

/// A `g/{num}` record. The number is in the key.
#[derive(Clone, PartialEq, prost::Message)]
pub struct GroupValue {
    /// The group's name, which `gn/{name}` maps to the number.
    #[prost(string, tag = "1")]
    pub name: String,
    /// False: the group is Empty and the generation has no members.
    #[prost(bool, tag = "2")]
    pub stable: bool,
    #[prost(int32, tag = "3")]
    pub generation: i32,
    #[prost(string, tag = "4")]
    pub protocol_type: String,
    #[prost(string, tag = "5")]
    pub protocol: String,
    /// The member id of the leader; empty when the group is Empty.
    #[prost(string, tag = "6")]
    pub leader: String,
    /// When the state began; for an Empty group, the start of its offsets' retention.
    #[prost(uint64, tag = "7")]
    pub state_ms: u64,
}

/// A `ge/{num}` record: the broker that owns the group. The number is in the key. Its version is
/// the fence that every write of the group checks.
#[derive(Clone, PartialEq, prost::Message)]
pub struct GroupFenceValue {
    #[prost(int32, tag = "1")]
    pub node_id: i32,
    /// The run of the node that loaded the group.
    #[prost(uint64, tag = "2")]
    pub run: u64,
    /// When that run loaded the group.
    #[prost(uint64, tag = "3")]
    pub load_ms: u64,
}

/// A `gm/{num}/{generation}/{member}` record. The group, the generation and the member id are in
/// the key.
#[derive(Clone, PartialEq, prost::Message)]
pub struct GroupMemberValue {
    /// The `group.instance.id` of a static member.
    #[prost(string, optional, tag = "1")]
    pub instance_id: Option<String>,
    #[prost(string, tag = "2")]
    pub client_id: String,
    #[prost(string, tag = "3")]
    pub host: String,
    #[prost(int32, tag = "4")]
    pub session_ms: i32,
    #[prost(int32, tag = "5")]
    pub rebalance_ms: i32,
    /// The member's metadata for the group's protocol, as it sent it.
    #[prost(bytes = "vec", tag = "6")]
    pub subscription: Vec<u8>,
    /// What the leader assigned the member, as it sent it.
    #[prost(bytes = "vec", tag = "7")]
    pub assignment: Vec<u8>,
}

/// A `go/{num}/{topic}/{partition}` record: the offset a group committed. The group, the topic's
/// number and the partition are in the key.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OffsetValue {
    #[prost(int64, tag = "1")]
    pub offset: i64,
    #[prost(int32, optional, tag = "2")]
    pub leader_epoch: Option<i32>,
    #[prost(string, tag = "3")]
    pub metadata: String,
    #[prost(uint64, tag = "4")]
    pub commit_ms: u64,
    /// Set by a commit that names its own retention: the offset expires then.
    #[prost(uint64, optional, tag = "5")]
    pub expire_ms: Option<u64>,
}

/// A `gd/{num}` record: a group that was deleted, until its members and offsets are cleared. The
/// number is in the key.
#[derive(Clone, PartialEq, prost::Message)]
pub struct DeletedGroupValue {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(uint64, tag = "2")]
    pub deleted_ms: u64,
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

impl GroupValue {
    pub fn from_record(name: &str, record: &GroupRecord) -> Self {
        Self {
            name: name.to_owned(),
            stable: record.stable,
            generation: record.generation,
            protocol_type: record.protocol_type.clone(),
            protocol: record.protocol.clone(),
            leader: record.leader.clone(),
            state_ms: record.state_ms,
        }
    }

    /// The record, without the name.
    pub fn into_record(self) -> GroupRecord {
        GroupRecord {
            stable: self.stable,
            generation: self.generation,
            protocol_type: self.protocol_type,
            protocol: self.protocol,
            leader: self.leader,
            state_ms: self.state_ms,
        }
    }
}

impl GroupMemberValue {
    pub fn from_member(member: &MemberRecord) -> Self {
        Self {
            instance_id: member.instance_id.as_ref().map(|id| id.0.clone()),
            client_id: member.client_id.clone(),
            host: member.host.clone(),
            session_ms: member.session_ms,
            rebalance_ms: member.rebalance_ms,
            subscription: member.subscription.to_vec(),
            assignment: member.assignment.to_vec(),
        }
    }

    /// The member `id`, which is in the key.
    pub fn into_member(self, id: MemberId) -> MemberRecord {
        MemberRecord {
            id,
            instance_id: self.instance_id.map(InstanceId),
            client_id: self.client_id,
            host: self.host,
            session_ms: self.session_ms,
            rebalance_ms: self.rebalance_ms,
            subscription: Bytes::from(self.subscription),
            assignment: Bytes::from(self.assignment),
        }
    }
}

impl OffsetValue {
    pub fn from_offset(offset: &CommittedOffset) -> Self {
        Self {
            offset: offset.offset,
            leader_epoch: offset.leader_epoch,
            metadata: offset.metadata.clone(),
            commit_ms: offset.commit_ms,
            expire_ms: offset.expire_ms,
        }
    }

    pub fn into_offset(self) -> CommittedOffset {
        CommittedOffset {
            offset: self.offset,
            leader_epoch: self.leader_epoch,
            metadata: self.metadata,
            commit_ms: self.commit_ms,
            expire_ms: self.expire_ms,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;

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

    #[test]
    fn a_file_record_without_a_time_reads_as_created_at_0() {
        let slice = SliceValue {
            topic: 17,
            partition: 3,
            start: 0,
            len: 20_480,
            records: 50,
        };
        let old = b"\x08\x09\x10\x78\x1a\x0a\x08\x11\x10\x03\x20\x80\xa0\x01\x28\x32";
        let untimed = FileRecordValue {
            run: 9,
            file: 120,
            slices: vec![slice],
            created_ms: 0,
        };
        assert_eq!(FileRecordValue::decode(&old[..]), Ok(untimed.clone()));
        let timed = FileRecordValue {
            created_ms: 300,
            ..untimed
        };
        let bytes = [&old[..], b"\x20\xac\x02"].concat();
        assert_eq!(timed.encode_to_vec(), bytes);
        assert_eq!(FileRecordValue::decode(bytes.as_slice()), Ok(timed));
    }

    #[test]
    fn a_run_record_without_the_fields_of_cleanup_reads_as_not_collected_and_not_swept() {
        let old = b"\x08\x03\x12\x01h\x18\x84\x47\x20\x09\x28\x40";
        let started = RunValue {
            node_id: 3,
            host: "h".to_owned(),
            port: 9092,
            started_ms: 9,
            reserved: 64,
            collected: 0,
            swept_ms: None,
        };
        assert_eq!(RunValue::decode(&old[..]), Ok(started.clone()));
        let cleaned = RunValue {
            collected: 60,
            swept_ms: Some(300),
            ..started
        };
        let bytes = [&old[..], b"\x30\x3c\x38\xac\x02"].concat();
        assert_eq!(cleaned.encode_to_vec(), bytes);
        assert_eq!(RunValue::decode(bytes.as_slice()), Ok(cleaned));
    }

    #[test]
    fn the_group_record_round_trips_with_its_name() {
        let record = GroupRecord {
            stable: true,
            generation: 7,
            protocol_type: "consumer".to_owned(),
            protocol: "range".to_owned(),
            leader: "consumer-1-9b2e".to_owned(),
            state_ms: 1_764_979_265_000,
        };
        let value = GroupValue::from_record("payments-svc", &record);
        assert_eq!(value.name, "payments-svc");
        let stored = GroupValue::decode(value.encode_to_vec().as_slice()).unwrap();
        assert_eq!(stored.into_record(), record);
        let empty = GroupRecord {
            stable: false,
            generation: 0,
            protocol_type: String::new(),
            protocol: String::new(),
            leader: String::new(),
            state_ms: 0,
        };
        let value = GroupValue::from_record("", &empty);
        assert_eq!(value.into_record(), empty);
    }

    #[test]
    fn a_member_record_round_trips_with_and_without_an_instance_id() {
        let member = MemberRecord {
            id: MemberId("consumer-1-9b2e".to_owned()),
            instance_id: Some(InstanceId("pod-3".to_owned())),
            client_id: "consumer-1".to_owned(),
            host: "/10.0.9.4".to_owned(),
            session_ms: 45_000,
            rebalance_ms: 300_000,
            subscription: Bytes::from_static(b"\x00\x01subscription"),
            assignment: Bytes::new(),
        };
        let value = GroupMemberValue::from_member(&member);
        assert_eq!(value.instance_id.as_deref(), Some("pod-3"));
        let stored = GroupMemberValue::decode(value.encode_to_vec().as_slice()).unwrap();
        assert_eq!(stored.into_member(member.id.clone()), member);
        let dynamic = MemberRecord {
            instance_id: None,
            ..member
        };
        let value = GroupMemberValue::from_member(&dynamic);
        let stored = GroupMemberValue::decode(value.encode_to_vec().as_slice()).unwrap();
        assert_eq!(stored.instance_id, None);
        assert_eq!(stored.into_member(dynamic.id.clone()), dynamic);
    }

    #[test]
    fn an_empty_instance_id_is_not_a_missing_one() {
        let member = MemberRecord {
            id: MemberId("m".to_owned()),
            instance_id: Some(InstanceId(String::new())),
            client_id: String::new(),
            host: String::new(),
            session_ms: 0,
            rebalance_ms: 0,
            subscription: Bytes::new(),
            assignment: Bytes::new(),
        };
        let value = GroupMemberValue::from_member(&member);
        let stored = GroupMemberValue::decode(value.encode_to_vec().as_slice()).unwrap();
        assert_eq!(stored.into_member(member.id.clone()), member);
    }

    #[test]
    fn an_offset_round_trips_with_and_without_its_optional_fields() {
        let bare = CommittedOffset {
            offset: 1250,
            leader_epoch: None,
            metadata: String::new(),
            commit_ms: 1_764_979_265_000,
            expire_ms: None,
        };
        let full = CommittedOffset {
            offset: -1,
            leader_epoch: Some(0),
            metadata: "meta".to_owned(),
            expire_ms: Some(1_764_979_999_000),
            ..bare.clone()
        };
        for offset in [bare, full] {
            let value = OffsetValue::from_offset(&offset);
            let stored = OffsetValue::decode(value.encode_to_vec().as_slice()).unwrap();
            assert_eq!(stored.into_offset(), offset);
        }
    }

    #[test]
    fn the_fence_and_deleted_group_records_round_trip() {
        let fence = GroupFenceValue {
            node_id: 3,
            run: 42,
            load_ms: 1_764_979_265_000,
        };
        assert_eq!(
            GroupFenceValue::decode(fence.encode_to_vec().as_slice()),
            Ok(fence)
        );
        let deleted = DeletedGroupValue {
            name: "payments-svc".to_owned(),
            deleted_ms: 1_764_990_000_000,
        };
        assert_eq!(
            DeletedGroupValue::decode(deleted.encode_to_vec().as_slice()),
            Ok(deleted)
        );
    }
}
