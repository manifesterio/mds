//! The APIs the broker advertises, as one table. Nothing is advertised that is not served.

/// An inclusive range of API versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Versions {
    pub min: i16,
    pub max: i16,
}

/// What v1 does with an API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum V1 {
    /// Served in this range, and advertised.
    Serve(Versions),
    /// Will be served in this range; not advertised until a broker serves it.
    Planned(Versions),
    /// Not served and not advertised.
    Never,
}

/// One API that Kafka 3.9.1 advertises, and what v1 does with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApiSupport {
    pub key: i16,
    pub name: &'static str,
    pub kafka: Versions,
    pub v1: V1,
}

/// One row per API that Kafka 3.9.1 advertises, sorted by key. Equal to Table 1 of
/// `docs/kafka/compatibility.md`.
///
/// A document row `Serve M–N` is `V1::Planned` until a broker serves it. Rows marked No are
/// `V1::Never`.
pub const APIS: &[ApiSupport] = &[
    api(0, "Produce", 0, 11, V1::Serve(v(3, 11))),
    api(1, "Fetch", 0, 17, V1::Serve(v(4, 17))),
    api(2, "ListOffsets", 0, 9, V1::Serve(v(0, 9))),
    api(3, "Metadata", 0, 12, V1::Serve(v(0, 12))),
    api(8, "OffsetCommit", 0, 9, V1::Serve(v(1, 9))),
    api(9, "OffsetFetch", 0, 9, V1::Serve(v(1, 9))),
    api(10, "FindCoordinator", 0, 6, V1::Serve(v(0, 6))),
    api(11, "JoinGroup", 0, 9, V1::Serve(v(0, 9))),
    api(12, "Heartbeat", 0, 4, V1::Serve(v(0, 4))),
    api(13, "LeaveGroup", 0, 5, V1::Serve(v(0, 5))),
    api(14, "SyncGroup", 0, 5, V1::Serve(v(0, 5))),
    api(15, "DescribeGroups", 0, 5, V1::Serve(v(0, 5))),
    api(16, "ListGroups", 0, 5, V1::Serve(v(0, 5))),
    api(17, "SaslHandshake", 0, 1, V1::Never),
    api(18, "ApiVersions", 0, 4, V1::Serve(v(0, 4))),
    api(19, "CreateTopics", 0, 7, V1::Serve(v(0, 7))),
    api(20, "DeleteTopics", 0, 6, V1::Serve(v(0, 6))),
    api(21, "DeleteRecords", 0, 2, V1::Planned(v(0, 2))),
    api(22, "InitProducerId", 0, 5, V1::Serve(v(0, 5))),
    api(23, "OffsetForLeaderEpoch", 0, 4, V1::Never),
    api(24, "AddPartitionsToTxn", 0, 5, V1::Never),
    api(25, "AddOffsetsToTxn", 0, 4, V1::Never),
    api(26, "EndTxn", 0, 4, V1::Never),
    api(27, "WriteTxnMarkers", 0, 1, V1::Never),
    api(28, "TxnOffsetCommit", 0, 4, V1::Never),
    api(29, "DescribeAcls", 0, 3, V1::Never),
    api(30, "CreateAcls", 0, 3, V1::Never),
    api(31, "DeleteAcls", 0, 3, V1::Never),
    api(32, "DescribeConfigs", 0, 4, V1::Serve(v(0, 4))),
    api(33, "AlterConfigs", 0, 2, V1::Serve(v(0, 2))),
    api(34, "AlterReplicaLogDirs", 0, 2, V1::Never),
    api(35, "DescribeLogDirs", 0, 4, V1::Never),
    api(36, "SaslAuthenticate", 0, 2, V1::Never),
    api(37, "CreatePartitions", 0, 3, V1::Serve(v(0, 3))),
    api(38, "CreateDelegationToken", 0, 3, V1::Never),
    api(39, "RenewDelegationToken", 0, 2, V1::Never),
    api(40, "ExpireDelegationToken", 0, 2, V1::Never),
    api(41, "DescribeDelegationToken", 0, 3, V1::Never),
    api(42, "DeleteGroups", 0, 2, V1::Serve(v(0, 2))),
    api(43, "ElectLeaders", 0, 2, V1::Never),
    api(44, "IncrementalAlterConfigs", 0, 1, V1::Serve(v(0, 1))),
    api(45, "AlterPartitionReassignments", 0, 0, V1::Never),
    api(46, "ListPartitionReassignments", 0, 0, V1::Never),
    api(47, "OffsetDelete", 0, 0, V1::Serve(v(0, 0))),
    api(48, "DescribeClientQuotas", 0, 1, V1::Never),
    api(49, "AlterClientQuotas", 0, 1, V1::Never),
    api(50, "DescribeUserScramCredentials", 0, 0, V1::Never),
    api(51, "AlterUserScramCredentials", 0, 0, V1::Never),
    api(55, "DescribeQuorum", 0, 2, V1::Never),
    api(57, "UpdateFeatures", 0, 1, V1::Never),
    api(60, "DescribeCluster", 0, 1, V1::Serve(v(0, 1))),
    api(61, "DescribeProducers", 0, 0, V1::Never),
    api(64, "UnregisterBroker", 0, 0, V1::Never),
    api(65, "DescribeTransactions", 0, 0, V1::Never),
    api(66, "ListTransactions", 0, 1, V1::Never),
    api(68, "ConsumerGroupHeartbeat", 0, 0, V1::Never),
    api(69, "ConsumerGroupDescribe", 0, 0, V1::Never),
    api(74, "ListClientMetricsResources", 0, 0, V1::Never),
    api(75, "DescribeTopicPartitions", 0, 0, V1::Never),
    api(80, "AddRaftVoter", 0, 0, V1::Never),
    api(81, "RemoveRaftVoter", 0, 0, V1::Never),
];

const fn v(min: i16, max: i16) -> Versions {
    Versions { min, max }
}

const fn api(key: i16, name: &'static str, min: i16, max: i16, v1: V1) -> ApiSupport {
    ApiSupport {
        key,
        name,
        kafka: v(min, max),
        v1,
    }
}

/// The key of Produce.
const PRODUCE: i16 = 0;

/// The key of OffsetCommit.
const OFFSET_COMMIT: i16 = 8;

/// The key of OffsetFetch.
const OFFSET_FETCH: i16 = 9;

/// The keys and version ranges served: the served rows only.
pub fn served() -> impl Iterator<Item = (i16, Versions)> {
    APIS.iter().filter_map(|api| match api.v1 {
        V1::Serve(versions) => Some((api.key, versions)),
        V1::Planned(_) | V1::Never => None,
    })
}

/// The keys and version ranges whose requests are read and handled: the served ones, except that
/// version 0 of OffsetCommit and OffsetFetch is handled too, and answered UNSUPPORTED_VERSION in
/// the body as a 3.9.1 broker does. A request outside them closes the connection, except
/// ApiVersions.
pub fn handled() -> impl Iterator<Item = (i16, Versions)> {
    served().map(|(key, versions)| match key {
        OFFSET_COMMIT | OFFSET_FETCH => (key, v(0, versions.max)),
        _ => (key, versions),
    })
}

/// The keys and version ranges to put in an `ApiVersions` response: the served ones, except that
/// OffsetCommit and OffsetFetch are listed from version 0, and Produce too, as Kafka 4.0 lists it.
/// librdkafka (2.11 and older at least) sends gzip, snappy and lz4 batches uncompressed to a broker
/// that does not list Produce v0.
pub fn advertised() -> impl Iterator<Item = (i16, Versions)> {
    served().map(|(key, versions)| match key {
        PRODUCE | OFFSET_COMMIT | OFFSET_FETCH => (key, v(0, versions.max)),
        _ => (key, versions),
    })
}
