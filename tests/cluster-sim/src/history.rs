//! What the clients and the brokers did, as data the checkers read.
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::ids::{
    FileName, IngestSeq, NodeId, RunId, TopicNum, TopicPartition, Zone,
};
use mds_kafka_broker_storage::files::Slice;
use std::collections::BTreeMap;

/// A client operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Create {
        name: String,
        partitions: u32,
    },
    Delete {
        name: String,
    },
    /// `DeleteTopics` naming the topic by its id.
    DeleteById {
        topic_id: [u8; 16],
    },
    Grow {
        name: String,
        partitions: u32,
    },
    Metadata {
        /// `None` asks for every topic.
        topics: Option<Vec<String>>,
        allow_auto_create: bool,
    },
    FindCoordinator {
        group: String,
    },
    DescribeCluster,
    /// Metadata (version 12) asking for topics by id.
    MetadataById {
        topic_ids: Vec<[u8; 16]>,
    },
    /// `InitProducerId` without a transactional id.
    InitProducerId,
    /// One batch to one partition, in a Produce request of its own. A batch sent again is sent
    /// with the same bytes.
    Produce {
        topic: String,
        partition: i32,
        acks: i16,
        batch: SentBatch,
    },
    /// One partition in a Fetch request of its own.
    Fetch(Fetch),
    /// One partition in a `ListOffsets` request of its own.
    ListOffsets {
        version: i16,
        topic: String,
        partition: i32,
        moment: Moment,
    },
}

/// What a consumer asked of a partition in a Fetch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fetch {
    pub version: i16,
    pub topic: String,
    /// The topic id the request names the topic by, from version 13; `None` when it names it
    /// by its name.
    pub topic_id: Option<[u8; 16]>,
    pub partition: i32,
    pub offset: i64,
    pub max_wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
    pub partition_max_bytes: i32,
}

/// The time a `ListOffsets` call asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Moment {
    Earliest,
    Latest,
    /// The first record at or after this timestamp.
    At(i64),
}

/// What a client sent in a batch: its tag, which every record carries, and its producer fields
/// when the producer is idempotent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SentBatch {
    pub tag: u64,
    pub records: u32,
    pub sequenced: Option<Sequenced>,
}

/// One partition of a Metadata answer: the broker the client should use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionAnswer {
    pub index: i32,
    pub broker: NodeId,
}

/// One topic of a Metadata answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicAnswer {
    /// Empty when the answer names none.
    pub name: String,
    pub topic_id: [u8; 16],
    pub error_code: i16,
    pub partitions: Vec<PartitionAnswer>,
}

/// What a client got back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// Create, delete or grow: the error code for the topic and the topic id the answer carries,
    /// zero when it carries none.
    Topic {
        error_code: i16,
        topic_id: [u8; 16],
    },
    Metadata {
        brokers: Vec<NodeId>,
        /// The controller the answer names: the broker the client is told to use.
        controller: NodeId,
        topics: Vec<TopicAnswer>,
    },
    Coordinator {
        node: NodeId,
        error_code: i16,
    },
    Cluster {
        brokers: Vec<NodeId>,
    },
    ProducerId {
        error_code: i16,
        producer_id: i64,
    },
    /// The partition's answer to a produce; the base offset is -1 with an error.
    Produced {
        error_code: i16,
        base_offset: i64,
    },
    /// The partition's answer to a fetch.
    Fetched(Fetched),
    /// The partition's answer to a `ListOffsets` call.
    Listed(Listed),
    /// The call ended without an answer, with the reason.
    None(String),
}

/// A partition's answer to a fetch: the code, the bounds it reports and the batches it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fetched {
    /// The code of the answer if it has one, else that of the partition.
    pub error_code: i16,
    pub high_watermark: i64,
    pub log_start: i64,
    pub batches: Vec<FetchedBatch>,
}

/// One batch of a fetch answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchedBatch {
    pub base_offset: i64,
    pub records: u32,
    pub crc: u32,
    /// Whether the batch's CRC is that of its bytes.
    pub crc_holds: bool,
    /// The tag of each of its records.
    pub tags: Vec<u64>,
}

/// A partition's answer to a `ListOffsets` call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Listed {
    pub error_code: i16,
    pub offset: i64,
    pub timestamp: i64,
}

/// One client call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub client: usize,
    /// The broker the client was connected to.
    pub broker: NodeId,
    /// The run of that broker that served the connection, when an answer came.
    pub run: Option<RunId>,
    /// The zone the client named, if it named one.
    pub zone: Option<Zone>,
    pub start_ms: u64,
    pub end_ms: u64,
    pub op: Op,
    pub answer: Answer,
}

/// A topic as its record in the `cluster` table holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicRecord {
    pub name: String,
    pub topic_id: [u8; 16],
    pub partitions: u32,
}

/// One key a commit wrote, decoded: the new value, or `None` for a delete.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Write {
    /// `topics`, the last topic number given out.
    Counter(u64),
    /// `t/{num}`.
    Topic {
        num: TopicNum,
        topic: Option<TopicRecord>,
    },
    /// `tn/{name}`.
    Name { name: String, num: Option<TopicNum> },
    /// `ti/{id}`.
    Id {
        topic_id: [u8; 16],
        num: Option<TopicNum>,
    },
    /// `td/{num}`.
    Deleted {
        num: TopicNum,
        topic: Option<TopicRecord>,
    },
    /// `b/{node}`: the run that holds the node and its heartbeat, by the run's own wall clock.
    Broker {
        node: NodeId,
        held: Option<(RunId, u64)>,
    },
    /// A put of `r/{run}`.
    Run { run: RunId, node: NodeId },
    /// A put of `f/{run}`.
    Fence { run: RunId, by: NodeId },
    /// A put of `w/{run}/{seq}`: the file is committed.
    File { file: FileName },
    /// `i/{seq}`: the record of a committed file, with the slices it stores, in file order.
    FileRecord {
        ingest: IngestSeq,
        file: FileName,
        slices: Vec<Slice>,
    },
    /// `d/{topic}/{partition}/l`: a partition's high watermark.
    HighWatermark {
        at: TopicPartition,
        value: Option<u64>,
    },
    /// Any other key.
    Other(String),
}

/// One transaction the `cluster` table applied, in the table's commit order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Commit {
    /// The log position of the entry that holds it. Reads see whole entries.
    pub pos: u64,
    /// When its Submit was first sent: it committed no earlier.
    pub sent_ms: u64,
    /// When pulicat was first seen to hold this position, in a read or a commit answer at or
    /// past it: it committed no later. `None` when nothing was seen past it.
    pub seen_ms: Option<u64>,
    pub writes: Vec<Write>,
}

/// One run of a broker: what the table cannot say about it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunRecord {
    pub run: RunId,
    pub node: NodeId,
    /// The wall clock of the process that registered the run minus the simulated time: turns
    /// the heartbeat times in its broker records into simulated time.
    pub clock_offset_ms: i64,
    /// The last time the run wrote an answer to a client.
    pub last_answer_ms: Option<u64>,
    /// The last time the run sent a write to pulicat, other than its own registration and
    /// deregistration.
    pub last_write_ms: Option<u64>,
}

/// A change of the set of live brokers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MembershipChange {
    /// The earliest moment a broker may act on the change.
    pub from_ms: u64,
    /// The latest moment the change may have happened. How long the membership has been stable
    /// is counted from here.
    pub at_ms: u64,
    /// The live nodes from this change on, sorted.
    pub live: Vec<NodeId>,
}

/// Everything a checker needs from one run.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct History {
    pub events: Vec<Event>,
    /// Every transaction the `cluster` table applied, in commit order.
    pub commits: Vec<Commit>,
    pub runs: Vec<RunRecord>,
    /// Every change of the live set, in the order of `at_ms`.
    pub membership: Vec<MembershipChange>,
    /// The zone of every broker, by node.
    pub zones: Vec<(NodeId, Option<Zone>)>,
    /// The most two brokers' wall clocks differ by.
    pub clock_spread_ms: u64,
    /// Each moment a broker's call to pulicat met a fault of the link or of a replica: it was
    /// delayed, refused, lost, or its replica failed or did not answer in time.
    pub link_faults: Vec<(NodeId, u64)>,
    /// When the plan's faults ended, if they did.
    pub healed_ms: Option<u64>,
    /// Every object S3 held at the end, by the file it is.
    pub objects: BTreeMap<FileName, StoredObject>,
    /// Each new high of the bytes of requests a broker process held: its node, when, and how
    /// many bytes.
    pub held_bytes: Vec<(NodeId, u64, u64)>,
    /// The bytes of requests each broker is told it may hold.
    pub request_memory: u64,
    /// Each new high of the bytes of fetched records a broker process held in answers not yet
    /// sent: its node, when, and how many bytes.
    pub fetch_held_bytes: Vec<(NodeId, u64, u64)>,
    /// The bytes of fetched records each broker is told it may hold.
    pub fetch_memory: u64,
    /// Each moment a broker's read of a file failed or was held up by a fault of S3.
    pub read_faults: Vec<(NodeId, u64)>,
}

/// A file as S3 held it: its batches in the order of their bytes, up to its footer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoredObject {
    pub batches: Vec<StoredBatch>,
}

/// One batch of a stored file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredBatch {
    pub start: u64,
    pub len: u64,
    pub records: u32,
    /// The CRC in the batch's header.
    pub crc: u32,
    /// The tag every record carries; `None` when the records carry none, or different ones.
    pub tag: Option<u64>,
    /// The producer fields of the batch, when its producer is idempotent.
    pub producer: Option<Sequenced>,
}

/// A broken invariant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    pub invariant: &'static str,
    pub detail: String,
}

impl Violation {
    pub fn new(invariant: &'static str, detail: impl Into<String>) -> Self {
        Self {
            invariant,
            detail: detail.into(),
        }
    }
}
