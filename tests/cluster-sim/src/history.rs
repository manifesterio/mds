//! What the clients and the brokers did, as data the checkers read.
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::group::{self, CommittedOffset, GroupRecord, MemberRecord};
use mds_kafka_broker_core::ids::{
    FileName, GroupNum, IngestSeq, MemberId, NodeId, ProducerId, RunId, TopicNum, TopicPartition,
    Zone,
};
use mds_kafka_broker_core::retention::Retention;
use mds_kafka_broker_storage::files::Slice;
use mds_kafka_broker_storage::keys::DeadFile;
use std::collections::BTreeMap;

/// A client operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Create {
        name: String,
        partitions: u32,
        /// The limits it sets on the topic's log; `None` when it sets none.
        retention: Option<Retention>,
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
    /// One partition in a `DeleteRecords` request of its own: every record before `offset` goes,
    /// and every record there is for an offset of -1.
    DeleteRecords {
        topic: String,
        partition: i32,
        offset: i64,
    },
    /// A `JoinGroup`. `member_id` is empty when the member has none yet.
    JoinGroup {
        group: String,
        member_id: String,
        instance_id: Option<String>,
        /// The names of the protocols it offers, in order.
        protocols: Vec<String>,
        session_ms: i32,
        rebalance_ms: i32,
    },
    /// A `SyncGroup`, with the assignments a leader sends: each member and its bytes.
    SyncGroup {
        group: String,
        member_id: String,
        instance_id: Option<String>,
        generation: i32,
        assignments: Vec<(String, Vec<u8>)>,
    },
    Heartbeat {
        group: String,
        member_id: String,
        instance_id: Option<String>,
        generation: i32,
    },
    /// A `LeaveGroup` naming these members, each by its member id and instance id.
    LeaveGroup {
        group: String,
        members: Vec<(String, Option<String>)>,
    },
    /// An `OffsetCommit`. A simple consumer sends generation -1 and no ids.
    OffsetCommit {
        group: String,
        member_id: String,
        instance_id: Option<String>,
        generation: i32,
        offsets: Vec<CommitOffset>,
    },
    /// An `OffsetFetch` of one group; `None` asks for every committed partition.
    OffsetFetch {
        group: String,
        partitions: Option<Vec<(String, i32)>>,
        require_stable: bool,
    },
    OffsetDelete {
        group: String,
        partitions: Vec<(String, i32)>,
    },
    DescribeGroups {
        groups: Vec<String>,
    },
    /// A `ListGroups` keeping only the states named; all when it names none.
    ListGroups {
        states: Vec<String>,
    },
    DeleteGroups {
        groups: Vec<String>,
    },
}

/// An offset a commit asked to store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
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
    /// The partition's answer to a `DeleteRecords`: where its log starts now, -1 with an error.
    RecordsDeleted {
        error_code: i16,
        low_watermark: i64,
    },
    /// A `JoinGroup`'s answer. `protocol` is the one the group chose, and `members` the members it
    /// lists with their instance ids, which only the leader gets. `skip_assignment` tells a
    /// restarted static leader to leave the assignments as they are.
    Joined {
        error_code: i16,
        generation: i32,
        protocol: String,
        leader: String,
        member_id: String,
        members: Vec<(String, Option<String>)>,
        skip_assignment: bool,
    },
    /// A `SyncGroup`'s answer: the member's assignment.
    Synced {
        error_code: i16,
        assignment: Vec<u8>,
    },
    /// A Heartbeat's answer.
    Beat {
        error_code: i16,
    },
    /// The answer of a `LeaveGroup`, an `OffsetCommit`, an `OffsetDelete` or a `DeleteGroups`: the
    /// code of the whole request and one code for each member, offset, partition or group, in
    /// order.
    GroupCodes {
        error_code: i16,
        codes: Vec<i16>,
    },
    /// An `OffsetFetch`'s answer.
    OffsetsFetched {
        error_code: i16,
        offsets: Vec<FetchedOffset>,
    },
    /// A `DescribeGroups` answer, a group each.
    Described(Vec<DescribedGroup>),
    /// A `ListGroups` answer: the code and each group with its state.
    Listing {
        error_code: i16,
        groups: Vec<(String, String)>,
    },
    /// The call ended without an answer, with the reason.
    None(String),
}

/// A partition of an `OffsetFetch` answer; the offset is -1 when none is committed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchedOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub error_code: i16,
}

/// A group of a `DescribeGroups` answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescribedGroup {
    pub group: String,
    pub error_code: i16,
    pub state: String,
    pub protocol_type: String,
    pub protocol: String,
    /// The member ids.
    pub members: Vec<String>,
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
    /// The limits its configs set on its log; `None` when they set none. A limit left at Kafka's
    /// default is `None`: no run lasts the 7 days of `retention.ms`, and bytes have no limit.
    pub retention: Option<Retention>,
}

/// One key a commit wrote, decoded: the new value, or `None` for a delete. The variants that are
/// for a put only say so, and the delete then has a variant of its own or is a [`Write::Other`].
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
    /// A put of `r/{run}`: the node it runs on, the file numbers it may use, which are 1 to
    /// `reserved`, the highest of them that was collected, and whether the objects that the run
    /// never committed are deleted.
    Run {
        run: RunId,
        node: NodeId,
        reserved: u64,
        collected: u64,
        swept: bool,
    },
    /// A delete of `r/{run}`: nothing of the run is left to clean up.
    RunDeleted { run: RunId },
    /// A put of `f/{run}`, with its time by the wall clock of the broker that fenced the run.
    Fence {
        run: RunId,
        by: NodeId,
        fenced_ms: u64,
    },
    /// A put of `w/{run}/{seq}`: the file is committed.
    File { file: FileName },
    /// A delete of `w/{run}/{seq}`: the object of the file is deleted.
    FileDeleted { file: FileName },
    /// A put of `i/{seq}`: the record of a committed file, with the time of the commit by the wall
    /// clock of its broker, and the slices it stores, in file order.
    FileRecord {
        ingest: IngestSeq,
        file: FileName,
        created_ms: u64,
        slices: Vec<Slice>,
    },
    /// A delete of `i/{seq}`: the record is trimmed.
    FileRecordDeleted { ingest: IngestSeq },
    /// `gc/{run}/{due}/{seq}`: a file waits in the queue of its run for its object to be deleted.
    /// `put` is false when it leaves the queue.
    DeadFile { dead: DeadFile, put: bool },
    /// `d/{topic}/{partition}/l`: a partition's high watermark.
    HighWatermark {
        at: TopicPartition,
        value: Option<u64>,
    },
    /// `d/{topic}/{partition}/s`: where a partition's log starts; 0 while there is none.
    LogStart {
        at: TopicPartition,
        value: Option<u64>,
    },
    /// `po/{producer}`: the run that owns a producer.
    ProducerOwner {
        producer: ProducerId,
        run: Option<RunId>,
    },
    /// `groups`, the last group number given out.
    GroupCounter(u64),
    /// `gn/{name}`.
    GroupName { name: String, num: Option<GroupNum> },
    /// `g/{num}`: the group's name and record.
    Group {
        num: GroupNum,
        group: Option<(String, GroupRecord)>,
    },
    /// `ge/{num}`: the node and run that own the group.
    GroupFence {
        num: GroupNum,
        owner: Option<(NodeId, RunId)>,
    },
    /// `gm/{num}/{generation}/{member}`.
    GroupMember {
        num: GroupNum,
        generation: i32,
        id: MemberId,
        member: Option<MemberRecord>,
    },
    /// `go/{num}/{topic}/{partition}`.
    GroupOffset {
        num: GroupNum,
        at: TopicPartition,
        offset: Option<CommittedOffset>,
    },
    /// `gd/{num}`: the name of a group that is being deleted.
    DeletedGroup { num: GroupNum, name: Option<String> },
    /// Any other key.
    Other(String),
}

/// The broker process that sent a Submit to the `groups` table, and the run it served when it
/// first sent it; `None` when it had registered none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sender {
    pub node: NodeId,
    pub run: Option<RunId>,
}

/// One transaction a table applied, in the table's commit order.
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
    /// Who sent it, for a commit of the `groups` table.
    pub sender: Option<Sender>,
}

/// A Submit to the `groups` table that was answered aborted: the table applied none of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbortedSubmit {
    /// The host of the broker process that sent it, its node, and the run it served.
    pub host: &'static str,
    pub node: NodeId,
    pub run: Option<RunId>,
    /// Whether its first operation checks, or deletes, the group's fence `ge/{num}`.
    pub fence_first: bool,
    /// When the proxy first received it, and when it was answered.
    pub sent_ms: u64,
    pub answered_ms: u64,
    /// The index of the operation that failed.
    pub failed_op: usize,
    /// The key of each operation, in order.
    pub keys: Vec<Vec<u8>>,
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

/// A DELETE of a file's object that a broker sent to S3.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectDelete {
    pub file: FileName,
    /// The host of the broker process that sent it.
    pub host: &'static str,
    pub sent_ms: u64,
    /// The same moment by the wall clock of that process: the one it read to tell that the file
    /// was due.
    pub sent_wall_ms: u64,
    /// When the object was removed; `None` when S3 refused the DELETE or never did it. The sender
    /// may not know which it was.
    pub removed_ms: Option<u64>,
}

/// What a request to S3 asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S3Call {
    Get,
    Put,
    Delete,
    /// The start of a multipart upload.
    Start,
    /// One part of an upload.
    Part,
    Complete,
    Abort,
}

/// A request that a broker sent to S3.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3Request {
    /// The host of the broker process that sent it.
    pub host: &'static str,
    /// The zone of that broker, if it has one.
    pub zone: Option<Zone>,
    pub call: S3Call,
    /// The name of the object.
    pub object: String,
    /// The bytes it moved.
    pub bytes: u64,
    pub sent_ms: u64,
}

/// An object S3 stored under a name that is not that of a level-0 file: a lane file or an index
/// object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamedObject {
    pub name: String,
    /// The whole of it.
    pub bytes: Vec<u8>,
    pub stored_ms: u64,
}

/// A time through which a broker process had no room for one more request, or for one more answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GateClosed {
    pub host: &'static str,
    pub from_ms: u64,
    /// `None` when it was still closed at the end.
    pub until_ms: Option<u64>,
}

/// A time through which a fault that the plan puts on the background jobs of a broker kept them
/// from their work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobFault {
    pub node: NodeId,
    pub from_ms: u64,
    /// `None` when it was not over at the end.
    pub until_ms: Option<u64>,
    /// Whether it ended the broker's run, so that clients found no broker there: the fault is over
    /// once the node is registered again. Otherwise S3 answered the DELETEs of the broker badly.
    pub ended_its_run: bool,
}

/// The times the brokers run their background jobs by.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JobTimes {
    /// From one pass to the next.
    pub interval_ms: u64,
    /// From the trim of a file's record to the delete of its object, and from the delete of a topic
    /// to that of its data.
    pub gc_delay_ms: u64,
    /// From the fence of a run to the delete of the objects it put and never committed.
    pub orphan_sweep_delay_ms: u64,
}

/// Everything a checker needs from one run.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct History {
    pub events: Vec<Event>,
    /// Every transaction the `cluster` table applied, in commit order.
    pub commits: Vec<Commit>,
    /// Every transaction the `groups` table applied, in commit order. `sent_ms` and `seen_ms` are
    /// those of its own log.
    pub group_commits: Vec<Commit>,
    /// Every Submit the `groups` table answered aborted, in the order of the answers.
    pub group_aborts: Vec<AbortedSubmit>,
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
    /// The same for a broker's calls to the `groups` table.
    pub group_link_faults: Vec<(NodeId, u64)>,
    /// Each moment a broker's read of the logs was answered with what a replica that was behind
    /// had held a while before.
    pub old_reads: Vec<(NodeId, u64)>,
    /// The settings every broker runs its groups with, and how often it looks at their offsets.
    pub group_config: group::Config,
    pub group_retention_interval_ms: u64,
    /// The times every broker runs its background jobs by.
    pub job_times: JobTimes,
    /// When the plan's faults ended, if they did.
    pub healed_ms: Option<u64>,
    /// Every object S3 stored, by the file it is, those deleted since too: what a client read from
    /// a file is judged by its bytes even when the file is gone. `deletes` says which are.
    pub objects: BTreeMap<FileName, StoredObject>,
    /// Every DELETE S3 was sent, in the order they were sent.
    pub deletes: Vec<ObjectDelete>,
    /// The times through which the produce gate or the fetch gate of a broker held all it may, and
    /// so was closed. It is closed too while something waits for the last of its room; those times
    /// are not known.
    pub gates_closed: Vec<GateClosed>,
    /// The faults that were put on the background jobs.
    pub job_faults: Vec<JobFault>,
    /// Each Submit that starts a batch of a background job, of those that only a job sends: the host
    /// of the broker process that sent it, and when.
    pub job_submits: Vec<(&'static str, u64)>,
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
