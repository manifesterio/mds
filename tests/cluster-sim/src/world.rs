//! A simulated cluster: pulicat replicas and brokers as `turmoil` hosts, scripted clients, and a
//! plan of faults.
mod broker;
mod client;
mod consumer;
mod extract;
mod group_proxy;
mod group_replicas;
mod link;
pub mod plan;
mod producer;
mod proxy;
mod record;
mod s3;

pub use record::Ending;

use crate::history::{History, JobTimes, Op};
use crate::rng::{Rng, derive};
use broker::{BrokerHost, Held, Measured, Shared};
use group_replicas::GroupReplicas;
use mds_kafka_broker_core::group;
use mds_kafka_broker_core::ids::{NodeId, Zone};
use pulicat_server_sim::harness::{Action as ReplicaAction, Harness};
use record::Recorder;
use s3::S3;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// The shape of the cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layout {
    /// Each zone and how many brokers it has. Nodes are numbered from 1 in this order.
    pub zones: Vec<(Zone, u8)>,
    /// Pulicat replicas of the `cluster` table.
    pub replicas: u8,
    /// Pulicat replicas of the `groups` table.
    pub group_replicas: u8,
}

impl Layout {
    /// Every broker node with its zone.
    pub fn brokers(&self) -> Vec<(NodeId, Zone)> {
        let per_zone = self
            .zones
            .iter()
            .flat_map(|(zone, n)| std::iter::repeat_n(zone.clone(), usize::from(*n)));
        (1..).map(NodeId).zip(per_zone).collect()
    }
}

/// What a plan does to the cluster at one moment. A broker is named by its node id and a pulicat
/// replica by its index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Stops a broker and leaves it down.
    CrashBroker(NodeId),
    /// Starts a broker that is down, as a new process.
    RestartBroker(NodeId),
    /// Stops a broker cleanly and starts it again as soon as it has stopped.
    BounceBroker(NodeId),
    /// Stops a broker cleanly and leaves it down.
    StopBroker(NodeId),
    /// Drops every message between a broker and pulicat until [`Action::Reconnect`].
    CutOff(NodeId),
    Reconnect(NodeId),
    /// Stops a pulicat replica and leaves it down.
    CrashReplica(usize),
    RestartReplica(usize),
    /// Starts a second process with the node id of a broker that is running, until the heal.
    DuplicateBroker(NodeId),
    /// Holds the messages between a broker and pulicat until released.
    Hold(NodeId),
    Release(NodeId),
    /// Delays some messages between a broker and pulicat and loses some, or their answers,
    /// until [`Action::Steady`].
    Lossy(NodeId),
    Steady(NodeId),
    /// Holds every Submit of a broker for 2.1 to 3.2 s before it reaches pulicat, as a pulicat
    /// whose log is slow to write, until [`Action::FastCommits`]. Reads are not slowed.
    SlowCommits(NodeId),
    FastCommits(NodeId),
    /// Restarts a broker so that it registers again, keeps the answer of that registration once
    /// it has committed, and then ends the broker that way: a broker that stops or crashes
    /// while its registration has an unknown outcome.
    ArmRegistration(NodeId, Ending),
    /// Crashes a broker once its next file commit is applied, before the answer reaches it.
    CrashAfterCommit(NodeId),
    /// Loses every heartbeat of a broker on its way to pulicat, and sends each of its file
    /// commits 4 s late, even when the broker no longer waits for it, until
    /// [`Action::KeepHeartbeats`].
    LoseHeartbeats(NodeId),
    KeepHeartbeats(NodeId),
    /// S3 answers some puts of a broker late, refuses some, and stores some without answering,
    /// until [`Action::SteadyPuts`].
    FlakyPuts(NodeId),
    SteadyPuts(NodeId),
    /// S3 answers some DELETEs of a broker late, refuses some, does some without answering, and
    /// never answers some, until [`Action::SteadyDeletes`].
    FlakyDeletes(NodeId),
    SteadyDeletes(NodeId),
    /// Crashes a broker once S3 has deleted the next objects its jobs ask it to, before the Submit
    /// that takes their files off the queue reaches pulicat.
    CrashAfterDelete(NodeId),
    /// Replaces a broker in the middle of a pass of its jobs: once they send their next Submit, its
    /// heartbeats and registrations are lost, and that Submit reaches pulicat only after another
    /// broker has taken over what the jobs owned.
    ReplaceInPass(NodeId),
    /// Gives up each [`Action::CrashAfterDelete`] and [`Action::ReplaceInPass`] that no job has
    /// met.
    GiveUpJobFaults,
    /// S3 holds every put of a broker until [`Action::ReleasePuts`], then stores it.
    HoldPuts(NodeId),
    ReleasePuts(NodeId),
    /// S3 refuses every put until [`Action::TakePuts`].
    RefusePuts,
    TakePuts,
    /// S3 answers some GETs of a broker late, refuses some, and never answers some, until
    /// [`Action::SteadyGets`].
    FlakyGets(NodeId),
    SteadyGets(NodeId),
    /// S3 answers every GET of a broker 1 to 7 s late until [`Action::FastGets`].
    SlowGets(NodeId),
    FastGets(NodeId),
    /// S3 refuses every GET until [`Action::TakeGets`].
    RefuseGets,
    TakeGets,
    /// A pulicat replica answers some reads of the logs with what it held a while ago, until
    /// [`Action::CatchUp`].
    Lag(usize),
    CatchUp(usize),
    /// The faults of a broker's calls to the replicas of the `groups` table, each on its own
    /// apart from those of the `cluster` table. Drops every message between a broker and the
    /// replicas until [`Action::ReconnectGroups`].
    CutOffGroups(NodeId),
    ReconnectGroups(NodeId),
    /// Holds the messages between a broker and the replicas until released.
    HoldGroups(NodeId),
    ReleaseGroups(NodeId),
    /// Delays some messages and loses some, until [`Action::SteadyGroups`].
    LossyGroups(NodeId),
    SteadyGroups(NodeId),
    /// Holds every Submit of a broker for 2.1 to 3.2 s before it reaches the replicas, until
    /// [`Action::FastGroupCommits`].
    SlowGroupCommits(NodeId),
    FastGroupCommits(NodeId),
    /// Stops a replica of the `groups` table and leaves it down.
    CrashGroupReplica(usize),
    RestartGroupReplica(usize),
    /// A replica of the `groups` table answers some stale reads with what it held a while ago,
    /// until [`Action::CatchUpGroups`].
    LagGroups(usize),
    CatchUpGroups(usize),
    /// Crashes a broker in the middle of a split.
    CrashMidSplit(NodeId),
    /// Crashes a broker between two of the Submits that swap rows.
    CrashMidSwap(NodeId),
    /// Crashes the planner after it put an index object and before it marks it written.
    CrashBeforeIndexWritten(NodeId),
    /// Crashes the planner after it marked an index object written.
    CrashAfterIndexWritten(NodeId),
    /// Holds a job of a broker past its lease, so that it commits late, with an old epoch.
    OutliveLease(NodeId),
    /// S3 fails every read of some level-0 files.
    LoseFileReads,
    /// Ends every fault: repairs and releases the network, restarts what is down, and stops
    /// the second processes.
    Heal,
}

/// An action and the simulated time it happens at, in milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timed {
    pub at_ms: u64,
    pub action: Action,
}

/// One client operation at one moment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scripted {
    pub at_ms: u64,
    pub client: usize,
    /// The zone the client names in its client id; `None` for a client that names none.
    pub zone: Option<Zone>,
    /// The broker the client connects to. A request about a group goes instead to the broker the
    /// client's last `FindCoordinator` for the group named, if it was answered.
    pub connect_to: NodeId,
    pub op: Op,
    /// Send a delete, or a Metadata for names, by the ids the client has seen for the names.
    pub by_id: bool,
}

/// One planted defect per invariant, for checking that each checker sees its own.
///
/// No broker code has a switch for these. Each defect is planted outside the broker: by the
/// gRPC proxy between the broker and pulicat that alters a Submit or an answer (it replays an
/// old read, strips a condition, drops an op, or rewrites a counter, a partition count, a zone
/// or the list of brokers), by S3 that answers a put or a GET wrongly, or by the limit the
/// broker is given. The broker is always the real one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct Bugs {
    /// The proxy answers some reads of the catalog with the first answer it got to that read.
    pub stale_reads: bool,
    /// The proxy answers half the reads of the catalog with the oldest answer it gave to that
    /// read in the 1.5 s before, as a broker that keeps its topics for a while would see them.
    pub late_topic_reads: bool,
    /// The proxy writes the topic counter of a create one lower, so that a number is given out
    /// twice.
    pub reuse_topic_number: bool,
    /// The proxy strips the absent-condition from the name key of a create.
    pub create_ignores_existing_name: bool,
    /// The proxy rewrites the partition count of a grown topic to 1.
    pub shrink_partitions: bool,
    /// The proxy drops the delete of the name key from a delete's Submit.
    pub delete_keeps_name: bool,
    /// The proxy drops the fence put from a registration's Submit.
    pub register_skips_fence: bool,
    /// The proxy moves every broker record it answers to the next zone, so that brokers route
    /// clients to another zone.
    pub answer_other_zone: bool,
    /// The proxy of the first broker leaves the last broker out of the broker records it
    /// answers, so that brokers disagree about group owners after the live set has settled.
    pub hide_broker: bool,
    /// The proxy answers every broker record a scan returns with a heartbeat and a version of the
    /// present moment, so that a dead broker looks live.
    pub fresh_heartbeats: bool,
    /// The proxy answers some Submits of a create, a delete or a grow with an `INTERNAL` status
    /// of its own, as a pulicat that refuses the call, so that the broker answers
    /// `UNKNOWN_SERVER_ERROR`.
    pub refuse_catalog_submits: bool,
    /// The proxy writes the producer id counter one block lower when a broker takes a block, so
    /// that the block is given out again.
    pub reuse_producer_ids: bool,
    /// The proxy adds one to the first high watermark a file commit adds to.
    pub count_one_more: bool,
    /// The proxy checks that `cluster` exists where a file commit checks `pt/{run}`, so that a
    /// run commits batches of a producer another run took.
    pub skip_taken_check: bool,
    /// The proxy hides every `po/{pid}` a broker reads, and drops the claims of producers from
    /// file commits, so that a broker stores batches of producers it knows nothing of.
    pub hide_producer_owners: bool,
    /// The proxy answers one file commit in ten as committed without sending it.
    pub answer_unsent_commits: bool,
    /// S3 answers one put in twenty as stored without storing it.
    pub lose_puts: bool,
    /// The proxy adds to one file commit in ten a put of 0 to the high watermark of a partition
    /// an earlier commit wrote.
    pub reset_high_watermark: bool,
    /// The proxy checks that `runs` exists where a file commit checks `f/{run}`.
    pub skip_fence_check: bool,
    /// The proxy sends each file commit that claims no producer a second time, without its put of
    /// `w/{run}/{seq}`.
    pub commit_twice: bool,
    /// The proxy drops the checks of `t/{num}` from file commits.
    pub skip_topic_checks: bool,
    /// The broker of node 1 may hold 64 times the bytes of requests the others may.
    pub oversized_gate: bool,
    /// The broker of node 1 may hold 64 times the bytes of fetched records the others may.
    pub oversized_fetch_gate: bool,
    /// S3 answers one GET in ten with the bytes of another file.
    pub get_other_file: bool,
    /// S3 answers one GET in ten with the first two thirds of the file.
    pub get_cut_file: bool,
    /// S3 answers one GET in ten with a file whose first batch has a byte changed.
    pub get_rotten_file: bool,
    /// S3 never answers a GET once the heal has settled.
    pub hang_gets_after_heal: bool,
    /// The proxy answers every read of a partition's bounds that may be old with the first
    /// answer it gave to that read.
    pub stale_bounds: bool,
    /// The proxy answers some reads of a partition's bounds with an end one record short of
    /// the file records read with it.
    pub bounds_behind_files: bool,
    /// The proxy leaves the third file record out of every scan of the file records.
    pub hide_file_record: bool,
    /// The proxy answers three in ten reads of a partition's bounds at the newest state with
    /// the first answer it gave to that read.
    pub old_latest: bool,
    /// S3 never answers the first put of each broker once the heal has settled.
    pub hang_after_heal: bool,
    /// S3 swaps two neighbouring batches of one producer in each file it stores.
    pub swap_batches: bool,
    /// The proxy hides the newest `w/{run}/{seq}` found by each read of file records, so that a
    /// broker that rebuilds a producer from its files misses the last of them.
    pub rebuild_one_file_short: bool,
    /// The proxy drops every delete of a member key from the Submits of a group, so that the
    /// members of older generations stay.
    pub keep_old_member_keys: bool,
    /// The proxy writes the record of a stable group two generations lower than its owner made it,
    /// from the third generation on.
    pub write_lower_generation: bool,
    /// The proxy drops the check of the fence from every Submit of a group, so that an owner that
    /// was replaced still writes.
    pub skip_fence_checks: bool,
    /// The proxy drops the check of the fence from the Submits that write offsets.
    pub unfenced_offset_commits: bool,
    /// The proxy answers one Submit in eight that checks a group's fence as aborted at that check,
    /// without sending it.
    pub abort_unsent_group_submits: bool,
    /// The proxy answers some reads of a group's record with what the table held a few seconds
    /// before, as a new owner that read a replica far behind would see it.
    pub old_group_records: bool,
    /// The proxy gives every member a scan of a group's members returns the shortest session a
    /// member may ask for, so that a new owner drops members early.
    pub short_loaded_sessions: bool,
    /// The proxy writes another member as the leader of every stable record.
    pub write_another_leader: bool,
    /// The proxy swaps the assignments of the first two members of a generation it is asked to
    /// write.
    pub swap_assignments: bool,
    /// The proxy sends the write of a stable record a second time, as a new transaction, after it
    /// committed.
    pub repeat_group_writes: bool,
    /// The brokers are given no initial delay before the first generation of a group, while the
    /// history says what it should be.
    pub no_initial_rebalance_delay: bool,
    /// The proxy never answers a write of a stable record once the heal has settled.
    pub hang_group_writes_after_heal: bool,
    /// The proxy answers some reads of a group's offsets with what the table held a few seconds
    /// before.
    pub old_offset_reads: bool,
    /// The brokers are told to keep offsets for 2 seconds, while the history says what it should be.
    pub short_retention: bool,
    /// The proxy drops the mark of a group that a delete leaves for the job that clears its keys.
    pub drop_deleted_group_marks: bool,
    /// The proxy adds a million to every offset a group writes.
    pub commit_unread_offsets: bool,
    /// The proxy adds a member nobody named to every generation a group writes.
    pub store_a_ghost_member: bool,
    /// The proxy leaves the last member out of every generation of two or more that a group
    /// writes.
    pub drop_a_stored_member: bool,
    /// The proxy answers a Submit that deletes a group as committed, without sending it.
    pub ignore_group_deletes: bool,
    /// The proxy answers every read of a run's fence with a time a minute before the fence, so that
    /// the objects the run never committed are deleted too early.
    pub fences_look_old: bool,
    /// The proxy leaves the files out of the queues of their runs in the Submits that trim their
    /// records.
    pub forget_dead_files: bool,
    /// The proxy answers every list of the topics with a `retention.ms` of half a second for those
    /// that have one.
    pub short_log_retention: bool,
    /// The proxy answers every read of a partition's bounds that may be old as if its log started
    /// at 0.
    pub hide_log_starts: bool,
    /// The proxy drops the mark of a topic that a delete leaves for the job that clears its keys.
    pub drop_deleted_topic_marks: bool,
    /// The S3 client of every broker sends each DELETE again 3 s later, whatever the gates of the
    /// broker say then.
    pub repeat_deletes: bool,
    /// A swap deletes the oldest entry first.
    pub swap_deletes_oldest_first: bool,
    /// A closeout takes files of two windows.
    pub closeout_across_windows: bool,
    /// One window is closed out a second time.
    pub close_out_twice: bool,
    /// An index object is written again.
    pub rewrite_index_object: bool,
    /// A split takes no notice of a partition's retention class.
    pub split_ignores_class: bool,
    /// A split writes the slice's first offset into every batch.
    pub one_base_offset_per_slice: bool,
    /// An entry points one range too far.
    pub entry_one_range_too_far: bool,
    /// An object is deleted before the read grace has passed.
    pub delete_before_grace: bool,
    /// The lane step frees a window that one partition still needs.
    pub free_a_needed_window: bool,
    /// The deletion of dead objects lists S3.
    pub list_in_gc: bool,
    /// A split is read from another zone.
    pub split_reads_another_zone: bool,
    /// The copy throttle takes no notice of the cap.
    pub throttle_ignores_cap: bool,
    /// A split tries a level-0 file that cannot be read for ever.
    pub split_retries_for_ever: bool,
}

/// A producer client: the batches it makes, and how it sends them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Producer {
    /// Its number among the producers of a run.
    pub index: usize,
    /// The zone it names in its client id; `None` for a producer that names none.
    pub zone: Option<Zone>,
    /// The brokers it may connect to before Metadata names one; it asks the first for Metadata.
    pub bootstrap: Vec<NodeId>,
    /// An idempotent producer numbers its batches and sends them with acks -1.
    pub idempotent: bool,
    pub acks: i16,
    /// How often, in percent, a batch sent again goes to a broker other than the one Metadata
    /// names.
    pub elsewhere: u64,
    pub batches: Vec<Planned>,
    /// When it misbehaves, and how.
    pub stalls: Vec<(u64, Stall)>,
    /// When it stops sending. What is not answered by then stays so.
    pub until_ms: u64,
}

/// A batch a producer makes at a moment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Planned {
    pub at_ms: u64,
    pub topic: String,
    /// Picks the partition: the key modulo the partitions Metadata gives.
    pub key: u32,
    pub records: u32,
    /// The bytes of each record's value.
    pub value_bytes: u32,
}

/// How a producer misbehaves: for 12 s, longer than a broker waits for it, or as a variant says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stall {
    /// It sends the first half of a request and nothing more.
    MidRequest,
    /// It reads none of its answers.
    Unread,
    /// Over another connection to each broker it sends the size of a request as large as all that
    /// the broker may hold, and drops that connection 4 s later. So the produce gates are closed
    /// for that time.
    FillProduceGate,
    /// The same with fetches of the batch it stored last, whose answers it does not read. When that
    /// batch is as large as all the records that a broker may hold, the fetch gates are closed for
    /// that time.
    FillFetchGate,
}

/// The bytes of requests each broker may hold.
pub const REQUEST_MEMORY: u64 = 32 * 1024;

/// The bytes of fetched records each broker may hold in answers not yet sent.
pub const FETCH_MEMORY: u64 = 32 * 1024;

/// The bytes of files each broker keeps for reads: a few files, so that they are dropped and read
/// again.
pub const SEGMENT_CACHE: u64 = 64 * 1024;

/// A consumer client: the partitions it reads, and when it misbehaves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Consumer {
    /// Its number among the consumers of a run.
    pub index: usize,
    /// The zone it names in its client id; `None` for a consumer that names none.
    pub zone: Option<Zone>,
    /// The brokers it may connect to before Metadata names one.
    pub bootstrap: Vec<NodeId>,
    /// The topics it reads, every partition of each.
    pub topics: Vec<String>,
    /// When it stops reading its answers for a while.
    pub stalls: Vec<u64>,
    /// When it starts, and when it stops fetching.
    pub from_ms: u64,
    pub until_ms: u64,
    /// How often, in percent, it fetches from a broker other than the one Metadata names for a
    /// while.
    pub elsewhere: u64,
    /// The group it takes part in; `None` for a consumer that assigns itself.
    pub group: Option<Membership>,
}

/// How a consumer takes part in a group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Membership {
    pub group: String,
    pub assignor: Assignor,
    /// A static member's instance id.
    pub instance: Option<String>,
    pub session_ms: u32,
    pub rebalance_ms: u32,
    /// It commits the offsets it has read this often.
    pub commit_every_ms: u64,
    /// When it stops without leaving, and how long it stays away each time.
    pub crashes: Vec<(u64, u64)>,
    /// When its poll loop stops, and for how long: it goes on heartbeating but joins, fetches
    /// and commits nothing, as a client that does not call poll for a while.
    pub hangs: Vec<(u64, u64)>,
    /// Whether it leaves the group with `LeaveGroup` when it stops fetching, and not just goes away.
    pub leaves: bool,
    /// Whether it sends commits that were in flight when a rebalance began: once a `JoinGroup` is
    /// answered, one at the generation it left and one at the new generation before it syncs,
    /// and one at the generation it left after it has synced.
    pub stale_commits: bool,
}

/// How a group's members divide its partitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Assignor {
    Range,
    CooperativeSticky,
}

/// The bytes of requests the broker of `node` may hold: 64 times more for node 1 with the bug
/// that gives it that.
fn request_memory(bugs: Bugs, node: NodeId) -> u64 {
    if bugs.oversized_gate && node == NodeId(1) {
        64 * REQUEST_MEMORY
    } else {
        REQUEST_MEMORY
    }
}

/// The bytes of fetched records the broker of `node` may hold: 64 times more for node 1 with the
/// bug that gives it that.
fn fetch_memory(bugs: Bugs, node: NodeId) -> u64 {
    if bugs.oversized_fetch_gate && node == NodeId(1) {
        64 * FETCH_MEMORY
    } else {
        FETCH_MEMORY
    }
}

/// A simulated cluster.
#[derive(Clone, Debug)]
pub struct World {
    pub seed: u64,
    pub bugs: Bugs,
    pub layout: Layout,
}

/// What a run did: its history, how often each path was taken, and a hash of all of it.
#[derive(Clone, Debug)]
pub struct Run {
    pub history: History,
    pub counters: BTreeMap<&'static str, u64>,
    pub trace_hash: u64,
}

/// How often each broker looks at the offsets of the groups it owns for those to delete, in
/// milliseconds.
pub const GROUP_RETENTION_INTERVAL_MS: u64 = 2_000;

/// The settings every broker runs its groups with: Kafka's, with the times cut to fit the 60
/// seconds or so that its members work in a run. A group with no generation yet waits half a
/// second for more members, a member may ask for a session of a second, and an offset is kept for
/// 28 seconds after its group stops using it.
pub fn group_config() -> group::Config {
    group::Config {
        min_session_ms: 1_000,
        initial_rebalance_delay_ms: 500,
        offsets_retention_ms: 28_000,
        ..group::Config::default()
    }
}

/// How far back the brokers read the files of a producer to rebuild it.
pub const PRODUCER_HISTORY_MS: u64 = 110_000;

/// The times every broker runs its background jobs by, cut to fit a run. Both delays are as long as
/// a rebuild may read the footers of files: a broker does not start with a shorter one.
pub const JOB_TIMES: JobTimes = JobTimes {
    interval_ms: 5_000,
    gc_delay_ms: PRODUCER_HISTORY_MS,
    orphan_sweep_delay_ms: PRODUCER_HISTORY_MS,
};

/// How far a broker's wall clock may be from true time.
pub const MAX_SKEW_MS: u64 = 250;

const REPLICAS: [&str; 5] = ["r0", "r1", "r2", "r3", "r4"];
const GROUP_REPLICAS: [&str; 5] = ["g0", "g1", "g2", "g3", "g4"];
const BROKERS: [&str; 9] = ["b0", "b1", "b2", "b3", "b4", "b5", "b6", "b7", "b8"];
const DUPLICATES: [&str; 9] = ["d0", "d1", "d2", "d3", "d4", "d5", "d6", "d7", "d8"];
const CLIENTS: [&str; 9] = ["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8"];
const PRODUCERS: [&str; 7] = ["p0", "p1", "p2", "p3", "p4", "p5", "p6"];
const CONSUMERS: [&str; 18] = [
    "k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9", "k10", "k11", "k12", "k13", "k14",
    "k15", "k16", "k17",
];

/// The host a node's broker runs on.
pub fn broker_host(node: NodeId) -> &'static str {
    usize::try_from(node.0)
        .ok()
        .and_then(|i| BROKERS.get(i))
        .copied()
        .unwrap_or("b0")
}

impl World {
    pub fn new(seed: u64, layout: Layout, bugs: Bugs) -> Self {
        Self { seed, bugs, layout }
    }

    /// Starts the pulicat replicas and the brokers, runs the clients' script under the plan, and
    /// returns what happened. The simulation runs `run_ms` of simulated time, and a little more
    /// for calls still waiting for an answer. The plan should end every fault but those of the
    /// background jobs with an [`Action::Heal`]; its time is `healed_ms` in the returned
    /// [`History`].
    pub fn run(
        &self,
        script: &[Scripted],
        producers: &[Producer],
        consumers: &[Consumer],
        plan: &[Timed],
        run_ms: u64,
    ) -> Result<Run, String> {
        let mut rng = Rng::new(derive(self.seed, 0x776f_726c));
        let (min_ms, max_ms) = (rng.range(1, 3), rng.range(10, 40));
        let mut harness = Harness::configured(
            self.seed,
            pulicat_server_sim::Bugs::default(),
            min_ms,
            max_ms,
        );
        let replicas: Vec<&'static str> = REPLICAS
            .iter()
            .take(usize::from(self.layout.replicas))
            .copied()
            .collect();
        for replica in &replicas {
            harness.server(replica);
        }
        let group_replicas: Vec<&'static str> = GROUP_REPLICAS
            .iter()
            .take(usize::from(self.layout.group_replicas))
            .copied()
            .collect();
        let groups = GroupReplicas::start(&mut harness, self.seed, group_replicas.clone());
        let brokers = self.layout.brokers();
        let recorder = Recorder::default();
        let shared = Shared {
            seed: self.seed,
            bugs: self.bugs,
            recorder: recorder.clone(),
            replicas: replicas.clone(),
            group_replicas,
            lag: Arc::default(),
            group_lag: Arc::default(),
            zones: self.layout.zones.iter().map(|(z, _)| z.0.clone()).collect(),
            hiding: (self.bugs.hide_broker && brokers.len() > 1)
                .then(|| (brokers[0].0, brokers[brokers.len() - 1].0)),
            s3: Arc::new(S3::new(
                derive(self.seed, 0x7333),
                self.bugs,
                recorder.clone(),
            )),
        };
        let mut cluster = Cluster {
            harness,
            shared,
            hosts: BTreeMap::new(),
            replicas,
            groups,
            down: BTreeSet::new(),
            restart_on_exit: BTreeSet::new(),
            healed_ms: None,
            rng,
        };
        for (node, zone) in &brokers {
            cluster.add_broker(*node, Some(zone.clone()), false);
        }
        let mut by_client: BTreeMap<usize, Vec<Scripted>> = BTreeMap::new();
        for step in script {
            by_client.entry(step.client).or_default().push(step.clone());
        }
        for (index, mut steps) in by_client {
            steps.sort_by_key(|s| s.at_ms);
            let name = CLIENTS.get(index).ok_or("too many clients")?;
            let recorder = recorder.clone();
            cluster
                .harness
                .sim_client(name, client::run(index, steps, recorder));
        }
        for producer in producers {
            let name = PRODUCERS.get(producer.index).ok_or("too many producers")?;
            let seed = derive(self.seed, 0x7072_6f64 + producer.index as u64);
            let run = producer::run(producer.clone(), seed, recorder.clone());
            cluster.harness.sim_client(name, run);
        }
        for consumer in consumers {
            let name = CONSUMERS.get(consumer.index).ok_or("too many consumers")?;
            let seed = derive(self.seed, 0x636f_6e73 + consumer.index as u64);
            let run = consumer::run(consumer.clone(), seed, recorder.clone());
            cluster.harness.sim_client(name, run);
        }
        cluster.drive(plan, run_ms)?;
        extract::run(&cluster, &self.layout)
    }
}

/// The running simulation and what the plan has done to it.
struct Cluster<'a> {
    harness: Harness<'a>,
    shared: Shared,
    /// Every broker host by name, with its own and the second processes.
    hosts: BTreeMap<&'static str, Arc<BrokerHost>>,
    replicas: Vec<&'static str>,
    groups: GroupReplicas,
    /// Broker hosts that are crashed or stopped.
    down: BTreeSet<&'static str>,
    /// Broker hosts to start again once their process has returned.
    restart_on_exit: BTreeSet<&'static str>,
    healed_ms: Option<u64>,
    rng: Rng,
}

impl Cluster<'_> {
    fn now_ms(&self) -> u64 {
        u64::try_from(self.harness.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn add_broker(&mut self, node: NodeId, zone: Option<Zone>, duplicate: bool) {
        let index = usize::try_from(node.0).unwrap_or(0);
        let host = if duplicate {
            DUPLICATES[index]
        } else {
            BROKERS[index]
        };
        let spread = i64::try_from(MAX_SKEW_MS).unwrap_or(0);
        let skew = i64::try_from(self.rng.below(2 * MAX_SKEW_MS + 1)).unwrap_or(0) - spread;
        let number = u64::try_from(index).unwrap_or(0) + if duplicate { 100 } else { 0 };
        let broker = Arc::new(BrokerHost::new(host, node, zone, skew, duplicate, number));
        self.hosts.insert(host, Arc::clone(&broker));
        let shared = self.shared.clone();
        let held = Held {
            host,
            node,
            limit: request_memory(self.shared.bugs, node),
            fetch_limit: fetch_memory(self.shared.bugs, node),
            recorder: self.shared.recorder.clone(),
        };
        self.harness.sim_host(host, move || {
            let serve = Arc::clone(&broker).serve(shared.clone());
            Measured::new(serve, held.clone())
        });
    }

    fn host(&self, node: NodeId) -> Option<Arc<BrokerHost>> {
        self.hosts.get(broker_host(node)).cloned()
    }

    fn bump(&self, name: &'static str) {
        self.shared.recorder.bump(name);
    }

    /// Runs the simulation, doing each action of `plan` at its time, until `run_ms` and the
    /// clients are done, or a while longer at most.
    fn drive(&mut self, plan: &[Timed], run_ms: u64) -> Result<(), String> {
        let mut due: BTreeMap<(u64, usize), Action> = plan
            .iter()
            .enumerate()
            .map(|(i, t)| ((t.at_ms, i), t.action))
            .collect();
        let mut seq = plan.len();
        loop {
            let now = self.now_ms();
            while let Some(entry) = due.first_entry()
                && entry.key().0 <= now
            {
                self.apply(entry.remove());
            }
            let fired = std::mem::take(&mut self.shared.recorder.lock().fired);
            for (node, ending) in fired {
                self.end(node, ending);
                let back = now + self.rng.range(1_000, 4_000);
                due.insert((back, seq), Action::RestartBroker(node));
                seq += 1;
            }
            let exited = std::mem::take(&mut self.shared.recorder.lock().exited);
            for host in exited {
                if self.restart_on_exit.remove(host) {
                    self.restart(host);
                }
            }
            let done = self.harness.step().map_err(|e| e.to_string())?;
            if (done && now >= run_ms) || now >= run_ms + 25_000 {
                return Ok(());
            }
        }
    }

    /// Ends the broker of `node` the way an armed registration asks.
    fn end(&mut self, node: NodeId, ending: Ending) {
        let Some(broker) = self.host(node) else {
            return;
        };
        match ending {
            Ending::Crash => self.crash(broker.host),
            Ending::Stop => {
                broker.stop();
                self.down.insert(broker.host);
            }
        }
    }

    fn crash(&mut self, host: &'static str) {
        self.process_ends(host);
        if let Some(broker) = self.hosts.get(host) {
            let started = broker.started_ms.load(Ordering::SeqCst);
            let now = self.now_ms();
            self.shared
                .recorder
                .lock()
                .crashes
                .push((host, started, now));
            broker.closing.begin();
            self.harness.sim_crash(host);
            self.down.insert(host);
            self.restart_on_exit.remove(host);
        }
    }

    /// Notes that the gates of the process on `host` are gone with it.
    fn process_ends(&self, host: &'static str) {
        let now = self.now_ms();
        let mut records = self.shared.recorder.lock();
        let gates = records.gates_closed.iter_mut().filter(|g| g.host == host);
        gates.for_each(|gate| {
            gate.until_ms.get_or_insert(now);
        });
    }

    fn restart(&mut self, host: &'static str) {
        self.process_ends(host);
        if let Some(broker) = self.hosts.get(host) {
            broker.closing.begin();
            self.harness.sim_bounce(host);
        }
    }

    fn links(&self, node: NodeId, mut change: impl FnMut(&str, &str)) {
        let host = broker_host(node);
        for replica in &self.replicas {
            change(host, replica);
        }
    }

    /// Changes the links between a broker and each replica of the `groups` table.
    fn group_links(&self, node: NodeId, mut change: impl FnMut(&str, &str)) {
        let host = broker_host(node);
        for replica in &self.groups.hosts {
            change(host, replica);
        }
    }

    fn apply(&mut self, action: Action) {
        let up = |c: &Self, node: NodeId| !c.down.contains(broker_host(node));
        match action {
            Action::CrashBroker(node) if up(self, node) => {
                self.bump("broker.crashes");
                self.crash(broker_host(node));
            }
            Action::RestartBroker(node) if self.down.remove(broker_host(node)) => {
                self.restart(broker_host(node));
            }
            Action::BounceBroker(node) | Action::StopBroker(node) if up(self, node) => {
                if let Some(broker) = self.host(node) {
                    broker.stop();
                    if action == Action::BounceBroker(node) {
                        self.bump("broker.bounces");
                        self.restart_on_exit.insert(broker.host);
                    } else {
                        self.bump("broker.stops");
                        self.down.insert(broker.host);
                    }
                }
            }
            Action::CutOff(node) => {
                self.bump("net.cutoffs");
                self.links(node, |a, b| self.harness.sim_partition(a, b));
            }
            Action::Reconnect(node) => self.links(node, |a, b| self.harness.sim_repair(a, b)),
            Action::Hold(node) => {
                self.bump("net.holds");
                self.links(node, |a, b| self.harness.sim_hold(a, b));
            }
            Action::Release(node) => self.links(node, |a, b| self.harness.sim_release(a, b)),
            Action::CrashReplica(i) => {
                self.bump("replica.crashes");
                self.harness.apply(ReplicaAction::Crash(i));
            }
            Action::RestartReplica(i) => self.harness.apply(ReplicaAction::Restart(i)),
            Action::DuplicateBroker(node) => self.duplicate(node),
            Action::Lossy(node) | Action::Steady(node) => {
                if let Some(broker) = self.host(node) {
                    let lossy = matches!(action, Action::Lossy(_));
                    broker.faults.lossy.store(lossy, Ordering::SeqCst);
                }
            }
            Action::SlowCommits(node) | Action::FastCommits(node) => {
                if let Some(broker) = self.host(node) {
                    let slow = matches!(action, Action::SlowCommits(_));
                    if slow {
                        self.bump("net.slow_commits");
                    }
                    broker.faults.slow_commits.store(slow, Ordering::SeqCst);
                }
            }
            Action::ArmRegistration(node, ending) if up(self, node) => {
                if let Some(broker) = self.host(node) {
                    *broker
                        .faults
                        .armed
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(ending);
                    self.restart(broker.host);
                }
            }
            Action::LoseHeartbeats(node) | Action::KeepHeartbeats(node) => {
                if let Some(broker) = self.host(node) {
                    let lose = matches!(action, Action::LoseHeartbeats(_));
                    if lose {
                        self.bump("net.lost_heartbeats");
                    }
                    broker.faults.lose_heartbeats.store(lose, Ordering::SeqCst);
                }
            }
            Action::CrashAfterCommit(node) => {
                if let Some(broker) = self.host(node) {
                    broker
                        .faults
                        .crash_after_commit
                        .store(true, Ordering::SeqCst);
                }
            }
            Action::FlakyPuts(node) | Action::SteadyPuts(node) => {
                let flaky = matches!(action, Action::FlakyPuts(_));
                self.shared.s3.flaky(broker_host(node), flaky);
            }
            Action::HoldPuts(node) | Action::ReleasePuts(node) => {
                let holding = matches!(action, Action::HoldPuts(_));
                self.shared.s3.hold(broker_host(node), holding);
            }
            Action::RefusePuts => self.shared.s3.refuse(true),
            Action::TakePuts => self.shared.s3.refuse(false),
            Action::Heal => self.heal(),
            Action::FlakyGets(_)
            | Action::SteadyGets(_)
            | Action::SlowGets(_)
            | Action::FastGets(_)
            | Action::RefuseGets
            | Action::TakeGets
            | Action::Lag(_)
            | Action::CatchUp(_) => self.apply_read_fault(action),
            _ => self.apply_group_fault(action),
        }
    }

    /// Does an action of the faults of the `groups` table.
    fn apply_group_fault(&mut self, action: Action) {
        match action {
            Action::CutOffGroups(node) => {
                self.bump("groups.cutoffs");
                self.group_links(node, |a, b| self.harness.sim_partition(a, b));
            }
            Action::ReconnectGroups(node) => {
                self.group_links(node, |a, b| self.harness.sim_repair(a, b));
            }
            Action::HoldGroups(node) => {
                self.bump("groups.holds");
                self.group_links(node, |a, b| self.harness.sim_hold(a, b));
            }
            Action::ReleaseGroups(node) => {
                self.group_links(node, |a, b| self.harness.sim_release(a, b));
            }
            Action::LossyGroups(node) | Action::SteadyGroups(node) => {
                if let Some(broker) = self.host(node) {
                    let lossy = matches!(action, Action::LossyGroups(_));
                    broker.group_faults.lossy.store(lossy, Ordering::SeqCst);
                }
            }
            Action::SlowGroupCommits(node) | Action::FastGroupCommits(node) => {
                if let Some(broker) = self.host(node) {
                    let slow = matches!(action, Action::SlowGroupCommits(_));
                    broker
                        .group_faults
                        .slow_commits
                        .store(slow, Ordering::SeqCst);
                }
            }
            Action::CrashGroupReplica(i) => {
                if self.groups.crash(&mut self.harness, i) {
                    self.bump("groups.replica_crashes");
                }
            }
            Action::RestartGroupReplica(i) => self.groups.restart(&mut self.harness, i),
            Action::LagGroups(replica) => {
                self.bump("groups.replica_lags");
                self.shared.group_lag.set(replica, true);
            }
            Action::CatchUpGroups(replica) => self.shared.group_lag.set(replica, false),
            _ => self.apply_job_fault(action),
        }
    }

    /// Does an action of the faults of the background jobs.
    fn apply_job_fault(&mut self, action: Action) {
        let (recorder, now) = (&self.shared.recorder, self.now_ms());
        match action {
            Action::FlakyDeletes(node) => {
                self.bump("jobs.flaky_deletes");
                self.shared.s3.flaky_deletes(broker_host(node), true);
                recorder.job_fault(node, now, false);
            }
            Action::SteadyDeletes(node) => {
                self.shared.s3.flaky_deletes(broker_host(node), false);
                recorder.job_fault_over(node, now, false);
            }
            Action::CrashAfterDelete(node) => {
                if let Some(broker) = self.host(node) {
                    self.bump("jobs.crash_armed");
                    let faults = &broker.faults;
                    faults.crash_after_delete.store(true, Ordering::SeqCst);
                }
            }
            Action::ReplaceInPass(node) => {
                if let Some(broker) = self.host(node) {
                    self.bump("jobs.replace_armed");
                    broker.faults.replace_in_pass.store(true, Ordering::SeqCst);
                }
            }
            Action::GiveUpJobFaults => {
                for broker in self.hosts.values() {
                    let faults = &broker.faults;
                    faults.crash_after_delete.store(false, Ordering::SeqCst);
                    faults.replace_in_pass.store(false, Ordering::SeqCst);
                }
            }
            _ => {}
        }
    }

    /// Does an action of the faults of reads: of S3's GETs and of a replica that is behind.
    fn apply_read_fault(&mut self, action: Action) {
        match action {
            Action::FlakyGets(node) | Action::SteadyGets(node) => {
                let flaky = matches!(action, Action::FlakyGets(_));
                self.shared.s3.flaky_gets(broker_host(node), flaky);
            }
            Action::SlowGets(node) | Action::FastGets(node) => {
                let slow = matches!(action, Action::SlowGets(_));
                self.shared.s3.slow_gets(broker_host(node), slow);
            }
            Action::RefuseGets => self.shared.s3.refuse_gets(true),
            Action::TakeGets => self.shared.s3.refuse_gets(false),
            Action::Lag(replica) => {
                self.bump("replica.lags");
                self.shared.lag.set(replica, true);
            }
            Action::CatchUp(replica) => self.shared.lag.set(replica, false),
            _ => {}
        }
    }

    fn duplicate(&mut self, node: NodeId) {
        let index = usize::try_from(node.0).unwrap_or(0);
        let host = DUPLICATES[index];
        self.bump("duplicates");
        if !self.hosts.contains_key(host) {
            let zone = self.host(node).and_then(|b| b.zone.clone());
            self.add_broker(node, zone, true);
        } else if self.down.remove(host) {
            self.restart(host);
        }
    }

    fn heal(&mut self) {
        let hosts: Vec<Arc<BrokerHost>> = self.hosts.values().cloned().collect();
        for broker in &hosts {
            for replica in self.replicas.iter().chain(&self.groups.hosts) {
                self.harness.sim_repair(broker.host, replica);
                self.harness.sim_release(broker.host, replica);
            }
            broker.group_faults.lossy.store(false, Ordering::SeqCst);
            broker
                .group_faults
                .slow_commits
                .store(false, Ordering::SeqCst);
            broker.faults.lossy.store(false, Ordering::SeqCst);
            broker.faults.slow_commits.store(false, Ordering::SeqCst);
            broker
                .faults
                .crash_after_commit
                .store(false, Ordering::SeqCst);
            for fault in [
                &broker.faults.lose_heartbeats,
                &broker.faults.crash_after_delete,
                &broker.faults.replace_in_pass,
            ] {
                fault.store(false, Ordering::SeqCst);
            }
            *broker
                .faults
                .armed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        }
        for broker in hosts {
            if broker.duplicate {
                broker.stop();
                self.down.insert(broker.host);
            } else if self.down.remove(broker.host) {
                self.restart(broker.host);
            }
        }
        self.harness.apply(ReplicaAction::Heal);
        self.groups.restart_all(&mut self.harness);
        self.shared.lag.clear();
        self.shared.group_lag.clear();
        self.shared.s3.heal(self.now_ms());
        self.healed_ms = Some(self.now_ms());
        self.shared.recorder.lock().healed_ms = self.healed_ms;
    }
}
