//! One consumer group as its owner runs it: Kafka 3.9.1's classic group protocol. Requests, timers
//! that fired and the results of writes go in; answers, timers to start or stop, and writes come out.
//! The machine reads no clock and does no I/O: the time is a number the caller passes in, and the
//! caller starts the timers and makes the writes.
//!
//! Actions come back in the order the effects happen: a member's timers before its answer, and the
//! timers that end a wait before the answers that follow from it. The code is split by what a
//! reader looks for: `join` and `rebalance` (the join phase), `sync`, `liveness` (heartbeats and
//! leaving), `offsets`, `members`, `actions` (what every handler emits), and `timers` and `writes`
//! (what a timer that fires and a write that ends do).
mod actions;
mod join;
mod liveness;
mod members;
mod offsets;
mod rebalance;
mod replace;
pub mod retention;
mod sync;
mod timers;
mod writes;

use crate::ids::{InstanceId, MemberId, TopicPartition};
use actions::Waiting;
use bytes::Bytes;
use mds_kafka_protocol::ErrorCode;
use std::collections::{BTreeMap, BTreeSet};

/// The owner's settings, with Kafka 3.9.1's defaults (`Default`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    /// The shortest session timeout a member may ask for.
    pub min_session_ms: i32,
    /// The longest session timeout a member may ask for.
    pub max_session_ms: i32,
    /// How long a group with no generation yet waits for more members before its first one.
    pub initial_rebalance_delay_ms: u64,
    /// The most members a group may have.
    pub max_size: usize,
    /// The most characters of metadata one committed offset may carry.
    pub offset_metadata_max_chars: usize,
    /// How long a request waits for a write before it is answered without the outcome.
    pub write_timeout_ms: u64,
    /// How long an offset is kept after its group stops using it.
    pub offsets_retention_ms: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            min_session_ms: 6_000,
            max_session_ms: 1_800_000,
            initial_rebalance_delay_ms: 3_000,
            max_size: i32::MAX as usize,
            offset_metadata_max_chars: 4_096,
            write_timeout_ms: 5_000,
            offsets_retention_ms: 7 * 24 * 60 * 60 * 1_000,
        }
    }
}

/// How long a member that has never been answered a JoinGroup may stay silent: 5 minutes.
pub const NEW_MEMBER_TIMEOUT_MS: u64 = 300_000;

/// A group's state, by Kafka's names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    /// No members.
    Empty,
    /// Members are rejoining, and their JoinGroups wait for each other.
    PreparingRebalance,
    /// A generation is made and waits for the leader's assignments.
    CompletingRebalance,
    /// Every member has its assignment.
    Stable,
    /// The group was deleted, or this broker stopped owning it.
    Dead,
}

impl State {
    /// Kafka's name for the state: `Empty`, `PreparingRebalance`, `CompletingRebalance`, `Stable`
    /// or `Dead`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::PreparingRebalance => "PreparingRebalance",
            Self::CompletingRebalance => "CompletingRebalance",
            Self::Stable => "Stable",
            Self::Dead => "Dead",
        }
    }
}

// ---- what is stored (the storage crate turns these into values and back)

/// A group's record: the generation that everyone can see.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupRecord {
    /// False: the group is Empty.
    pub stable: bool,
    pub generation: i32,
    pub protocol_type: String,
    pub protocol: String,
    pub leader: String,
    /// When this state began; for an Empty group, the start of its offsets' retention.
    pub state_ms: u64,
}

/// One member of the generation a record names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberRecord {
    pub id: MemberId,
    pub instance_id: Option<InstanceId>,
    pub client_id: String,
    pub host: String,
    pub session_ms: i32,
    pub rebalance_ms: i32,
    /// Its metadata for the group's protocol.
    pub subscription: Bytes,
    pub assignment: Bytes,
}

/// A committed offset. No `Default`: an offset that was never committed is not one of these.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedOffset {
    pub offset: i64,
    pub leader_epoch: Option<i32>,
    pub metadata: String,
    pub commit_ms: u64,
    /// Set by a commit that names its own retention: the offset expires then.
    pub expire_ms: Option<u64>,
}

// ---- requests

/// A protocol a member offers, with its metadata for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Protocol {
    pub name: String,
    pub metadata: Bytes,
}

/// A JoinGroup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Join {
    pub version: i16,
    /// `None` when the request's member id is empty.
    pub member_id: Option<MemberId>,
    pub instance_id: Option<InstanceId>,
    pub client_id: String,
    pub host: String,
    pub session_ms: i32,
    /// Version 0 has none: the handler puts the session timeout here.
    pub rebalance_ms: i32,
    pub protocol_type: String,
    pub protocols: Vec<Protocol>,
    /// The id the member gets if this join makes it a new member.
    pub fresh_id: MemberId,
}

/// The member a Heartbeat or SyncGroup says it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Caller {
    pub member_id: MemberId,
    pub instance_id: Option<InstanceId>,
    pub generation: i32,
}

/// A SyncGroup. Only the leader's assignments are used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sync {
    pub caller: Caller,
    pub protocol_type: Option<String>,
    pub protocol: Option<String>,
    pub assignments: Vec<(MemberId, Bytes)>,
}

/// One member named by a LeaveGroup. An administrator names a static member by its instance id
/// alone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leaving {
    pub member_id: Option<MemberId>,
    pub instance_id: Option<InstanceId>,
}

/// An OffsetCommit, as sent: a simple consumer sends generation -1 and no ids.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Commit {
    pub generation: i32,
    pub member_id: Option<MemberId>,
    pub instance_id: Option<InstanceId>,
    pub offsets: Vec<(TopicPartition, CommittedOffset)>,
}

/// What a client asks of one group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    Join(Join),
    Sync(Sync),
    Heartbeat(Caller),
    Leave(Vec<Leaving>),
    Commit(Commit),
    /// OffsetDelete: each partition with its topic's name, which subscriptions are compared with.
    DeleteOffsets(Vec<(String, TopicPartition)>),
    /// DeleteGroups, for this group.
    Delete,
}

// ---- answers

/// A JoinGroup that was refused. `member_id` is the one sent, or the new one with
/// MEMBER_ID_REQUIRED, or empty when the group is full.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refused {
    pub error: ErrorCode,
    pub member_id: String,
}

/// A JoinGroup that ended its join phase with a generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Joined {
    pub generation: i32,
    pub protocol_type: String,
    pub protocol: String,
    pub leader: MemberId,
    pub member_id: MemberId,
    /// Every member with its metadata for the chosen protocol, for the leader; empty for the others.
    pub members: Vec<JoinedMember>,
    pub skip_assignment: bool,
}

/// One member in the leader's JoinGroup answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinedMember {
    pub id: MemberId,
    pub instance_id: Option<InstanceId>,
    pub metadata: Bytes,
}

/// A SyncGroup answer: the member's assignment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Synced {
    pub assignment: Bytes,
    pub protocol_type: String,
    pub protocol: String,
}

/// The answer to a `Request`, one variant for each.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    Join(Result<Joined, Refused>),
    Sync(Result<Synced, ErrorCode>),
    Heartbeat(ErrorCode),
    /// One code for each member named, in order.
    Leave(Vec<ErrorCode>),
    /// One code for each offset sent, in order.
    Commit(Vec<ErrorCode>),
    /// One code for each partition, in order; `Err` when the whole request is refused.
    DeleteOffsets(Result<Vec<ErrorCode>, ErrorCode>),
    Delete(ErrorCode),
}

// ---- events and actions

/// Who waits for an answer: the driver's own token for one request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Asker(pub u64);

/// One write the machine asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WriteId(pub u64);

/// A group's timers. Starting one that runs restarts it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Timer {
    /// A group with no generation yet waits for more members before its first one.
    InitialJoin,
    /// The longest a rebalance waits for the members to rejoin.
    Join,
    /// The longest a new generation waits for every member's SyncGroup.
    Sync,
    /// A member's session: it is removed if it stays silent this long.
    Session(MemberId),
    /// A new member whose first JoinGroup has not been answered.
    NewMember(MemberId),
    /// A member that was told its id and has not come back with it.
    Pending(MemberId),
    /// How long the requests behind a write wait for it.
    Write(WriteId),
}

/// What the driver tells the machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Request(Asker, Request),
    Fired(Timer),
    Written(WriteId, Outcome),
    /// A retention pass over the group's offsets ended and left the group in memory.
    RetentionPass,
    /// This broker stopped owning the group.
    Unowned,
}

/// How a write ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Committed,
    /// Another broker has loaded the group since this one did.
    Fenced,
    /// Pulicat refused it and nothing was written.
    Unavailable,
    /// A member's subscription and assignment, or an offset's metadata, are too large to store.
    TooLarge,
}

/// What the owner writes of a group. Each is one transaction, or several when it is large.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Write {
    /// A completed generation: its members, then the record that makes it the one everyone sees;
    /// afterwards the member keys of every other generation are deleted.
    Generation {
        record: GroupRecord,
        members: Vec<MemberRecord>,
    },
    /// The group turned Empty; afterwards the member keys of every generation are deleted.
    Empty {
        record: GroupRecord,
    },
    /// A static member came back under a new id, with no rebalance. `old` holds every id it may
    /// be stored under: the one it replaced, and those of earlier restarts whose write had not
    /// ended when this one was asked.
    Replaced {
        record: GroupRecord,
        old: Vec<MemberId>,
        new: MemberRecord,
    },
    Offsets(Vec<(TopicPartition, CommittedOffset)>),
    DeleteOffsets(Vec<TopicPartition>),
    DeleteGroup,
}

/// What the machine asks the driver to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Answer(Asker, Answer),
    /// Start the timer, to fire after this many milliseconds.
    Start(Timer, u64),
    Stop(Timer),
    Write(WriteId, Write),
    /// The group is gone from this broker (unloaded, fenced, deleted, or it never came to exist):
    /// the driver drops the machine.
    Forget,
}

/// What DescribeGroups and ListGroups show of a group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Described {
    pub state: State,
    pub protocol_type: String,
    pub protocol: String,
    pub members: Vec<MemberRecord>,
}

/// One group, as its owner holds it in memory.
#[derive(Debug)]
pub struct Group {
    config: Config,
    phase: Phase,
    /// The generation the members were last told, which can be ahead of the stored one.
    generation: i32,
    protocol_type: String,
    members: BTreeMap<MemberId, Member>,
    /// Members that were given an id and have not come back with it.
    pending: BTreeSet<MemberId>,
    /// The topics the members subscribe to; `None` when the group does not speak the consumer
    /// protocol or a subscription cannot be read.
    subscribed: Option<BTreeSet<String>>,
    /// The partitions with a commit that has not ended, and how many commits each has.
    committing: BTreeMap<TopicPartition, usize>,
    /// When the state of the stored record began.
    state_ms: u64,
    /// The timers the driver is running for the group.
    timers: BTreeSet<Timer>,
    /// The writes asked for that have not ended, and who waits for each.
    writes: BTreeMap<WriteId, Waiting>,
    last_write: u64,
    stored: Stored,
    /// The time of the event being handled.
    now: u64,
    /// What the event being handled has asked for so far.
    actions: Vec<Action>,
}

/// Where the group is in its life. Each state carries the data only it has.
#[derive(Debug)]
enum Phase {
    /// No such group.
    Absent,
    Empty,
    /// Members are rejoining; their JoinGroups wait.
    Preparing {
        /// Set while the wait before a group's first generation runs, instead of the join timer.
        delay: Option<InitialDelay>,
        /// The leader the next generation keeps if it rejoins.
        leader: Option<MemberId>,
    },
    /// The join phase ended; the leader's assignments are not written yet.
    Completing {
        chosen: Chosen,
        /// The members that have not sent their SyncGroup.
        unsynced: BTreeSet<MemberId>,
        /// The write of the generation, once the leader has synced.
        write: Option<WriteId>,
    },
    Stable {
        chosen: Chosen,
        unsynced: BTreeSet<MemberId>,
    },
    /// Being deleted.
    Dead,
}

/// What `groups` holds of the group, as far as the owner knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stored {
    /// Nothing: the group was not loaded and none of its writes has committed.
    Nothing,
    /// The record the group last wrote or was loaded from or, if it has written none, the empty
    /// one its first write made.
    InStep,
    /// An older record: the last write of the group's record failed.
    Behind,
}

/// The wait before a group's first generation.
#[derive(Debug)]
struct InitialDelay {
    /// How much of the rebalance timeout is left for further waits.
    remaining_ms: u64,
    /// Whether a member joined since the wait was last extended.
    member_joined: bool,
}

/// The protocol the members agreed on and who assigns: a leader without a protocol cannot be
/// written.
#[derive(Clone, Debug)]
struct Chosen {
    protocol: String,
    leader: MemberId,
}

/// One member as the owner keeps it.
#[derive(Clone, Debug)]
struct Member {
    instance_id: Option<InstanceId>,
    client_id: String,
    host: String,
    session_ms: i32,
    rebalance_ms: i32,
    protocols: Vec<Protocol>,
    assignment: Bytes,
    /// Its JoinGroup waits for the join phase to end, and its version.
    joining: Option<(Asker, i16)>,
    /// Its SyncGroup waits for the leader's.
    syncing: Option<Asker>,
    /// Never answered a JoinGroup yet.
    new: bool,
}

impl Group {
    /// A group this broker holds nothing of and `groups` has no record of: it does not exist until a
    /// JoinGroup without a member id, or a commit with no generation, creates it.
    pub fn new(config: Config) -> Self {
        Self::blank(config, Phase::Absent)
    }

    fn blank(config: Config, phase: Phase) -> Self {
        Self {
            config,
            phase,
            generation: 0,
            protocol_type: String::new(),
            members: BTreeMap::new(),
            pending: BTreeSet::new(),
            subscribed: None,
            committing: BTreeMap::new(),
            state_ms: 0,
            timers: BTreeSet::new(),
            writes: BTreeMap::new(),
            last_write: 0,
            stored: Stored::Nothing,
            now: 0,
            actions: Vec::new(),
        }
    }

    /// A group as `groups` holds it: Stable with these members, or Empty with none. Every member
    /// starts a full session, whatever it had before.
    pub fn loaded(
        config: Config,
        record: GroupRecord,
        members: Vec<MemberRecord>,
    ) -> (Self, Vec<Action>) {
        let mut group = Self::blank(config, Phase::Empty);
        group.stored = Stored::InStep;
        group.now = record.state_ms;
        group.state_ms = record.state_ms;
        group.generation = record.generation;
        group.protocol_type = record.protocol_type;
        if record.stable && !members.is_empty() {
            for member in members {
                let protocol = Protocol {
                    name: record.protocol.clone(),
                    metadata: member.subscription,
                };
                let member_id = member.id;
                group.members.insert(
                    member_id,
                    Member {
                        instance_id: member.instance_id,
                        client_id: member.client_id,
                        host: member.host,
                        session_ms: member.session_ms,
                        rebalance_ms: member.rebalance_ms,
                        protocols: vec![protocol],
                        assignment: member.assignment,
                        joining: None,
                        syncing: None,
                        new: false,
                    },
                );
            }
            let leader = MemberId(record.leader);
            let leader = if group.members.contains_key(&leader) {
                leader
            } else {
                group.members.keys().next().cloned().unwrap_or(leader)
            };
            let chosen = Chosen {
                protocol: record.protocol,
                leader,
            };
            group.subscribed = group.subscriptions(&chosen.protocol);
            group.phase = Phase::Stable {
                chosen,
                unsynced: BTreeSet::new(),
            };
            let ids: Vec<MemberId> = group.members.keys().cloned().collect();
            for id in &ids {
                group.start_session(id);
            }
            if group.members.len() > group.config.max_size {
                group.begin_rebalance();
                group.check_join();
            }
        }
        let actions = std::mem::take(&mut group.actions);
        (group, actions)
    }

    /// Takes one event at the owner's time `wall_ms` and says what to do.
    pub fn handle(&mut self, wall_ms: u64, event: Event) -> Vec<Action> {
        self.now = wall_ms;
        match event {
            Event::Request(asker, request) => self.request(asker, request),
            Event::Fired(timer) => {
                self.timers.remove(&timer);
                self.fired(timer);
            }
            Event::Written(id, outcome) => self.written(id, outcome),
            Event::RetentionPass => self.rewrite_empty(),
            Event::Unowned => self.unown(),
        }
        if self.forgettable() && self.actions.last() != Some(&Action::Forget) {
            self.actions.push(Action::Forget);
        }
        std::mem::take(&mut self.actions)
    }

    /// Whether the group holds nothing worth keeping: it does not exist, or it is Empty with no
    /// pending member and no write on its way, and `groups` holds nothing of it. The machine asks
    /// to be forgotten after any event that leaves it so; a group just made with [`Group::new`] is
    /// so before any event.
    pub fn forgettable(&self) -> bool {
        match self.phase {
            Phase::Absent => true,
            Phase::Empty => {
                self.stored == Stored::Nothing && self.pending.is_empty() && self.writes.is_empty()
            }
            _ => false,
        }
    }

    fn request(&mut self, asker: Asker, request: Request) {
        match request {
            Request::Join(join) => self.join(asker, join),
            Request::Sync(sync) => self.sync(asker, sync),
            Request::Heartbeat(caller) => self.heartbeat(asker, caller),
            Request::Leave(leaving) => self.leave(asker, leaving),
            Request::Commit(commit) => self.commit(asker, commit),
            Request::DeleteOffsets(partitions) => self.delete_offsets(asker, partitions),
            Request::Delete => self.delete(asker),
        }
    }

    /// The topics the members subscribe to: `None` when the group does not speak the consumer
    /// protocol or a subscription cannot be read.
    pub fn subscribed(&self) -> Option<&BTreeSet<String>> {
        self.subscribed.as_ref()
    }

    /// The partitions with a commit that has not ended.
    pub fn committing(&self) -> impl Iterator<Item = TopicPartition> + '_ {
        self.committing.keys().copied()
    }
}
