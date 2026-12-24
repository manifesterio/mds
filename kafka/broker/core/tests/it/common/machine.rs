//! A harness for the group state machine: a group with a clock, the way to send it requests,
//! timers and write outcomes, and short builders for the actions and answers it should return.
use bytes::Bytes;
use mds_kafka_broker_core::group::{
    Action, Answer, Asker, Caller, Commit, CommittedOffset, Config, Event, Group, GroupRecord,
    Join, Joined, JoinedMember, Leaving, MemberRecord, Outcome, Protocol, Refused, Request, State,
    Synced, Timer, Write, WriteId,
};
use mds_kafka_broker_core::ids::{InstanceId, MemberId, TopicNum, TopicPartition};
use mds_kafka_protocol::ErrorCode;
use mds_kafka_protocol::consumer::{ConsumerProtocolSubscription, MemberMetadata};

pub(crate) const SESSION: u64 = 45_000;
pub(crate) const REBALANCE: u64 = 300_000;
pub(crate) const WRITE_TIMEOUT: u64 = 5_000;

pub(crate) fn id(name: &str) -> MemberId {
    MemberId(name.to_owned())
}

pub(crate) fn instance(name: &str) -> InstanceId {
    InstanceId(name.to_owned())
}

/// A consumer's metadata for a protocol: the topics it subscribes to.
pub(crate) fn meta(topics: &[&str]) -> Bytes {
    let subscription = ConsumerProtocolSubscription {
        topics: topics.iter().map(|t| (*t).to_owned()).collect(),
        ..ConsumerProtocolSubscription::default()
    };
    let metadata = MemberMetadata::default().subscription(subscription);
    Bytes::try_from(&metadata).expect("metadata encodes")
}

pub(crate) fn partition(topic: u64, partition: u32) -> TopicPartition {
    TopicPartition {
        topic: TopicNum(topic),
        partition,
    }
}

pub(crate) fn protocol(name: &str, topics: &[&str]) -> Protocol {
    Protocol {
        name: name.to_owned(),
        metadata: meta(topics),
    }
}

/// A `JoinGroup` v9 from a member that names its id: range, subscribed to `orders`.
pub(crate) fn join(member: &str) -> Join {
    Join {
        version: 9,
        member_id: Some(id(member)),
        instance_id: None,
        client_id: member.to_owned(),
        host: "h".to_owned(),
        session_ms: 45_000,
        rebalance_ms: 300_000,
        protocol_type: "consumer".to_owned(),
        protocols: vec![protocol("range", &["orders"])],
        fresh_id: id(&format!("{member}-unused")),
    }
}

/// A `JoinGroup` v9 with no member id, which makes a new member called `member` if it is accepted.
pub(crate) fn fresh(member: &str) -> Join {
    Join {
        member_id: None,
        fresh_id: id(member),
        ..join(member)
    }
}

/// The same for a client that is too old to be told its id first.
pub(crate) fn fresh_v3(member: &str) -> Join {
    Join {
        version: 3,
        ..fresh(member)
    }
}

pub(crate) fn caller(member: &str, generation: i32) -> Caller {
    Caller {
        member_id: id(member),
        instance_id: None,
        generation,
    }
}

pub(crate) fn sync(member: &str, generation: i32, assignments: &[(&str, &str)]) -> Request {
    Request::Sync(mds_kafka_broker_core::group::Sync {
        caller: caller(member, generation),
        protocol_type: None,
        protocol: None,
        assignments: assignments
            .iter()
            .map(|(m, a)| (id(m), Bytes::from((*a).to_owned())))
            .collect(),
    })
}

pub(crate) fn leave(members: &[&str]) -> Request {
    Request::Leave(
        members
            .iter()
            .map(|m| Leaving {
                member_id: Some(id(m)),
                instance_id: None,
            })
            .collect(),
    )
}

pub(crate) fn offset(offset: i64) -> CommittedOffset {
    CommittedOffset {
        offset,
        leader_epoch: None,
        metadata: String::new(),
        commit_ms: 0,
        expire_ms: None,
    }
}

/// A commit from a member of the group.
pub(crate) fn commit(
    member: &str,
    generation: i32,
    offsets: Vec<(TopicPartition, CommittedOffset)>,
) -> Request {
    Request::Commit(Commit {
        generation,
        member_id: Some(id(member)),
        instance_id: None,
        offsets,
    })
}

/// A commit from a simple consumer: no generation, no member.
pub(crate) fn simple_commit(offsets: Vec<(TopicPartition, CommittedOffset)>) -> Request {
    Request::Commit(Commit {
        generation: -1,
        member_id: None,
        instance_id: None,
        offsets,
    })
}

/// What a loaded member's record holds: `assign-{name}` as its assignment.
pub(crate) fn member_record(name: &str, instance_id: Option<&str>) -> MemberRecord {
    MemberRecord {
        id: id(name),
        instance_id: instance_id.map(instance),
        client_id: name.to_owned(),
        host: "h".to_owned(),
        session_ms: 45_000,
        rebalance_ms: 300_000,
        subscription: meta(&["orders"]),
        assignment: Bytes::from(format!("assign-{name}")),
    }
}

/// A group, the time it is at, and the next number for a request.
pub(crate) struct Machine {
    pub(crate) group: Group,
    pub(crate) now: u64,
}

impl Machine {
    /// A group that does not exist.
    pub(crate) fn new() -> Self {
        Self::with_config(Config::default())
    }

    pub(crate) fn with_config(config: Config) -> Self {
        Self {
            group: Group::new(config),
            now: 1_000_000,
        }
    }

    /// A Stable group of generation 7 loaded with these members, the first of them its leader.
    pub(crate) fn stable(members: &[&str]) -> Self {
        Self::stable_with(
            Config::default(),
            members.iter().map(|m| (*m, None)).collect(),
        )
    }

    /// Stable members, each with its instance id if static.
    pub(crate) fn stable_with(config: Config, members: Vec<(&str, Option<&str>)>) -> Self {
        let record = GroupRecord {
            stable: true,
            generation: 7,
            protocol_type: "consumer".to_owned(),
            protocol: "range".to_owned(),
            leader: members[0].0.to_owned(),
            state_ms: 500,
        };
        let members = members
            .into_iter()
            .map(|(name, instance)| member_record(name, instance))
            .collect();
        Self::loaded(config, record, members).0
    }

    /// An Empty group of generation 7 that once had consumers, loaded.
    pub(crate) fn empty() -> Self {
        let record = GroupRecord {
            stable: false,
            generation: 7,
            protocol_type: "consumer".to_owned(),
            protocol: String::new(),
            leader: String::new(),
            state_ms: 500,
        };
        Self::loaded(Config::default(), record, Vec::new()).0
    }

    pub(crate) fn loaded(
        config: Config,
        record: GroupRecord,
        members: Vec<MemberRecord>,
    ) -> (Self, Vec<Action>) {
        let (group, actions) = Group::loaded(config, record, members);
        (
            Self {
                group,
                now: 1_000_000,
            },
            actions,
        )
    }

    /// A group in `CompletingRebalance` at generation 8: these members of a Stable group of
    /// generation 7 all rejoined at time 10,000. The first of them is the leader.
    pub(crate) fn completing(members: &[&str]) -> Self {
        let mut machine = Self::stable(members);
        machine.now = 10_000;
        for (n, member) in members.iter().enumerate() {
            machine.send(n as u64 + 1, Request::Join(join(member)));
        }
        machine.now = 12_000;
        machine
    }

    pub(crate) fn send(&mut self, asker: u64, request: Request) -> Vec<Action> {
        self.event(Event::Request(Asker(asker), request))
    }

    pub(crate) fn fire(&mut self, timer: Timer) -> Vec<Action> {
        self.event(Event::Fired(timer))
    }

    pub(crate) fn written(&mut self, write: u64, outcome: Outcome) -> Vec<Action> {
        self.event(Event::Written(WriteId(write), outcome))
    }

    pub(crate) fn event(&mut self, event: Event) -> Vec<Action> {
        self.group.handle(self.now, event)
    }

    pub(crate) fn state(&self) -> State {
        self.group.describe().state
    }
}

// ---- what should come back

pub(crate) fn answer(asker: u64, answer: Answer) -> Action {
    Action::Answer(Asker(asker), answer)
}

pub(crate) fn start(timer: Timer, ms: u64) -> Action {
    Action::Start(timer, ms)
}

pub(crate) fn stop(timer: Timer) -> Action {
    Action::Stop(timer)
}

pub(crate) fn write(number: u64, write: Write) -> Action {
    Action::Write(WriteId(number), write)
}

/// The write timer a write starts with it.
pub(crate) fn write_timer(number: u64) -> Action {
    start(Timer::Write(WriteId(number)), WRITE_TIMEOUT)
}

pub(crate) fn stop_write_timer(number: u64) -> Action {
    stop(Timer::Write(WriteId(number)))
}

pub(crate) fn session(member: &str) -> Timer {
    Timer::Session(id(member))
}

pub(crate) fn new_member(member: &str) -> Timer {
    Timer::NewMember(id(member))
}

pub(crate) fn pending(member: &str) -> Timer {
    Timer::Pending(id(member))
}

pub(crate) fn start_session(member: &str) -> Action {
    start(session(member), SESSION)
}

/// A `JoinGroup` answer for `member` of generation `generation` led by `leader`: with the whole
/// member list (each with metadata for `range`) when `members` is not empty.
pub(crate) fn joined(generation: i32, leader: &str, member: &str, members: &[&str]) -> Answer {
    Answer::Join(Ok(Joined {
        generation,
        protocol_type: "consumer".to_owned(),
        protocol: "range".to_owned(),
        leader: id(leader),
        member_id: id(member),
        members: members
            .iter()
            .map(|m| JoinedMember {
                id: id(m),
                instance_id: None,
                metadata: meta(&["orders"]),
            })
            .collect(),
        skip_assignment: false,
    }))
}

pub(crate) fn refused(error: ErrorCode, member_id: &str) -> Answer {
    Answer::Join(Err(Refused {
        error,
        member_id: member_id.to_owned(),
    }))
}

/// A `SyncGroup` answer: the member's assignment under `range`.
pub(crate) fn synced(assignment: &str) -> Answer {
    Answer::Sync(Ok(Synced {
        assignment: Bytes::from(assignment.to_owned()),
        protocol_type: "consumer".to_owned(),
        protocol: "range".to_owned(),
    }))
}

pub(crate) fn sync_error(error: ErrorCode) -> Answer {
    Answer::Sync(Err(error))
}

pub(crate) fn committed(codes: &[ErrorCode]) -> Answer {
    Answer::Commit(codes.to_vec())
}

/// The record a Stable group of `generation` led by `leader` is written as, which began at
/// `state_ms`.
pub(crate) fn stable_record(generation: i32, leader: &str, state_ms: u64) -> GroupRecord {
    GroupRecord {
        stable: true,
        generation,
        protocol_type: "consumer".to_owned(),
        protocol: "range".to_owned(),
        leader: leader.to_owned(),
        state_ms,
    }
}

/// A member as a generation's write holds it: `assign-{name}` unless sync gave another.
pub(crate) fn written_member(name: &str, assignment: &str) -> MemberRecord {
    MemberRecord {
        assignment: Bytes::from(assignment.to_owned()),
        ..member_record(name, None)
    }
}
