//! A consumer that is a member of a group, as the Java client behaves: it finds the group's
//! coordinator, joins and syncs, heartbeats, fetches the partitions it is assigned from where the
//! group's offsets say, commits what it has read, and rejoins when the group tells it to. Every
//! request and answer is an event of the history, and an answer it does not expect is noted and
//! tried again after a pause.
use super::super::client::{commit_topics, fetch_topics, offsets_fetched};
use super::super::record::now_ms;
use super::super::{Assignor, Membership};
use super::{BACKOFF_MS, METADATA_EVERY_MS, NONE, Session};
use crate::history::{Answer, CommitOffset, Op};
use bytes::Bytes;
use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_protocol::consumer::{
    CONSUMER, ConsumerProtocolAssignment, ConsumerProtocolSubscription, MemberAssignment,
    MemberMetadata, TopicPartition as Owned,
};
use mds_kafka_protocol::join_group_request::JoinGroupRequestProtocol;
use mds_kafka_protocol::leave_group_request::MemberIdentity;
use mds_kafka_protocol::offset_fetch_request::OffsetFetchRequestGroup;
use mds_kafka_protocol::sync_group_request::SyncGroupRequestAssignment;
use mds_kafka_protocol::{
    FindCoordinatorRequest, HeartbeatRequest, JoinGroupRequest, JoinGroupResponse,
    LeaveGroupRequest, OffsetCommitRequest, OffsetFetchRequest, Request, SyncGroupRequest,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;
use tokio::time::sleep;

/// How long the answer to a request that is not parked at the owner may take.
const REQUEST_LIMIT: Duration = Duration::from_millis(2_500);

/// How much longer than the rebalance timeout a join or a sync may take: the owner parks them for
/// that long.
const PARKED_SLACK: Duration = Duration::from_secs(4);

/// The pause before a request is sent again to a group that is loading.
const LOADING_PAUSE_MS: u64 = 100;

/// The pause of a member that has no partition to fetch yet.
const IDLE_MS: u64 = 100;

const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const NOT_COORDINATOR: i16 = 16;
const ILLEGAL_GENERATION: i16 = 22;
const UNKNOWN_MEMBER_ID: i16 = 25;
const REBALANCE_IN_PROGRESS: i16 = 27;
const MEMBER_ID_REQUIRED: i16 = 79;
const FENCED_INSTANCE_ID: i16 = 82;

/// The counter of each error code a member sees; every other code is counted as one.
const SEEN: [(i16, &str); 22] = [
    (1, "member.saw.offset_out_of_range"),
    (3, "member.saw.unknown_topic_or_partition"),
    (6, "member.saw.not_leader_or_follower"),
    (7, "member.saw.request_timed_out"),
    (
        COORDINATOR_LOAD_IN_PROGRESS,
        "member.saw.coordinator_load_in_progress",
    ),
    (
        COORDINATOR_NOT_AVAILABLE,
        "member.saw.coordinator_not_available",
    ),
    (NOT_COORDINATOR, "member.saw.not_coordinator"),
    (ILLEGAL_GENERATION, "member.saw.illegal_generation"),
    (23, "member.saw.inconsistent_group_protocol"),
    (24, "member.saw.invalid_group_id"),
    (UNKNOWN_MEMBER_ID, "member.saw.unknown_member_id"),
    (26, "member.saw.invalid_session_timeout"),
    (REBALANCE_IN_PROGRESS, "member.saw.rebalance_in_progress"),
    (35, "member.saw.unsupported_version"),
    (42, "member.saw.invalid_request"),
    (MEMBER_ID_REQUIRED, "member.saw.member_id_required"),
    (81, "member.saw.group_max_size_reached"),
    (FENCED_INSTANCE_ID, "member.saw.fenced_instance_id"),
    (88, "member.saw.unstable_offset_commit"),
    (-1, "member.saw.unknown_server_error"),
    (8, "member.saw.message_too_large"),
    (47, "member.saw.invalid_commit_offset_size"),
];

/// A partition of a topic.
type Part = (String, i32);

/// What a consumer holds as a member of a group.
pub(super) struct Member {
    /// The id the group's owner gave it; empty until it does.
    id: String,
    /// The generation it holds, or -1.
    generation: i32,
    /// The generation it held before the last join was answered, or -1.
    left: i32,
    /// What it held going into the last rebalance, for the commits that were in flight.
    held: Vec<(Part, i64)>,
    /// The broker said to own the group.
    coordinator: Option<NodeId>,
    /// Which of the bootstrap brokers it asks next.
    bootstrap_turn: usize,
    /// The partitions it is assigned, and those of them whose offset it has not read yet.
    owned: BTreeSet<Part>,
    unpositioned: BTreeSet<Part>,
    /// The offset it last committed or read as committed, of each partition.
    committed: BTreeMap<Part, i64>,
    /// Which partition it fetches next.
    turn: usize,
    /// When it heartbeats next, and when it commits next.
    beat_at: u64,
    commit_at: u64,
    /// Whether it has to join before it does anything else.
    rejoin: bool,
    /// Whether it was told it is fenced and stopped for good.
    stopped: bool,
    crashes: VecDeque<(u64, u64)>,
    hangs: VecDeque<(u64, u64)>,
}

impl Default for Member {
    fn default() -> Self {
        Self {
            id: String::new(),
            generation: -1,
            left: -1,
            held: Vec::new(),
            coordinator: None,
            bootstrap_turn: 0,
            owned: BTreeSet::new(),
            unpositioned: BTreeSet::new(),
            committed: BTreeMap::new(),
            turn: 0,
            beat_at: 0,
            commit_at: 0,
            rejoin: true,
            stopped: false,
            crashes: VecDeque::new(),
            hangs: VecDeque::new(),
        }
    }
}

impl Session {
    /// The member's run: until it stops, it makes sure it knows its coordinator, then joins if it
    /// has to, and otherwise does one thing of its work.
    pub(super) async fn member_work(&mut self) {
        let Some(group) = self.plan.group.clone() else {
            return;
        };
        self.answer_within = REQUEST_LIMIT;
        let sorted = |mut moments: Vec<(u64, u64)>| {
            moments.sort_unstable();
            VecDeque::from(moments)
        };
        self.member.crashes = sorted(group.crashes.clone());
        self.member.hangs = sorted(group.hangs.clone());
        sleep(Duration::from_millis(
            self.plan.from_ms.saturating_sub(now_ms()),
        ))
        .await;
        loop {
            let now = now_ms();
            if self.member.stopped {
                return;
            }
            if now >= self.plan.until_ms {
                self.finish(&group).await;
                return;
            }
            if self
                .member
                .crashes
                .front()
                .is_some_and(|(at, _)| *at <= now)
            {
                let away = self.member.crashes.pop_front().map_or(0, |(_, away)| away);
                self.crash(away).await;
            } else if !self.coordinator_ready(&group).await {
                sleep(Duration::from_millis(BACKOFF_MS)).await;
            } else if self.member.rejoin {
                self.join(&group).await;
            } else {
                self.work_once(&group, now).await;
            }
        }
    }

    /// Stops without leaving, and comes back after `away` ms as a new process: with no member id
    /// and nothing it held.
    async fn crash(&mut self, away: u64) {
        self.recorder.bump("member.crashes");
        self.conn = None;
        self.positions.clear();
        let (crashes, hangs) = (
            std::mem::take(&mut self.member.crashes),
            std::mem::take(&mut self.member.hangs),
        );
        self.member = Member {
            crashes,
            hangs,
            ..Member::default()
        };
        sleep(Duration::from_millis(away)).await;
    }

    /// At the end of its run a member that leaves commits what it read and leaves; one that does
    /// not just goes away.
    async fn finish(&mut self, group: &Membership) {
        if !group.leaves || self.member.id.is_empty() || !self.coordinator_ready(group).await {
            return;
        }
        let parts = self.changed();
        self.commit(group, self.member.generation, parts, false)
            .await;
        let mut member = MemberIdentity::default();
        member.member_id.clone_from(&self.member.id);
        member.group_instance_id.clone_from(&group.instance);
        member.reason = Some("the consumer is being closed".to_owned());
        let mut request = LeaveGroupRequest::default();
        request.group_id.clone_from(&group.group);
        request.members = Some(vec![member]);
        let op = Op::LeaveGroup {
            group: group.group.clone(),
            members: vec![(self.member.id.clone(), group.instance.clone())],
        };
        let limit = self.answer_within;
        let left = self
            .call(limit, 5, op, request, |r| {
                let codes: Vec<i16> = r.members.iter().flatten().map(|m| m.error_code).collect();
                let answer = Answer::GroupCodes {
                    error_code: r.error_code,
                    codes: codes.clone(),
                };
                (answer, [vec![r.error_code], codes].concat())
            })
            .await;
        if left.is_some() {
            self.recorder.bump("member.left");
        }
    }

    /// Makes sure the connection is to the broker that owns the group: asks any broker for it if
    /// it does not know it, and connects to it.
    async fn coordinator_ready(&mut self, group: &Membership) -> bool {
        let connected = self.conn.as_ref().map(|c| c.broker);
        if connected.is_some() && connected == self.member.coordinator {
            return true;
        }
        if connected.is_none() {
            let node = self.member.coordinator.unwrap_or_else(|| {
                let turn = self.member.bootstrap_turn;
                self.member.bootstrap_turn += 1;
                let bootstrap = &self.plan.bootstrap;
                bootstrap
                    .get(turn % bootstrap.len().max(1))
                    .copied()
                    .unwrap_or(NodeId(1))
            });
            if !self.connect_to(node).await {
                self.member.coordinator = None;
                return false;
            }
            if self.member.coordinator == Some(node) {
                return true;
            }
        }
        let Some(node) = self.find_coordinator(group).await else {
            return false;
        };
        if self.conn.as_ref().map(|c| c.broker) != Some(node) {
            self.conn = None;
            if !self.connect_to(node).await {
                return false;
            }
        }
        self.member.coordinator = Some(node);
        true
    }

    async fn find_coordinator(&mut self, group: &Membership) -> Option<NodeId> {
        let op = Op::FindCoordinator {
            group: group.group.clone(),
        };
        let request = FindCoordinatorRequest::default()
            .key_type(Some(0))
            .coordinator_keys(Some(vec![group.group.clone()]));
        let limit = self.answer_within;
        let (response, _) = self
            .call(limit, 4, op, request, |r| {
                let first = r.coordinators.iter().flatten().next();
                let (node, error_code) = first.map_or((-1, COORDINATOR_NOT_AVAILABLE), |c| {
                    (c.node_id, c.error_code)
                });
                let answer = Answer::Coordinator {
                    node: NodeId(node),
                    error_code,
                };
                (answer, vec![error_code])
            })
            .await?;
        let first = response.coordinators.into_iter().flatten().next()?;
        (first.error_code == NONE && first.node_id >= 0).then_some(NodeId(first.node_id))
    }

    /// One thing a member that is in its group does: it sits out a hang, heartbeats, commits,
    /// asks for the offsets of the partitions it was just given, or fetches.
    async fn work_once(&mut self, group: &Membership, now: u64) {
        if let Some((_, length)) = self
            .member
            .hangs
            .front()
            .copied()
            .filter(|(at, _)| *at <= now)
        {
            self.member.hangs.pop_front();
            self.hang(group, length).await;
        } else if now >= self.member.beat_at {
            let code = self.beat(group).await;
            self.member.beat_at = now_ms() + beat_every(group);
            self.react(code).await;
        } else if now >= self.member.commit_at {
            self.member.commit_at = now + group.commit_every_ms;
            let parts = self.changed();
            self.commit(group, self.member.generation, parts, true)
                .await;
        } else if self
            .known
            .asked_ms
            .is_none_or(|at| now >= at + METADATA_EVERY_MS)
        {
            self.metadata().await;
        } else if !self.member.unpositioned.is_empty() {
            self.read_offsets(group).await;
        } else if let Some((topic, partition)) = self.next_partition() {
            self.fetch(&topic, partition, None).await;
        } else {
            sleep(Duration::from_millis(IDLE_MS)).await;
        }
    }

    /// The next partition to fetch, among those it owns, whose topic Metadata has shown.
    fn next_partition(&mut self) -> Option<Part> {
        let ready: Vec<&Part> = (self.member.owned.iter())
            .filter(|p| !self.member.unpositioned.contains(*p))
            .filter(|(topic, _)| self.known.topics.contains_key(topic))
            .collect();
        let at = self.member.turn % ready.len().max(1);
        let next = ready.get(at).map(|p| (*p).clone());
        self.member.turn += 1;
        next
    }

    /// Does nothing but heartbeat for `length` ms, as a client that does not poll.
    async fn hang(&mut self, group: &Membership, length: u64) {
        self.recorder.bump("member.hangs");
        let until = now_ms() + length;
        while now_ms() < until && self.conn.is_some() {
            sleep(Duration::from_millis(beat_every(group))).await;
            let code = self.beat(group).await;
            if code != REBALANCE_IN_PROGRESS {
                self.react(code).await;
            }
        }
        self.member.beat_at = 0;
    }

    /// The offsets it read and has not committed, of the partitions it owns.
    fn changed(&self) -> Vec<(Part, i64)> {
        let parts = self.member.owned.iter();
        let parts = parts.filter(|p| !self.member.unpositioned.contains(*p));
        let moved = parts.filter_map(|p| {
            let at = *self.positions.get(p)?;
            (at > self.member.committed.get(p).copied().unwrap_or(0)).then(|| (p.clone(), at))
        });
        moved.collect()
    }

    /// The code of a heartbeat; `NONE` when it did not get an answer, which it notes by not
    /// knowing its coordinator.
    async fn beat(&mut self, group: &Membership) -> i16 {
        let op = Op::Heartbeat {
            group: group.group.clone(),
            member_id: self.member.id.clone(),
            instance_id: group.instance.clone(),
            generation: self.member.generation,
        };
        let mut request = HeartbeatRequest::default();
        request.group_id.clone_from(&group.group);
        request.generation_id = self.member.generation;
        request.member_id.clone_from(&self.member.id);
        request.group_instance_id.clone_from(&group.instance);
        let limit = self.answer_within;
        let answered = self
            .call(limit, 4, op, request, |r| {
                (
                    Answer::Beat {
                        error_code: r.error_code,
                    },
                    vec![r.error_code],
                )
            })
            .await;
        answered.map_or(NONE, |(response, _)| response.error_code)
    }

    /// Commits `parts` as a member at `generation`. With `react`, an error answer changes what
    /// the member does, and an accepted commit is what the group holds from then on.
    async fn commit(
        &mut self,
        group: &Membership,
        generation: i32,
        parts: Vec<(Part, i64)>,
        react: bool,
    ) {
        if parts.is_empty() || self.conn.is_none() {
            return;
        }
        let offsets: Vec<CommitOffset> = parts
            .iter()
            .map(|((topic, partition), offset)| CommitOffset {
                topic: topic.clone(),
                partition: *partition,
                offset: *offset,
            })
            .collect();
        let mut request = OffsetCommitRequest::default();
        request.group_id.clone_from(&group.group);
        request.generation_id_or_member_epoch = Some(generation);
        request.member_id = Some(self.member.id.clone());
        request.group_instance_id.clone_from(&group.instance);
        request.retention_time_ms = Some(-1);
        request.topics = Some(commit_topics(&offsets));
        let op = Op::OffsetCommit {
            group: group.group.clone(),
            member_id: self.member.id.clone(),
            instance_id: group.instance.clone(),
            generation,
            offsets,
        };
        let limit = self.answer_within;
        let answered = self
            .call(limit, 9, op, request, |r| {
                let topics = r.topics.iter().flatten();
                let parts = topics.flat_map(|t| t.partitions.iter().flatten());
                let codes: Vec<i16> = parts.map(|p| p.error_code).collect();
                let answer = Answer::GroupCodes {
                    error_code: 0,
                    codes: codes.clone(),
                };
                (answer, codes)
            })
            .await;
        let Some((_, codes)) = answered else {
            return;
        };
        if !react {
            return;
        }
        match codes.iter().copied().find(|c| *c != NONE) {
            Some(code) => self.react(code).await,
            None => self.member.committed.extend(parts),
        }
    }

    /// Reads the committed offset of each partition it was given, to fetch from there.
    async fn read_offsets(&mut self, group: &Membership) {
        let wanted: Vec<Part> = self.member.unpositioned.iter().cloned().collect();
        let require_stable = self.rng.percent(25);
        let mut asked = OffsetFetchRequestGroup::default();
        asked.group_id.clone_from(&group.group);
        asked.member_epoch = Some(-1);
        asked.topics = Some(fetch_topics(&wanted));
        let mut request = OffsetFetchRequest::default();
        request.require_stable = Some(require_stable);
        request.groups = Some(vec![asked]);
        let op = Op::OffsetFetch {
            group: group.group.clone(),
            partitions: Some(wanted),
            require_stable,
        };
        let limit = self.answer_within;
        let answered = self
            .call(limit, 8, op, request, |r| {
                let answer = offsets_fetched(r.clone());
                let codes = match &answer {
                    Answer::OffsetsFetched {
                        error_code,
                        offsets,
                    } => [
                        vec![*error_code],
                        offsets.iter().map(|o| o.error_code).collect(),
                    ]
                    .concat(),
                    _ => Vec::new(),
                };
                (answer, codes)
            })
            .await;
        let Some((response, _)) = answered else {
            return;
        };
        let Answer::OffsetsFetched {
            error_code,
            offsets,
        } = offsets_fetched(response)
        else {
            return;
        };
        if error_code != NONE {
            self.react(error_code).await;
            return;
        }
        for found in offsets.iter().filter(|o| o.error_code == NONE) {
            let part = (found.topic.clone(), found.partition);
            if found.offset >= 0 {
                self.member.committed.insert(part.clone(), found.offset);
            }
            self.positions.insert(part.clone(), found.offset.max(0));
            self.member.unpositioned.remove(&part);
        }
        if offsets.iter().any(|o| o.error_code != NONE) {
            sleep(Duration::from_millis(BACKOFF_MS)).await;
        }
    }

    /// Joins the group: one `JoinGroup`, and when it is answered with a generation, the `SyncGroup`
    /// that follows.
    async fn join(&mut self, group: &Membership) {
        if self
            .known
            .asked_ms
            .is_none_or(|at| now_ms() >= at + METADATA_EVERY_MS)
        {
            self.metadata().await;
        }
        let held = self.member.owned.iter().filter_map(|p| {
            let at = *self.positions.get(p)?;
            Some((p.clone(), at))
        });
        self.member.held = held.collect();
        if group.assignor == Assignor::Range && !self.member.owned.is_empty() {
            let parts = self.changed();
            self.commit(group, self.member.generation, parts, false)
                .await;
            self.member.owned.clear();
            self.member.unpositioned.clear();
            self.member.committed.clear();
            self.positions.clear();
        }
        let name = protocol_name(group.assignor);
        let protocol = JoinGroupRequestProtocol::default()
            .name(name.to_owned())
            .metadata(self.subscription(group));
        let mut request = JoinGroupRequest::default();
        request.group_id.clone_from(&group.group);
        request.session_timeout_ms = i32::try_from(group.session_ms).unwrap_or(i32::MAX);
        request.rebalance_timeout_ms = Some(i32::try_from(group.rebalance_ms).unwrap_or(i32::MAX));
        request.member_id.clone_from(&self.member.id);
        request.group_instance_id.clone_from(&group.instance);
        CONSUMER.clone_into(&mut request.protocol_type);
        request.protocols = Some(vec![protocol]);
        let op = Op::JoinGroup {
            group: group.group.clone(),
            member_id: self.member.id.clone(),
            instance_id: group.instance.clone(),
            protocols: vec![name.to_owned()],
            session_ms: request.session_timeout_ms,
            rebalance_ms: request.rebalance_timeout_ms.unwrap_or_default(),
        };
        let limit = Duration::from_millis(u64::from(group.rebalance_ms)) + PARKED_SLACK;
        let answered = self
            .call(limit, 9, op, request, |r| {
                let members = r.members.iter().flatten();
                let answer = Answer::Joined {
                    error_code: r.error_code,
                    generation: r.generation_id,
                    protocol: r.protocol_name.clone().unwrap_or_default(),
                    leader: r.leader.clone(),
                    member_id: r.member_id.clone(),
                    members: members
                        .map(|m| (m.member_id.clone(), m.group_instance_id.clone()))
                        .collect(),
                    skip_assignment: r.skip_assignment.unwrap_or(false),
                };
                (answer, vec![r.error_code])
            })
            .await;
        let Some((response, _)) = answered else {
            sleep(Duration::from_millis(BACKOFF_MS)).await;
            return;
        };
        match response.error_code {
            NONE => self.joined(group, response).await,
            MEMBER_ID_REQUIRED => self.member.id = response.member_id,
            code => self.react(code).await,
        }
    }

    /// What it sends of itself in a `JoinGroup`: its topics and, for the cooperative assignor, what
    /// it owns and from which generation.
    fn subscription(&self, group: &Membership) -> Bytes {
        let cooperative = group.assignor == Assignor::CooperativeSticky;
        let mut owned: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
        for (topic, partition) in self.member.owned.iter().filter(|_| cooperative) {
            owned.entry(topic).or_default().push(*partition);
        }
        let owned = owned
            .into_iter()
            .map(|(topic, partitions)| Owned::from((topic, partitions)));
        let subscription = ConsumerProtocolSubscription::default()
            .topics(self.plan.topics.clone())
            .owned_partitions(owned)
            .generation_id(Some(if cooperative {
                self.member.generation
            } else {
                -1
            }));
        let metadata = MemberMetadata::default()
            .version(3)
            .subscription(subscription);
        Bytes::try_from(&metadata).unwrap_or_default()
    }

    /// A `JoinGroup` was answered with a generation: it leads if it is the leader and was not told
    /// to leave the assignments as they are, and then it syncs.
    async fn joined(&mut self, group: &Membership, joined: JoinGroupResponse) {
        self.member.left = self.member.generation;
        self.member.generation = joined.generation_id;
        self.member.id.clone_from(&joined.member_id);
        self.member.beat_at = now_ms() + beat_every(group);
        let leads = joined.leader == joined.member_id && !joined.skip_assignment.unwrap_or(false);
        let assignments = if leads {
            self.assign(group, &joined)
        } else {
            Vec::new()
        };
        if group.stale_commits {
            self.commit_in_flight(group, self.member.left).await;
            self.commit_in_flight(group, self.member.generation).await;
        }
        let protocol = joined.protocol_name.unwrap_or_default();
        self.sync(group, &protocol, assignments).await;
    }

    /// A commit that was on its way before the rebalance: of what it held going into it, at
    /// `generation`. Its answer changes nothing.
    async fn commit_in_flight(&mut self, group: &Membership, generation: i32) {
        if generation >= 0 {
            self.recorder.bump("member.commits_in_flight");
            let held = self.member.held.clone();
            self.commit(group, generation, held, false).await;
        }
    }

    async fn sync(
        &mut self,
        group: &Membership,
        protocol: &str,
        assignments: Vec<(String, Bytes)>,
    ) {
        let mut request = SyncGroupRequest::default();
        request.group_id.clone_from(&group.group);
        request.generation_id = self.member.generation;
        request.member_id.clone_from(&self.member.id);
        request.group_instance_id.clone_from(&group.instance);
        request.protocol_type = Some(CONSUMER.to_owned());
        request.protocol_name = Some(protocol.to_owned());
        let sent = assignments.iter().map(|(member, bytes)| {
            SyncGroupRequestAssignment::default()
                .member_id(member.clone())
                .assignment(bytes.clone())
        });
        request.assignments = Some(sent.collect());
        let op = Op::SyncGroup {
            group: group.group.clone(),
            member_id: self.member.id.clone(),
            instance_id: group.instance.clone(),
            generation: self.member.generation,
            assignments: assignments
                .iter()
                .map(|(member, bytes)| (member.clone(), bytes.to_vec()))
                .collect(),
        };
        let limit = Duration::from_millis(u64::from(group.rebalance_ms)) + PARKED_SLACK;
        let answered = self
            .call(limit, 5, op, request, |r| {
                let answer = Answer::Synced {
                    error_code: r.error_code,
                    assignment: r.assignment.to_vec(),
                };
                (answer, vec![r.error_code])
            })
            .await;
        let Some((response, _)) = answered else {
            sleep(Duration::from_millis(BACKOFF_MS)).await;
            return;
        };
        if response.error_code == NONE {
            self.apply(group, &response.assignment).await;
            if group.stale_commits {
                self.commit_in_flight(group, self.member.left).await;
            }
        } else {
            self.react(response.error_code).await;
        }
    }

    /// Takes the assignment of a generation: gives up and commits what it lost, owns what it was
    /// given, and joins again at once if it lost something, as the second round of a cooperative
    /// rebalance does.
    async fn apply(&mut self, group: &Membership, bytes: &Bytes) {
        let assigned = read_assignment(bytes).unwrap_or_else(|| {
            self.recorder.bump("member.unreadable_assignments");
            BTreeSet::new()
        });
        let lost: Vec<Part> = self.member.owned.difference(&assigned).cloned().collect();
        let mut lost_at = Vec::new();
        for part in &lost {
            lost_at.extend(self.positions.get(part).map(|at| (part.clone(), *at)));
        }
        self.commit(group, self.member.generation, lost_at, false)
            .await;
        for part in &lost {
            self.member.owned.remove(part);
            self.member.unpositioned.remove(part);
            self.member.committed.remove(part);
            self.positions.remove(part);
        }
        let added: Vec<Part> = assigned.difference(&self.member.owned).cloned().collect();
        for part in added {
            self.member.unpositioned.insert(part.clone());
            self.member.owned.insert(part);
        }
        self.member.rejoin = !lost.is_empty();
        if self.member.rejoin {
            self.recorder.bump("member.second_rounds");
        }
        self.member.beat_at = now_ms() + beat_every(group);
        self.member.commit_at = now_ms() + group.commit_every_ms;
    }

    /// The assignment of every member of the generation, as the leader makes it.
    fn assign(&self, group: &Membership, joined: &JoinGroupResponse) -> Vec<(String, Bytes)> {
        let mut members: Vec<(String, Vec<Part>)> = Vec::new();
        for member in joined.members.iter().flatten() {
            let read = MemberMetadata::try_from(member.metadata.clone()).ok();
            let owned = read.iter().flat_map(|m| {
                let owned = m.subscription.owned_partitions.iter().flatten();
                owned.flat_map(|o| o.partitions.iter().map(|p| (o.topic.clone(), *p)))
            });
            members.push((member.member_id.clone(), owned.collect()));
        }
        members.sort();
        let mut parts: Vec<Part> = Vec::new();
        for topic in &self.plan.topics {
            let count = self.known.topics.get(topic).map_or(0, |(_, count)| *count);
            parts.extend((0..count).map(|p| (topic.clone(), p)));
        }
        let by_member = match group.assignor {
            Assignor::Range => range(&members, &parts),
            Assignor::CooperativeSticky => sticky(&members, &parts),
        };
        members
            .iter()
            .map(|(id, _)| (id.clone(), write_assignment(by_member.get(id))))
            .collect()
    }

    /// What it does about the code of an answer.
    async fn react(&mut self, code: i16) {
        match code {
            NONE => {}
            REBALANCE_IN_PROGRESS => self.member.rejoin = true,
            ILLEGAL_GENERATION => self.lose_generation(false),
            UNKNOWN_MEMBER_ID => self.lose_generation(true),
            NOT_COORDINATOR | COORDINATOR_NOT_AVAILABLE => {
                self.member.coordinator = None;
                sleep(Duration::from_millis(BACKOFF_MS)).await;
            }
            COORDINATOR_LOAD_IN_PROGRESS => sleep(Duration::from_millis(LOADING_PAUSE_MS)).await,
            FENCED_INSTANCE_ID => {
                self.recorder.bump("member.fenced");
                self.member.stopped = true;
            }
            _ => sleep(Duration::from_millis(BACKOFF_MS)).await,
        }
    }

    /// Gives up the generation, what it owns without committing it, and with `id` the member id,
    /// and joins again.
    fn lose_generation(&mut self, id: bool) {
        self.member.generation = -1;
        self.member.rejoin = true;
        self.member.owned.clear();
        self.member.unpositioned.clear();
        self.member.committed.clear();
        self.positions.clear();
        if id {
            self.member.id.clear();
        }
    }

    /// Sends a request, notes it and its answer as events, and counts the codes `note` returns. A
    /// request with no answer leaves the member not knowing its coordinator.
    async fn call<Q: Request>(
        &mut self,
        limit: Duration,
        version: i16,
        op: Op,
        request: Q,
        note: impl FnOnce(&Q::Response) -> (Answer, Vec<i16>),
    ) -> Option<(Q::Response, Vec<i16>)> {
        let event = self.begin(op);
        match self.send_within(limit, version, request).await {
            Ok(response) => {
                let (answer, codes) = note(&response);
                self.end(event, answer);
                for code in codes.iter().filter(|c| **c != NONE) {
                    self.recorder.bump(seen(*code));
                }
                Some((response, codes))
            }
            Err(why) => {
                self.end(event, Answer::None(why));
                self.member.coordinator = None;
                None
            }
        }
    }
}

/// How often a member heartbeats: a third of its session.
fn beat_every(group: &Membership) -> u64 {
    u64::from(group.session_ms) / 3
}

fn protocol_name(assignor: Assignor) -> &'static str {
    match assignor {
        Assignor::Range => "range",
        Assignor::CooperativeSticky => "cooperative-sticky",
    }
}

/// The counter of an error code a member saw.
fn seen(code: i16) -> &'static str {
    let found = SEEN.iter().find(|(known, _)| *known == code);
    found.map_or("member.saw.other_code", |(_, name)| *name)
}

/// The partitions an assignment holds, or `None` when it cannot be read.
fn read_assignment(bytes: &Bytes) -> Option<BTreeSet<Part>> {
    let read = MemberAssignment::try_from(bytes.clone()).ok()?;
    let assigned = read.assignment.assigned_partitions.into_iter();
    Some(
        assigned
            .flat_map(|o| o.partitions.into_iter().map(move |p| (o.topic.clone(), p)))
            .collect(),
    )
}

fn write_assignment(parts: Option<&Vec<Part>>) -> Bytes {
    let mut by_topic: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
    for (topic, partition) in parts.into_iter().flatten() {
        by_topic.entry(topic).or_default().push(*partition);
    }
    let assigned: Vec<Owned> = by_topic
        .into_iter()
        .map(|(topic, partitions)| Owned::from((topic, partitions)))
        .collect();
    let assignment = ConsumerProtocolAssignment {
        assigned_partitions: assigned,
        user_data: None,
    };
    let message = MemberAssignment::default().assignment(assignment);
    Bytes::try_from(&message).unwrap_or_default()
}

/// The range assignor: each topic's partitions in order, each member of the group a run of them,
/// the first members one more when they do not divide evenly. `members` are sorted by id.
fn range(members: &[(String, Vec<Part>)], parts: &[Part]) -> BTreeMap<String, Vec<Part>> {
    let mut given: BTreeMap<String, Vec<Part>> = BTreeMap::new();
    if members.is_empty() {
        return given;
    }
    let topics: BTreeSet<&String> = parts.iter().map(|(topic, _)| topic).collect();
    for topic in topics {
        let of_topic: Vec<&Part> = parts.iter().filter(|(t, _)| t == topic).collect();
        let (each, extra) = (
            of_topic.len() / members.len(),
            of_topic.len() % members.len(),
        );
        let mut next = of_topic.into_iter();
        for (i, (id, _)) in members.iter().enumerate() {
            let take = each + usize::from(i < extra);
            given
                .entry(id.clone())
                .or_default()
                .extend(next.by_ref().take(take).cloned());
        }
    }
    given
}

/// The cooperative sticky assignor, in the two rounds the Java client makes: a member keeps what
/// it owns up to its share, the partitions nobody owns go to those with room, and a partition that
/// would move from the member that still lists it is given to no one this round. `members` are
/// sorted by id.
fn sticky(members: &[(String, Vec<Part>)], parts: &[Part]) -> BTreeMap<String, Vec<Part>> {
    if members.is_empty() {
        return BTreeMap::new();
    }
    let mut claims: BTreeMap<&Part, Vec<&String>> = BTreeMap::new();
    for (id, owned) in members {
        for part in owned.iter().filter(|p| parts.contains(p)) {
            claims.entry(part).or_default().push(id);
        }
    }
    let owner = |part: &Part| match claims.get(part).map(Vec::as_slice) {
        Some([only]) => Some((*only).clone()),
        _ => None,
    };
    let (each, extra) = (parts.len() / members.len(), parts.len() % members.len());
    let mut by_load: Vec<&(String, Vec<Part>)> = members.iter().collect();
    by_load.sort_by_key(|(id, _)| {
        let held = parts.iter().filter(|p| owner(p).as_ref() == Some(id));
        (std::cmp::Reverse(held.count()), id.clone())
    });
    let mut share: BTreeMap<&String, usize> = BTreeMap::new();
    for (i, (id, _)) in by_load.iter().enumerate() {
        share.insert(id, each + usize::from(i < extra));
    }
    let mut target: BTreeMap<String, Vec<Part>> = BTreeMap::new();
    let mut taken: BTreeSet<&Part> = BTreeSet::new();
    for (id, _) in &by_load {
        let keeps = parts.iter().filter(|p| owner(p).as_ref() == Some(id));
        for part in keeps.take(share[id]) {
            target.entry(id.clone()).or_default().push(part.clone());
            taken.insert(part);
        }
    }
    for part in parts.iter().filter(|p| !taken.contains(p)) {
        let room = members
            .iter()
            .find(|(id, _)| target.get(id).map_or(0, Vec::len) < share[id]);
        if let Some((id, _)) = room {
            target.entry(id.clone()).or_default().push(part.clone());
        }
    }
    let moves = |id: &String, part: &Part| owner(part).is_some_and(|o| &o != id);
    for (id, given) in &mut target {
        given.retain(|part| !moves(id, part));
    }
    target
}
