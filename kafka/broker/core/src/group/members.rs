//! The members of a group: who they are, who may speak as whom, the protocol and subscriptions
//! they agree on, and how the group is shown.
use super::{
    Answer, Asker, Chosen, Described, Group, GroupRecord, Join, Member, MemberRecord,
    NEW_MEMBER_TIMEOUT_MS, Phase, State, Timer,
};
use crate::ids::{InstanceId, MemberId};
use bytes::Bytes;
use mds_kafka_protocol::ErrorCode;
use mds_kafka_protocol::consumer::{CONSUMER, MemberMetadata};
use std::collections::{BTreeMap, BTreeSet};

impl Member {
    /// The member's metadata for `protocol`, if it offers that protocol.
    pub(super) fn metadata_for(&self, protocol: &str) -> Option<&Bytes> {
        let offered = self.protocols.iter().find(|p| p.name == protocol);
        offered.map(|p| &p.metadata)
    }
}

/// Milliseconds as a timer length: a negative number is no time.
pub(super) fn millis(ms: i32) -> u64 {
    u64::try_from(ms).unwrap_or(0)
}

impl Group {
    /// The member that sent this instance id.
    pub(super) fn mapped(&self, instance: &InstanceId) -> Option<&MemberId> {
        let found = self
            .members
            .iter()
            .find(|(_, member)| member.instance_id.as_ref() == Some(instance));
        found.map(|(id, _)| id)
    }

    /// Whether the member that says it is `member` (with `instance` if static) is in the group, and
    /// the error to answer if it is not.
    pub(super) fn check_member(
        &self,
        member: Option<&MemberId>,
        instance: Option<&InstanceId>,
    ) -> Result<(), ErrorCode> {
        match instance {
            Some(instance) => match self.mapped(instance) {
                Some(mapped) if Some(mapped) == member => Ok(()),
                Some(_) => Err(ErrorCode::FencedInstanceId),
                None => Err(ErrorCode::UnknownMemberId),
            },
            None if member.is_some_and(|id| self.members.contains_key(id)) => Ok(()),
            None => Err(ErrorCode::UnknownMemberId),
        }
    }

    /// Adds a member that has just joined; its JoinGroup waits for the join phase to end.
    pub(super) fn add_member(&mut self, asker: Asker, id: MemberId, join: Join) {
        if self.members.is_empty() {
            self.protocol_type = join.protocol_type;
        }
        if let Phase::Preparing { delay, leader } = &mut self.phase {
            leader.get_or_insert_with(|| id.clone());
            if let Some(delay) = delay {
                delay.member_joined |= self.generation == 0;
            }
        }
        let member = Member {
            instance_id: join.instance_id,
            client_id: join.client_id,
            host: join.host,
            session_ms: join.session_ms,
            rebalance_ms: join.rebalance_ms,
            protocols: join.protocols,
            assignment: Bytes::new(),
            joining: Some((asker, join.version)),
            syncing: None,
            new: true,
        };
        self.members.insert(id.clone(), member);
        self.start(Timer::NewMember(id), NEW_MEMBER_TIMEOUT_MS);
        if matches!(
            self.phase,
            Phase::Empty | Phase::Stable { .. } | Phase::Completing { .. }
        ) {
            self.begin_rebalance();
        }
    }

    /// Removes a member and answers its waiting requests as unknown. The caller decides what the
    /// group does next.
    pub(super) fn remove_member(&mut self, id: &MemberId) {
        let Some(mut member) = self.members.remove(id) else {
            return;
        };
        self.stop(Timer::Session(id.clone()));
        self.stop(Timer::NewMember(id.clone()));
        if let Some((asker, _)) = member.joining.take() {
            self.refuse(asker, ErrorCode::UnknownMemberId, id.0.clone());
        }
        if let Some(asker) = member.syncing.take() {
            self.answer(asker, Answer::Sync(Err(ErrorCode::UnknownMemberId)));
        }
        let lowest = self.members.keys().next().cloned();
        match &mut self.phase {
            Phase::Preparing { leader, .. } if leader.as_ref() == Some(id) => *leader = lowest,
            Phase::Completing {
                chosen, unsynced, ..
            }
            | Phase::Stable { chosen, unsynced } => {
                unsynced.remove(id);
                if chosen.leader == *id {
                    chosen.leader = lowest.unwrap_or_else(|| id.clone());
                }
            }
            _ => {}
        }
    }

    /// Gives the member that has `from` the id `to`, wherever the group refers to it. Whether it was
    /// the leader.
    pub(super) fn rename(&mut self, from: &MemberId, to: &MemberId) -> bool {
        match &mut self.phase {
            Phase::Preparing { leader, .. } => {
                let was_leader = leader.as_ref() == Some(from);
                if was_leader {
                    *leader = Some(to.clone());
                }
                was_leader
            }
            Phase::Completing {
                chosen, unsynced, ..
            }
            | Phase::Stable { chosen, unsynced } => {
                if unsynced.remove(from) {
                    unsynced.insert(to.clone());
                }
                let was_leader = chosen.leader == *from;
                if was_leader {
                    chosen.leader = to.clone();
                }
                was_leader
            }
            _ => false,
        }
    }

    /// The longest rebalance timeout among the members.
    pub(super) fn rebalance_timeout(&self) -> u64 {
        let longest = self.members.values().map(|m| millis(m.rebalance_ms)).max();
        longest.unwrap_or(0)
    }

    /// The protocol names every member offers.
    fn common_protocols(&self) -> BTreeSet<&str> {
        let mut offers = self.members.values().map(|m| {
            m.protocols
                .iter()
                .map(|p| p.name.as_str())
                .collect::<BTreeSet<_>>()
        });
        let Some(first) = offers.next() else {
            return BTreeSet::new();
        };
        offers.fold(first, |common, offered| {
            common.intersection(&offered).copied().collect()
        })
    }

    /// Whether `join` offers a protocol type and protocols this group can take.
    pub(super) fn supports(&self, join: &Join) -> bool {
        if join.protocols.is_empty() {
            return false;
        }
        if matches!(self.phase, Phase::Empty) {
            return !join.protocol_type.is_empty();
        }
        let common = self.common_protocols();
        join.protocol_type == self.protocol_type
            && (self.members.is_empty()
                || join
                    .protocols
                    .iter()
                    .any(|p| common.contains(p.name.as_str())))
    }

    /// The protocol the members vote for: each votes for its first offer that all support; most
    /// votes win, and the lowest name among equals.
    pub(super) fn select_protocol(&self) -> String {
        let common = self.common_protocols();
        let mut votes: BTreeMap<&str, usize> = BTreeMap::new();
        for member in self.members.values() {
            if let Some(vote) = member
                .protocols
                .iter()
                .find(|p| common.contains(p.name.as_str()))
            {
                *votes.entry(vote.name.as_str()).or_default() += 1;
            }
        }
        let winner = votes
            .into_iter()
            .max_by(|(a, a_votes), (b, b_votes)| a_votes.cmp(b_votes).then(b.cmp(a)));
        winner.map(|(name, _)| name.to_owned()).unwrap_or_default()
    }

    /// The topics the members subscribe to under `protocol`, when the group speaks the consumer
    /// protocol and every subscription can be read.
    pub(super) fn subscriptions(&self, protocol: &str) -> Option<BTreeSet<String>> {
        if self.protocol_type != CONSUMER || self.members.is_empty() {
            return None;
        }
        let mut topics = BTreeSet::new();
        for member in self.members.values() {
            let metadata = member.metadata_for(protocol)?;
            let read = MemberMetadata::try_from(metadata.clone()).ok()?;
            topics.extend(read.subscription.topics);
        }
        Some(topics)
    }

    /// The record of a Stable group of the generation the members were last told.
    pub(super) fn stable_record(&self, chosen: &Chosen) -> GroupRecord {
        GroupRecord {
            stable: true,
            generation: self.generation,
            protocol_type: self.protocol_type.clone(),
            protocol: chosen.protocol.clone(),
            leader: chosen.leader.0.clone(),
            state_ms: self.state_ms,
        }
    }

    /// A member as stored or shown: with its subscription and assignment for `protocol`, or without
    /// them when there is none.
    pub(super) fn member_record(
        id: &MemberId,
        member: &Member,
        protocol: Option<&str>,
    ) -> MemberRecord {
        let (subscription, assignment) = match protocol {
            Some(protocol) => (
                member.metadata_for(protocol).cloned().unwrap_or_default(),
                member.assignment.clone(),
            ),
            None => (Bytes::new(), Bytes::new()),
        };
        MemberRecord {
            id: id.clone(),
            instance_id: member.instance_id.clone(),
            client_id: member.client_id.clone(),
            host: member.host.clone(),
            session_ms: member.session_ms,
            rebalance_ms: member.rebalance_ms,
            subscription,
            assignment,
        }
    }

    /// The state of the group by Kafka's names.
    pub fn state(&self) -> State {
        match self.phase {
            Phase::Absent | Phase::Dead => State::Dead,
            Phase::Empty => State::Empty,
            Phase::Preparing { .. } => State::PreparingRebalance,
            Phase::Completing { .. } => State::CompletingRebalance,
            Phase::Stable { .. } => State::Stable,
        }
    }

    /// The group as DescribeGroups and ListGroups show it.
    pub fn describe(&self) -> Described {
        let state = self.state();
        let protocol = match &self.phase {
            Phase::Stable { chosen, .. } => Some(chosen.protocol.as_str()),
            _ => None,
        };
        Described {
            state,
            protocol_type: self.protocol_type.clone(),
            protocol: protocol.unwrap_or_default().to_owned(),
            members: self
                .members
                .iter()
                .map(|(id, member)| Self::member_record(id, member, protocol))
                .collect(),
        }
    }
}
