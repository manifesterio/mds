//! JoinGroup: the checks, and what each kind of join does.
use super::actions::millis;
use super::{Answer, Asker, Group, Join, Member, NEW_MEMBER_TIMEOUT_MS, Phase, Timer};
use crate::ids::MemberId;
use bytes::Bytes;
use mds_kafka_protocol::ErrorCode;

impl Group {
    pub(super) fn join(&mut self, asker: Asker, join: Join) {
        let sent = join
            .member_id
            .as_ref()
            .map_or_else(String::new, |m| m.0.clone());
        if !(self.config.min_session_ms..=self.config.max_session_ms).contains(&join.session_ms) {
            return self.refuse(asker, ErrorCode::InvalidSessionTimeout, sent);
        }
        if matches!(self.phase, Phase::Absent) {
            if join.member_id.is_some() {
                return self.refuse(asker, ErrorCode::UnknownMemberId, sent);
            }
            self.phase = Phase::Empty;
        }
        if matches!(self.phase, Phase::Dead) {
            return self.refuse(asker, ErrorCode::CoordinatorNotAvailable, sent);
        }
        if !self.accepts(&join) {
            if let Some(id) = &join.member_id {
                self.remove_member(id);
            }
            return self.refuse(asker, ErrorCode::GroupMaxSizeReached, String::new());
        }
        if !self.supports(&join) {
            return self.refuse(asker, ErrorCode::InconsistentGroupProtocol, sent);
        }
        match join.member_id.clone() {
            None => self.join_without_id(asker, join),
            Some(id) => self.join_with_id(asker, id, join),
        }
        self.check_join();
    }

    /// Whether the group has room for this join.
    fn accepts(&self, join: &Join) -> bool {
        let known = join.member_id.as_ref().and_then(|id| self.members.get(id));
        match self.phase {
            Phase::Preparing { .. } => {
                let parked = self
                    .members
                    .values()
                    .filter(|m| m.joining.is_some())
                    .count();
                known.is_some_and(|m| m.joining.is_some()) || parked < self.config.max_size
            }
            Phase::Completing { .. } | Phase::Stable { .. } => {
                known.is_some() || self.members.len() < self.config.max_size
            }
            _ => true,
        }
    }

    fn join_without_id(&mut self, asker: Asker, join: Join) {
        if let Some(instance) = &join.instance_id {
            if let Some(old) = self.mapped(instance).cloned() {
                return self.replace_static(asker, old, join);
            }
        } else if join.version >= 4 {
            let id = join.fresh_id;
            self.pending.insert(id.clone());
            self.start(Timer::Pending(id.clone()), millis(join.session_ms));
            return self.refuse(asker, ErrorCode::MemberIdRequired, id.0);
        }
        let id = join.fresh_id.clone();
        self.add_member(asker, id, join);
    }

    fn join_with_id(&mut self, asker: Asker, id: MemberId, join: Join) {
        if self.pending.remove(&id) {
            self.stop(Timer::Pending(id.clone()));
            return self.add_member(asker, id, join);
        }
        if let Err(error) = self.check_member(Some(&id), join.instance_id.as_ref()) {
            return self.refuse(asker, error, id.0);
        }
        let Some(member) = self.members.get(&id) else {
            return;
        };
        let unchanged = member.protocols == join.protocols;
        let answer_now = match &self.phase {
            Phase::Completing { .. } => unchanged,
            Phase::Stable { chosen, .. } => {
                unchanged && chosen.leader != id && member.joining.is_none()
            }
            _ => false,
        };
        if answer_now {
            return self.answer_now(asker, &id);
        }
        let member = self.members.get_mut(&id);
        if let Some(member) = member {
            member.session_ms = join.session_ms;
            member.rebalance_ms = join.rebalance_ms;
            member.protocols = join.protocols;
        }
        self.begin_rebalance();
        self.park_join(asker, &id, join.version);
    }

    /// Waits with the member's JoinGroup. A join it was already waiting with is answered first.
    pub(super) fn park_join(&mut self, asker: Asker, id: &MemberId, version: i16) {
        let earlier = self
            .members
            .get_mut(id)
            .and_then(|m| m.joining.replace((asker, version)));
        if let Some((earlier, _)) = earlier {
            self.refuse(earlier, ErrorCode::RebalanceInProgress, id.0.clone());
        }
    }

    /// Answers a member's JoinGroup with the generation the group has.
    fn answer_now(&mut self, asker: Asker, id: &MemberId) {
        if let Phase::Completing { chosen, .. } | Phase::Stable { chosen, .. } = &self.phase {
            let joined = self.joined(id, chosen);
            self.answer(asker, Answer::Join(Ok(joined)));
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
}
