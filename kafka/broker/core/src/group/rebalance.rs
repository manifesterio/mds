//! The join phase: how a rebalance starts, when it ends, and the generation it makes.
use super::{
    Answer, Asker, Chosen, ErrorCode, Group, GroupRecord, InitialDelay, Joined, JoinedMember,
    Phase, Timer, Waiting, Write,
};
use crate::ids::MemberId;
use std::collections::BTreeSet;

impl Group {
    /// Starts a rebalance of an Empty, Stable or Completing group; a Preparing one goes on. Syncs that wait are answered to
    /// rejoin, and an Empty group waits for more members first.
    pub(super) fn begin_rebalance(&mut self) {
        if matches!(self.phase, Phase::Preparing { .. }) {
            return;
        }
        self.stop(Timer::Sync);
        if matches!(self.phase, Phase::Completing { .. }) {
            self.answer_syncs(ErrorCode::RebalanceInProgress);
        }
        let kept = match &self.phase {
            Phase::Stable { chosen, .. } | Phase::Completing { chosen, .. } => {
                Some(chosen.leader.clone())
            }
            _ => None,
        };
        let leader = kept
            .filter(|leader| self.members.contains_key(leader))
            .or_else(|| self.members.keys().next().cloned());
        let initial = self.config.initial_rebalance_delay_ms;
        let first_wait = matches!(self.phase, Phase::Empty).then(|| InitialDelay {
            remaining_ms: self.rebalance_timeout().saturating_sub(initial),
            member_joined: false,
        });
        let first = first_wait.is_some();
        self.phase = Phase::Preparing {
            delay: first_wait,
            leader,
        };
        if first {
            self.start(Timer::InitialJoin, initial);
        }
    }

    /// Answers every waiting SyncGroup with the error and starts the session of its member, which
    /// waits for nothing now.
    pub(super) fn answer_syncs(&mut self, error: ErrorCode) {
        let waiting: Vec<(MemberId, Asker)> = self
            .members
            .iter_mut()
            .filter_map(|(id, m)| Some((id.clone(), m.syncing.take()?)))
            .collect();
        for (id, asker) in waiting {
            self.start_session(&id);
            self.answer(asker, Answer::Sync(Err(error)));
        }
    }

    /// After a member was removed: a Stable or Completing group rebalances, a Preparing one may be
    /// able to end its join phase.
    pub(super) fn after_removal(&mut self) {
        if matches!(self.phase, Phase::Stable { .. } | Phase::Completing { .. }) {
            self.begin_rebalance();
        }
        self.check_join();
    }

    /// Ends the join phase if every member has rejoined and none is pending; otherwise makes sure
    /// the join timer runs.
    pub(super) fn check_join(&mut self) {
        if !matches!(self.phase, Phase::Preparing { delay: None, .. }) {
            return;
        }
        if self.pending.is_empty() && self.members.values().all(|m| m.joining.is_some()) {
            self.finish_join();
        } else if !self.timers.contains(&Timer::Join) {
            self.start(Timer::Join, self.rebalance_timeout());
        }
    }

    /// The wait before a first generation ended: wait again for members that joined meanwhile,
    /// within the rebalance timeout.
    pub(super) fn initial_join_fired(&mut self) {
        let Phase::Preparing {
            delay: Some(delay), ..
        } = &mut self.phase
        else {
            return;
        };
        if delay.member_joined && delay.remaining_ms > 0 {
            let wait = delay
                .remaining_ms
                .min(self.config.initial_rebalance_delay_ms);
            delay.remaining_ms -= wait;
            delay.member_joined = false;
            self.start(Timer::InitialJoin, wait);
        } else {
            self.finish_join();
        }
    }

    /// Ends the join phase: members that did not rejoin go, and the rest get a generation. A group
    /// left with no member is written as Empty. If only static members remain and none rejoined,
    /// the wait starts again.
    pub(super) fn finish_join(&mut self) {
        self.stop(Timer::InitialJoin);
        self.stop(Timer::Join);
        let gone: Vec<MemberId> = self
            .members
            .iter()
            .filter(|(_, m)| m.joining.is_none() && m.instance_id.is_none())
            .map(|(id, _)| id.clone())
            .collect();
        for id in &gone {
            self.remove_member(id);
        }
        if self.members.is_empty() {
            return self.make_empty();
        }
        let Some(leader) = self.rejoined_leader() else {
            if let Phase::Preparing { delay, .. } = &mut self.phase {
                *delay = None;
            }
            return self.start(Timer::Join, self.rebalance_timeout());
        };
        self.make_generation(leader);
    }

    /// The leader of the next generation: the one it had if it rejoined, else the lowest member id
    /// that did.
    fn rejoined_leader(&self) -> Option<MemberId> {
        let kept = match &self.phase {
            Phase::Preparing { leader, .. } => leader.clone(),
            _ => None,
        };
        let rejoined = |id: &MemberId| self.members.get(id).is_some_and(|m| m.joining.is_some());
        kept.filter(rejoined)
            .or_else(|| self.members.keys().find(|id| rejoined(id)).cloned())
    }

    fn make_empty(&mut self) {
        self.generation += 1;
        self.state_ms = self.now;
        self.subscribed = None;
        self.phase = Phase::Empty;
        self.write_empty();
    }

    /// Asks for the write of the record of the Empty group.
    pub(super) fn write_empty(&mut self) {
        let record = GroupRecord {
            stable: false,
            generation: self.generation,
            protocol_type: self.protocol_type.clone(),
            protocol: String::new(),
            leader: String::new(),
            state_ms: self.state_ms,
        };
        self.ask_write(Write::Empty { record }, Waiting::Empty);
    }

    /// Makes the next generation and answers every parked JoinGroup.
    fn make_generation(&mut self, leader: MemberId) {
        let chosen = Chosen {
            protocol: self.select_protocol(),
            leader,
        };
        self.generation += 1;
        self.state_ms = self.now;
        self.subscribed = self.subscriptions(&chosen.protocol);
        let ids: Vec<MemberId> = self.members.keys().cloned().collect();
        self.phase = Phase::Completing {
            chosen: chosen.clone(),
            unsynced: ids.iter().cloned().collect::<BTreeSet<_>>(),
            write: None,
        };
        self.start(Timer::Sync, self.rebalance_timeout());
        for id in &ids {
            self.stop(Timer::NewMember(id.clone()));
            let Some(member) = self.members.get_mut(id) else {
                continue;
            };
            member.new = false;
            let parked = member.joining.take();
            self.start_session(id);
            if let Some((asker, _)) = parked {
                let joined = self.joined(id, &chosen);
                self.answer(asker, Answer::Join(Ok(joined)));
            }
        }
    }

    /// What a member is told of the generation: the whole member list if it leads.
    pub(super) fn joined(&self, id: &MemberId, chosen: &Chosen) -> Joined {
        let members = if chosen.leader == *id {
            self.members
                .iter()
                .map(|(member_id, member)| JoinedMember {
                    id: member_id.clone(),
                    instance_id: member.instance_id.clone(),
                    metadata: member
                        .metadata_for(&chosen.protocol)
                        .cloned()
                        .unwrap_or_default(),
                })
                .collect()
        } else {
            Vec::new()
        };
        Joined {
            generation: self.generation,
            protocol_type: self.protocol_type.clone(),
            protocol: chosen.protocol.clone(),
            leader: chosen.leader.clone(),
            member_id: id.clone(),
            members,
            skip_assignment: false,
        }
    }
}
