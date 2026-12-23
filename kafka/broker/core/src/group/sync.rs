//! SyncGroup: the leader's assignments, the write that makes a generation stable, and what the
//! members are answered when it lands or fails.
use super::{
    Answer, Asker, Chosen, ErrorCode, Group, Phase, Sync, Synced, Timer, Waiting, Write, WriteId,
};
use crate::ids::MemberId;
use bytes::Bytes;

impl Group {
    pub(super) fn sync(&mut self, asker: Asker, sync: Sync) {
        let refusal = match &self.phase {
            Phase::Absent | Phase::Empty => Some(ErrorCode::UnknownMemberId),
            Phase::Dead => Some(ErrorCode::CoordinatorNotAvailable),
            Phase::Preparing { .. } | Phase::Completing { .. } | Phase::Stable { .. } => {
                self.sync_refusal(&sync)
            }
        };
        if let Some(error) = refusal {
            return self.answer(asker, Answer::Sync(Err(error)));
        }
        let id = sync.caller.member_id;
        match &self.phase {
            Phase::Stable { chosen, .. } => {
                let chosen = chosen.clone();
                self.synced(&id);
                self.start_session(&id);
                let assignment = self.members.get(&id).map(|m| m.assignment.clone());
                let synced = Synced {
                    assignment: assignment.unwrap_or_default(),
                    protocol_type: self.protocol_type.clone(),
                    protocol: chosen.protocol,
                };
                self.answer(asker, Answer::Sync(Ok(synced)));
            }
            Phase::Completing { chosen, write, .. } => {
                let chosen = chosen.clone();
                let leads_unwritten = chosen.leader == id && write.is_none();
                self.park_sync(asker, &id);
                self.synced(&id);
                if leads_unwritten {
                    self.write_generation(sync.assignments, &chosen);
                }
            }
            _ => self.answer(asker, Answer::Sync(Err(ErrorCode::RebalanceInProgress))),
        }
    }

    /// The error a SyncGroup is refused with before the state decides, if any.
    fn sync_refusal(&self, sync: &Sync) -> Option<ErrorCode> {
        let caller = &sync.caller;
        let known = self.check_member(Some(&caller.member_id), caller.instance_id.as_ref());
        if let Err(error) = known {
            return Some(error);
        }
        if caller.generation != self.generation {
            return Some(ErrorCode::IllegalGeneration);
        }
        let protocol = match &self.phase {
            Phase::Completing { chosen, .. } | Phase::Stable { chosen, .. } => {
                Some(chosen.protocol.as_str())
            }
            _ => None,
        };
        let wrong_type = sync
            .protocol_type
            .as_ref()
            .is_some_and(|t| *t != self.protocol_type);
        let wrong_protocol = sync
            .protocol
            .as_deref()
            .is_some_and(|p| protocol.is_some_and(|chosen| chosen != p));
        (wrong_type || wrong_protocol).then_some(ErrorCode::InconsistentGroupProtocol)
    }

    /// Notes that the member has sent its SyncGroup; the wait for syncs ends with the last one.
    pub(super) fn synced(&mut self, id: &MemberId) {
        let (Phase::Completing { unsynced, .. } | Phase::Stable { unsynced, .. }) = &mut self.phase
        else {
            return;
        };
        if unsynced.remove(id) && unsynced.is_empty() {
            self.stop(Timer::Sync);
        }
    }

    /// Waits with the member's SyncGroup. One it was already waiting with is answered first.
    fn park_sync(&mut self, asker: Asker, id: &MemberId) {
        let earlier = self
            .members
            .get_mut(id)
            .and_then(|m| m.syncing.replace(asker));
        if let Some(earlier) = earlier {
            self.answer(earlier, Answer::Sync(Err(ErrorCode::RebalanceInProgress)));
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

    /// The leader's assignments are in: every member gets its own, or none, and the generation is
    /// written.
    fn write_generation(&mut self, assignments: Vec<(MemberId, Bytes)>, chosen: &Chosen) {
        for member in self.members.values_mut() {
            member.assignment = Bytes::new();
        }
        for (id, assignment) in assignments {
            if let Some(member) = self.members.get_mut(&id) {
                member.assignment = assignment;
            }
        }
        let record = self.stable_record(chosen);
        let members = self
            .members
            .iter()
            .map(|(id, member)| Self::member_record(id, member, Some(&chosen.protocol)))
            .collect();
        let id = self.ask_write(Write::Generation { record, members }, Waiting::Generation);
        if let Phase::Completing { write, .. } = &mut self.phase {
            *write = Some(id);
        }
    }

    /// Whether the group is Completing and waits for this write of its generation.
    fn awaits(&self, id: WriteId) -> bool {
        matches!(&self.phase, Phase::Completing { write: Some(w), .. } if *w == id)
    }

    /// The generation is stored: the group is Stable and every waiting SyncGroup gets its
    /// assignment. If the group has moved on, nothing happens.
    pub(super) fn generation_committed(&mut self, id: WriteId) {
        if !self.awaits(id) {
            return;
        }
        if let Phase::Completing {
            chosen, unsynced, ..
        } = std::mem::replace(&mut self.phase, Phase::Empty)
        {
            self.phase = Phase::Stable {
                chosen: chosen.clone(),
                unsynced,
            };
            let ids: Vec<MemberId> = self.members.keys().cloned().collect();
            for member_id in &ids {
                let Some(member) = self.members.get_mut(member_id) else {
                    continue;
                };
                let Some(asker) = member.syncing.take() else {
                    continue;
                };
                let assignment = member.assignment.clone();
                self.start_session(member_id);
                let synced = Synced {
                    assignment,
                    protocol_type: self.protocol_type.clone(),
                    protocol: chosen.protocol.clone(),
                };
                self.answer(asker, Answer::Sync(Ok(synced)));
            }
        }
    }

    /// The generation could not be stored: the waiting SyncGroups get the error and a new
    /// rebalance starts.
    pub(super) fn generation_failed(&mut self, id: WriteId, error: ErrorCode) {
        if !self.awaits(id) {
            return;
        }
        self.answer_syncs(error);
        self.begin_rebalance();
        self.check_join();
    }

    /// The generation write got no answer in time: the waiting SyncGroups are told to rejoin and
    /// the write goes on.
    pub(super) fn generation_timed_out(&mut self, id: WriteId) {
        if self.awaits(id) {
            self.answer_syncs(ErrorCode::RebalanceInProgress);
        }
    }
}
