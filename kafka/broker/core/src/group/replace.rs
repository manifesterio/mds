//! A static member that comes back under a new id takes the place of the one it replaces.
use super::actions::millis;
use super::{Answer, Asker, ErrorCode, Group, Join, Member, Phase, Timer, Waiting, Write};
use crate::ids::MemberId;

impl Group {
    /// Replaces the member `old` with the process that joined as `join.fresh_id`. A Stable group
    /// whose next protocol would not change only writes the new id; every other state rebalances
    /// or waits for the rebalance that is going on.
    pub(super) fn replace_static(&mut self, asker: Asker, old: MemberId, join: Join) {
        let new = join.fresh_id.clone();
        let Some(mut member) = self.members.remove(&old) else {
            return;
        };
        self.stop(Timer::Session(old.clone()));
        if let Some((parked, _)) = member.joining.take() {
            self.refuse(parked, ErrorCode::FencedInstanceId, old.0.clone());
        }
        if let Some(parked) = member.syncing.take() {
            self.answer(parked, Answer::Sync(Err(ErrorCode::FencedInstanceId)));
        }
        if member.new {
            self.stop(Timer::NewMember(old.clone()));
            self.start(Timer::NewMember(new.clone()), super::NEW_MEMBER_TIMEOUT_MS);
        }
        let previous = member.clone();
        member.session_ms = join.session_ms;
        member.rebalance_ms = join.rebalance_ms;
        member.protocols = join.protocols;
        member.joining = Some((asker, join.version));
        let was_leader = self.rename(&old, &new);
        self.members.insert(new.clone(), member);
        self.start(Timer::Session(new.clone()), millis(join.session_ms));
        let steady = match &self.phase {
            Phase::Stable { chosen, .. } => Some(chosen.clone()),
            _ => None,
        };
        match steady {
            Some(chosen) if self.select_protocol() == chosen.protocol => {
                let record = self.stable_record(&chosen);
                let Some(member) = self.members.get(&new) else {
                    return;
                };
                let new_record = Self::member_record(&new, member, Some(&chosen.protocol));
                // The table holds the member under `old`, or under an id that an earlier restart
                // replaced if that restart's write has not ended: the write deletes them all.
                let replaced = |id: &MemberId| {
                    self.writes.values().find_map(|waiting| match waiting {
                        Waiting::Replaced { old, new, .. } if new == id => Some(old.clone()),
                        _ => None,
                    })
                };
                let mut stored = vec![old.clone()];
                while let Some(earlier) = stored.last().and_then(replaced) {
                    stored.push(earlier);
                }
                let write = Write::Replaced {
                    record,
                    old: stored,
                    new: new_record,
                };
                let waiting = Waiting::Replaced {
                    old,
                    new,
                    previous,
                    was_leader,
                };
                self.ask_write(write, waiting);
            }
            _ => self.begin_rebalance(),
        }
    }

    /// The write of a replaced member landed: the replacing join gets the generation the group has.
    pub(super) fn replaced_committed(&mut self, old: MemberId, new: &MemberId, was_leader: bool) {
        let Phase::Stable { chosen, .. } = &self.phase else {
            return;
        };
        let chosen = chosen.clone();
        let parked = self.members.get_mut(new).and_then(|m| m.joining.take());
        let Some((asker, version)) = parked else {
            return;
        };
        // The session timer may have fired while the join waited, and done nothing.
        self.start_session(new);
        let mut joined = self.joined(new, &chosen);
        if version >= 9 {
            joined.skip_assignment = was_leader;
        } else {
            joined.members.clear();
            if was_leader {
                joined.leader = old;
            }
        }
        self.answer(asker, Answer::Join(Ok(joined)));
    }

    /// The write of a replaced member failed: the old member comes back, and the replacing join, if
    /// it still waits, is answered with the error.
    pub(super) fn replaced_failed(
        &mut self,
        old: MemberId,
        new: &MemberId,
        previous: Member,
        error: ErrorCode,
    ) {
        if !matches!(self.phase, Phase::Stable { .. }) {
            return;
        }
        if !self.members.contains_key(new) {
            // A later restart replaced `new` before this write ended. If its write fails too, the
            // member goes back to what the table still holds: the member before this write.
            let later = self.writes.values_mut().find_map(|waiting| match waiting {
                Waiting::Replaced {
                    old: replaced,
                    previous: before,
                    ..
                } if replaced == new => Some((replaced, before)),
                _ => None,
            });
            if let Some((replaced, before)) = later {
                (*replaced, *before) = (old, previous);
            }
            return;
        }
        let parked = self.members.remove(new).and_then(|m| m.joining);
        self.stop(Timer::Session(new.clone()));
        self.rename(new, &old);
        self.members.insert(old.clone(), previous);
        self.start_session(&old);
        if let Some((asker, _)) = parked {
            self.refuse(asker, error, String::new());
        }
    }
}
