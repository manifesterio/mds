//! What each timer does when it fires.
use super::{Group, Phase, Timer};
use crate::ids::MemberId;

impl Group {
    pub(super) fn fired(&mut self, timer: Timer) {
        match timer {
            Timer::InitialJoin => self.initial_join_fired(),
            Timer::Join => {
                if matches!(self.phase, Phase::Preparing { delay: None, .. }) {
                    self.finish_join();
                }
            }
            Timer::Sync => self.sync_fired(),
            Timer::Session(id) => {
                let silent = self
                    .members
                    .get(&id)
                    .is_some_and(|m| m.joining.is_none() && m.syncing.is_none());
                self.remove_silent(silent, &id);
            }
            Timer::NewMember(id) => {
                let silent = self.members.get(&id).is_some_and(|m| m.new);
                self.remove_silent(silent, &id);
            }
            Timer::Pending(id) => {
                self.pending.remove(&id);
                self.check_join();
            }
            Timer::Write(id) => self.write_timed_out(id),
        }
    }

    fn remove_silent(&mut self, silent: bool, id: &MemberId) {
        if silent {
            self.remove_member(id);
            self.after_removal();
        }
    }

    /// Members that never sent their SyncGroup are removed and the group rebalances.
    fn sync_fired(&mut self) {
        let (Phase::Completing { unsynced, .. } | Phase::Stable { unsynced, .. }) = &self.phase
        else {
            return;
        };
        let silent: Vec<MemberId> = unsynced.iter().cloned().collect();
        for id in &silent {
            self.remove_member(id);
        }
        if !silent.is_empty() {
            self.after_removal();
        }
    }
}
