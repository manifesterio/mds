//! The timers and answers a group's actions are made of, and what each timer does when it fires.
use super::members::millis;
use super::{Action, Answer, Asker, Group, Phase, Refused, Timer};
use crate::ids::MemberId;
use mds_kafka_protocol::ErrorCode;

impl Group {
    /// Starts a timer, or starts it again if it runs.
    pub(super) fn start(&mut self, timer: Timer, ms: u64) {
        self.timers.insert(timer.clone());
        self.actions.push(Action::Start(timer, ms));
    }

    /// Stops a timer if it runs.
    pub(super) fn stop(&mut self, timer: Timer) {
        if self.timers.remove(&timer) {
            self.actions.push(Action::Stop(timer));
        }
    }

    pub(super) fn answer(&mut self, asker: Asker, answer: Answer) {
        self.actions.push(Action::Answer(asker, answer));
    }

    /// Answers a JoinGroup with an error and the member id it sent.
    pub(super) fn refuse(&mut self, asker: Asker, error: ErrorCode, member_id: String) {
        self.answer(asker, Answer::Join(Err(Refused { error, member_id })));
    }

    /// Starts the member's session for its full length.
    pub(super) fn start_session(&mut self, id: &MemberId) {
        let ms = self.members.get(id).map_or(0, |m| millis(m.session_ms));
        self.start(Timer::Session(id.clone()), ms);
    }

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
