//! What each outcome of a write does, and how a group lets go when this broker no longer owns it.
use super::{
    Action, Answer, ErrorCode, Group, Outcome, Phase, Stored, Timer, TopicPartition, Waiting,
    WriteId,
};
use crate::ids::MemberId;

impl Group {
    /// A write ended.
    pub(super) fn written(&mut self, id: WriteId, outcome: Outcome) {
        if outcome == Outcome::Fenced {
            return self.unown();
        }
        let Some(waiting) = self.writes.remove(&id) else {
            return;
        };
        self.stop(Timer::Write(id));
        let committed = outcome == Outcome::Committed;
        let of_record = matches!(
            waiting,
            Waiting::Generation | Waiting::Empty | Waiting::Replaced { .. }
        );
        self.stored = match (committed, of_record, self.stored) {
            (true, true, _) | (true, false, Stored::Nothing) => Stored::InStep,
            (false, true, Stored::InStep) => Stored::Behind,
            (_, _, stored) => stored,
        };
        let too_large = outcome == Outcome::TooLarge;
        let sync_error = if too_large {
            ErrorCode::UnknownServerError
        } else {
            ErrorCode::CoordinatorNotAvailable
        };
        match waiting {
            Waiting::Generation if committed => self.generation_committed(id),
            Waiting::Generation => self.generation_failed(id, sync_error),
            Waiting::Empty => {}
            Waiting::Replaced {
                old,
                new,
                previous,
                was_leader,
            } => {
                if committed {
                    self.replaced_committed(old, &new, was_leader);
                } else {
                    self.replaced_failed(old, &new, previous, sync_error);
                }
            }
            Waiting::Offsets {
                asker,
                mut results,
                written,
                partitions,
            } => {
                self.release(&partitions);
                let code = match outcome {
                    Outcome::Committed => ErrorCode::None,
                    Outcome::TooLarge => ErrorCode::InvalidCommitOffsetSize,
                    _ => ErrorCode::CoordinatorNotAvailable,
                };
                for index in written {
                    results[index] = code;
                }
                if let Some(asker) = asker {
                    self.answer(asker, Answer::Commit(results));
                }
            }
            Waiting::DeleteOffsets { asker, results } => {
                if let Some(asker) = asker {
                    let answer = if committed {
                        Ok(results)
                    } else {
                        Err(sync_error)
                    };
                    self.answer(asker, Answer::DeleteOffsets(answer));
                }
            }
            Waiting::DeleteGroup { asker } => {
                if committed {
                    self.phase = Phase::Absent;
                } else {
                    self.phase = Phase::Empty;
                }
                if let Some(asker) = asker {
                    let error = if committed {
                        ErrorCode::None
                    } else {
                        sync_error
                    };
                    self.answer(asker, Answer::Delete(error));
                }
            }
        }
    }

    /// A write got no answer in time: the requests that wait for it are answered as Kafka answers a
    /// timed-out append, and the write goes on to its outcome.
    pub(super) fn write_timed_out(&mut self, id: WriteId) {
        let Some(mut waiting) = self.writes.remove(&id) else {
            return;
        };
        let timeout = ErrorCode::RequestTimedOut;
        match &mut waiting {
            Waiting::Generation => self.generation_timed_out(id),
            Waiting::Empty => {}
            Waiting::Replaced { new, .. } => {
                let stable = matches!(self.phase, Phase::Stable { .. });
                let parked = if stable {
                    self.members.get_mut(new).and_then(|m| m.joining.take())
                } else {
                    None
                };
                if let Some((asker, _)) = parked {
                    // The session timer may have fired while the join waited, and done nothing.
                    self.start_session(new);
                    self.refuse(asker, ErrorCode::RebalanceInProgress, String::new());
                }
            }
            Waiting::Offsets {
                asker,
                results,
                written,
                ..
            } => {
                if let Some(asker) = asker.take() {
                    let mut answered = results.clone();
                    for &index in written.iter() {
                        answered[index] = timeout;
                    }
                    self.answer(asker, Answer::Commit(answered));
                }
            }
            Waiting::DeleteOffsets { asker, .. } => {
                if let Some(asker) = asker.take() {
                    self.answer(asker, Answer::DeleteOffsets(Err(timeout)));
                }
            }
            Waiting::DeleteGroup { asker } => {
                if let Some(asker) = asker.take() {
                    self.answer(asker, Answer::Delete(timeout));
                }
            }
        }
        self.writes.insert(id, waiting);
    }

    /// The commits of these partitions are no longer in flight.
    fn release(&mut self, partitions: &[TopicPartition]) {
        for partition in partitions {
            let Some(count) = self.committing.get_mut(partition) else {
                continue;
            };
            *count -= 1;
            if *count == 0 {
                self.committing.remove(partition);
            }
        }
    }

    /// This broker no longer owns the group: every waiting request is answered NOT_COORDINATOR,
    /// every timer is stopped and nothing is kept.
    pub(super) fn unown(&mut self) {
        let error = ErrorCode::NotCoordinator;
        let ids: Vec<MemberId> = self.members.keys().cloned().collect();
        for id in ids {
            let Some(member) = self.members.get_mut(&id) else {
                continue;
            };
            let (joining, syncing) = (member.joining.take(), member.syncing.take());
            if let Some((asker, _)) = joining {
                self.refuse(asker, error, id.0.clone());
            }
            if let Some(asker) = syncing {
                self.answer(asker, Answer::Sync(Err(error)));
            }
        }
        for waiting in std::mem::take(&mut self.writes).into_values() {
            match waiting {
                Waiting::Offsets {
                    asker: Some(asker),
                    results,
                    ..
                } => self.answer(asker, Answer::Commit(vec![error; results.len()])),
                Waiting::DeleteOffsets {
                    asker: Some(asker), ..
                } => self.answer(asker, Answer::DeleteOffsets(Err(error))),
                Waiting::DeleteGroup { asker: Some(asker) } => {
                    self.answer(asker, Answer::Delete(error));
                }
                _ => {}
            }
        }
        for timer in std::mem::take(&mut self.timers) {
            self.actions.push(Action::Stop(timer));
        }
        self.members.clear();
        self.pending.clear();
        self.committing.clear();
        self.phase = Phase::Absent;
    }
}
