//! Heartbeat and LeaveGroup.
use super::{Answer, Asker, Caller, ErrorCode, Group, Leaving, Phase, Timer};
use crate::ids::MemberId;

impl Group {
    pub(super) fn heartbeat(&mut self, asker: Asker, caller: Caller) {
        let error = match &self.phase {
            Phase::Absent | Phase::Empty => ErrorCode::UnknownMemberId,
            Phase::Dead => ErrorCode::CoordinatorNotAvailable,
            Phase::Preparing { .. } | Phase::Completing { .. } | Phase::Stable { .. } => {
                match self.check_member(Some(&caller.member_id), caller.instance_id.as_ref()) {
                    Err(error) => error,
                    Ok(()) if caller.generation != self.generation => ErrorCode::IllegalGeneration,
                    Ok(()) => {
                        let preparing = matches!(self.phase, Phase::Preparing { .. });
                        self.start_session(&caller.member_id);
                        if preparing {
                            ErrorCode::RebalanceInProgress
                        } else {
                            ErrorCode::None
                        }
                    }
                }
            }
        };
        self.answer(asker, Answer::Heartbeat(error));
    }

    pub(super) fn leave(&mut self, asker: Asker, leaving: Vec<Leaving>) {
        let results = match self.phase {
            Phase::Absent => vec![ErrorCode::UnknownMemberId; leaving.len()],
            Phase::Dead => vec![ErrorCode::CoordinatorNotAvailable; leaving.len()],
            _ => leaving.iter().map(|one| self.leave_one(one)).collect(),
        };
        self.answer(asker, Answer::Leave(results));
    }

    /// One member leaves. A member that is only pending is forgotten; one that is in the group is
    /// removed, and the group goes on from there.
    fn leave_one(&mut self, leaving: &Leaving) -> ErrorCode {
        let id: MemberId = match (&leaving.member_id, &leaving.instance_id) {
            (None, Some(instance)) => match self.mapped(instance) {
                Some(id) => id.clone(),
                None => return ErrorCode::UnknownMemberId,
            },
            (None, None) => return ErrorCode::UnknownMemberId,
            (Some(id), instance) => {
                if self.pending.remove(id) {
                    self.stop(Timer::Pending(id.clone()));
                    self.check_join();
                    return ErrorCode::None;
                }
                if let Err(error) = self.check_member(Some(id), instance.as_ref()) {
                    return error;
                }
                id.clone()
            }
        };
        self.remove_member(&id);
        self.after_removal();
        ErrorCode::None
    }
}
