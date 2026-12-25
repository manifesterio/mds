//! What a group's handlers emit: timers to start or stop, answers, and the writes they ask for
//! with what waits for each.
use super::{
    Action, Answer, Asker, ErrorCode, Group, Member, Refused, Timer, TopicPartition, Write, WriteId,
};
use crate::ids::MemberId;

/// What waits for a write.
#[derive(Debug)]
pub(super) enum Waiting {
    /// The leader's SyncGroup, and the members' behind it: they wait in the members.
    Generation,
    Empty,
    /// A static member under a new id, whose JoinGroup waits in the member.
    Replaced {
        old: MemberId,
        new: MemberId,
        /// The member as it was, to put back if the write fails.
        previous: Member,
        was_leader: bool,
    },
    /// A commit; `results` holds an answer for each offset sent and `written` which of them are
    /// in the write. `asker` is `None` once the request was answered without the outcome.
    Offsets {
        asker: Option<Asker>,
        results: Vec<ErrorCode>,
        written: Vec<usize>,
        partitions: Vec<TopicPartition>,
    },
    DeleteOffsets {
        asker: Option<Asker>,
        results: Vec<ErrorCode>,
    },
    DeleteGroup {
        asker: Option<Asker>,
    },
}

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

    /// Asks the driver for a write and starts the timer that bounds the wait for it.
    pub(super) fn ask_write(&mut self, write: Write, waiting: Waiting) -> WriteId {
        self.last_write += 1;
        let id = WriteId(self.last_write);
        self.actions.push(Action::Write(id, write));
        self.start(Timer::Write(id), self.config.write_timeout_ms);
        self.writes.insert(id, waiting);
        id
    }
}

/// Milliseconds as a timer length: a negative number is no time.
pub(super) fn millis(ms: i32) -> u64 {
    u64::try_from(ms).unwrap_or(0)
}
