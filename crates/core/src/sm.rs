//! The state-machine contract: all protocol logic is a pure function of messages and time.
use crate::Instant;

/// Messages to send after one step, each with its destination.
pub type Outbox<M, A> = Vec<(M, A)>;

/// The only way to drive protocol state: `receive` and `tick`. There is no other `&mut` entry
/// point, no clock and no IO, so a simulator can run any implementation deterministically.
pub trait StateMachine {
    type Msg;
    type Addr;
    fn receive(&mut self, msg: Self::Msg, now: Instant) -> Outbox<Self::Msg, Self::Addr>;
    fn tick(&mut self, now: Instant) -> Outbox<Self::Msg, Self::Addr>;
}
