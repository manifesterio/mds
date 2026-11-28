//! Protocol defects that a test build can switch on, to show the invariant checks catch them.
//! Without the `planted-bugs` feature these hooks always answer no.
use super::{CasLoglet, PutIfAbsentOutcome};
use crate::WriteError;

#[cfg(feature = "planted-bugs")]
/// A defect to inject into one loglet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bug {
    /// After an `Indeterminate` write, write the entry at the next position without reading back.
    NextAfterIndeterminate,
    /// Treat an empty read-back as a lost race and move to the next position.
    EmptyIsLostRace,
    /// Accept a store reply whatever call it answers.
    AnyReply,
}

#[cfg(feature = "planted-bugs")]
impl CasLoglet {
    #[must_use]
    pub fn with_bug(mut self, bug: Bug) -> Self {
        self.bug = Some(bug);
        self
    }
    pub(super) fn skips_readback(&self, outcome: &Result<PutIfAbsentOutcome, WriteError>) -> bool {
        self.bug == Some(Bug::NextAfterIndeterminate)
            && matches!(outcome, Err(WriteError::Indeterminate))
    }
    pub(super) fn empty_is_lost_race(&self) -> bool {
        self.bug == Some(Bug::EmptyIsLostRace)
    }
    pub(super) fn takes_any_reply(&self) -> bool {
        self.bug == Some(Bug::AnyReply)
    }
}

#[cfg(not(feature = "planted-bugs"))]
#[allow(clippy::unused_self)]
impl CasLoglet {
    pub(super) const fn skips_readback(&self, _: &Result<PutIfAbsentOutcome, WriteError>) -> bool {
        false
    }
    pub(super) const fn empty_is_lost_race(&self) -> bool {
        false
    }
    pub(super) const fn takes_any_reply(&self) -> bool {
        false
    }
}
