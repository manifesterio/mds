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
    /// The sealer writes its seal one slot above the first empty position.
    SealOneAbove,
    /// The writer treats a seal it reads back as another writer's data and moves on.
    SealAsData,
    /// The sealer takes `AlreadyExists` as its own success and reports that position.
    ExistsIsSealed,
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
    pub(super) fn seal_skip(&self) -> usize {
        usize::from(self.bug == Some(Bug::SealOneAbove))
    }
    pub(super) fn seal_is_data(&self) -> bool {
        self.bug == Some(Bug::SealAsData)
    }
    pub(super) fn exists_is_sealed(&self) -> bool {
        self.bug == Some(Bug::ExistsIsSealed)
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
    pub(super) const fn seal_skip(&self) -> usize {
        0
    }
    pub(super) const fn seal_is_data(&self) -> bool {
        false
    }
    pub(super) const fn exists_is_sealed(&self) -> bool {
        false
    }
}
