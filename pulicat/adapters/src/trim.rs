//! The run of slot keys a trim deletes, and how the backends cut it into batches.
use pulicat_core::{LogPos, LogletId, StoreKey, TRIM_BATCH, TrimError};

/// Positions `low..=high` of one loglet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Run {
    pub loglet: LogletId,
    pub low: u64,
    pub high: u64,
}

impl Run {
    /// The run from `from` through `to`. Both must be slot keys of one loglet, the first not after
    /// the last; the chain key is no slot key.
    pub(crate) fn of(from: &StoreKey, to: &StoreKey) -> Result<Self, TrimError> {
        match (from.slot(), to.slot()) {
            (Some((a, low)), Some((b, high))) if a == b && low <= high => Ok(Self {
                loglet: a,
                low: low.get(),
                high: high.get(),
            }),
            _ => Err(TrimError::Refused),
        }
    }

    /// The batches of at most [`TRIM_BATCH`] positions, highest first, each as `(low, high)`.
    pub(crate) fn batches(self) -> impl Iterator<Item = (u64, u64)> {
        let size = (TRIM_BATCH as u64).saturating_sub(1);
        let first = Some(self.high);
        std::iter::successors(first, move |&top| {
            let bottom = top.saturating_sub(size).max(self.low);
            bottom.checked_sub(1).filter(|_| bottom > self.low)
        })
        .map(move |top| (top.saturating_sub(size).max(self.low), top))
    }

    /// The key of `pos` of this run's loglet.
    pub(crate) fn key(&self, pos: u64) -> StoreKey {
        StoreKey::for_slot(self.loglet, LogPos::new(pos))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(low: u64, high: u64) -> Run {
        Run {
            loglet: LogletId::new(1),
            low,
            high,
        }
    }

    #[test]
    fn batches_are_highest_first_and_cover_the_run_once() {
        let cases = [
            (0, 0, vec![(0, 0)]),
            (0, 49, vec![(0, 49)]),
            (0, 50, vec![(1, 50), (0, 0)]),
            (10, 160, vec![(111, 160), (61, 110), (11, 60), (10, 10)]),
            (u64::MAX - 1, u64::MAX, vec![(u64::MAX - 1, u64::MAX)]),
        ];
        for (low, high, want) in cases {
            assert_eq!(run(low, high).batches().collect::<Vec<_>>(), want);
        }
    }
}
