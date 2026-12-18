//! The state of an idempotent producer on one partition, and the verdict on its next batch, as
//! Kafka 3.9.1's producer state gives it.
use crate::batch::Sequenced;
use mds_kafka_protocol::ErrorCode;
use std::collections::VecDeque;

/// How many of a producer's last batches on a partition are kept, so that a retry of any of
/// them is found.
pub const KEPT: usize = 5;

/// A batch that was stored: its sequences, and where it is when that is known. `P` is the kind
/// of place its owner keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredBatch<P> {
    pub first_seq: i32,
    pub last_seq: i32,
    pub place: Option<P>,
}

/// One producer on one partition: its epoch and its last stored batches, oldest first. The
/// default is a producer of which nothing is known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProducerState<P> {
    epoch: Option<i16>,
    batches: VecDeque<StoredBatch<P>>,
}

/// What becomes of a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict<P> {
    Store,
    /// It is one of the last batches stored, at this place if known.
    Duplicate(Option<P>),
    /// The code it is answered with.
    Refuse(ErrorCode),
}

impl<P> Default for ProducerState<P> {
    fn default() -> Self {
        Self {
            epoch: None,
            batches: VecDeque::new(),
        }
    }
}

impl<P: Copy> ProducerState<P> {
    /// The verdict on `batch`. A producer of which nothing is known may start at any sequence;
    /// an older epoch is refused; a newer one starts again at sequence 0; within an epoch a batch
    /// is a duplicate of one of the last batches with the same sequences, or it follows the last
    /// one (0 follows `i32::MAX`).
    pub fn verdict(&self, batch: &Sequenced) -> Verdict<P> {
        let Some(epoch) = self.epoch else {
            return Verdict::Store;
        };
        if batch.epoch < epoch {
            return Verdict::Refuse(ErrorCode::InvalidProducerEpoch);
        }
        let follows = if batch.epoch > epoch {
            batch.first_seq == 0
        } else {
            let same = |b: &&StoredBatch<P>| {
                (b.first_seq, b.last_seq) == (batch.first_seq, batch.last_seq)
            };
            if let Some(stored) = self.batches.iter().find(same) {
                return Verdict::Duplicate(stored.place);
            }
            let last = self.batches.back().map(|b| b.last_seq);
            last.is_none_or(|last| batch.first_seq == last.checked_add(1).unwrap_or(0))
        };
        if follows {
            Verdict::Store
        } else {
            Verdict::Refuse(ErrorCode::OutOfOrderSequenceNumber)
        }
    }

    /// Notes that `batch` was stored, at `place` if known. A new epoch starts the state again.
    pub fn record(&mut self, batch: &Sequenced, place: Option<P>) {
        if self.epoch != Some(batch.epoch) {
            self.epoch = Some(batch.epoch);
            self.batches.clear();
        }
        if self.batches.len() == KEPT {
            self.batches.pop_front();
        }
        self.batches.push_back(StoredBatch {
            first_seq: batch.first_seq,
            last_seq: batch.last_seq,
            place,
        });
    }
}
