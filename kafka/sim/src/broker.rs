//! A broker: takes batches, uploads one segment object, commits it with one `Submit`, answers.

use std::collections::{BTreeMap, BTreeSet};

use crate::client::Batch;
use crate::config::PlantedBug;
use crate::facts::ObjectKey;
use crate::model::{MAX_COMMIT_AGE, World, summarize};
use crate::s3::{BatchData, Segment};
use crate::store::{AbortReason, Entry, Key, Op, SubmitResult, Val};

/// A batch picked for a segment.
#[derive(Clone, Debug)]
struct Picked {
    batch: Batch,
    /// The producer state's version when the batch was checked.
    version: Option<u64>,
    /// The partition counter as read before the upload, plus earlier batches of the segment.
    guess: u64,
    /// The base of a reservation, when offsets are reserved first.
    reserved: u64,
    acked: bool,
}

#[derive(Debug)]
struct Pending {
    seq: u64,
    picked: Vec<Picked>,
    put_tick: u64,
}

#[derive(Debug, Default)]
enum Phase {
    #[default]
    Idle,
    Built(Pending),
    Uploaded(Pending),
    /// The answer to a `Submit` was lost: send it again, unchanged, at `not_before`.
    Retrying {
        pending: Pending,
        txn: u64,
        ops: Vec<Op>,
        not_before: u64,
    },
}

#[derive(Debug)]
pub struct Broker {
    pub run: u64,
    pub alive: bool,
    pub died_at: u64,
    pub inbox: Vec<Batch>,
    phase: Phase,
}

impl Broker {
    pub fn new(run: u64) -> Self {
        Self {
            run,
            alive: true,
            died_at: 0,
            inbox: Vec::new(),
            phase: Phase::Idle,
        }
    }

    pub fn is_idle(&self) -> bool {
        self.alive && matches!(self.phase, Phase::Idle) && self.inbox.is_empty()
    }
}

/// Batches back from a producer's last one that are still answered with their offset.
const ANSWERED_BATCHES: u64 = 5;

/// How a batch's number compares with the number its producer is due to send next.
#[derive(Debug, PartialEq, Eq)]
enum Sequence {
    Next,
    /// One of the producer's last batches: answered with its original offset.
    Stored,
    /// Older than the last batches kept: out of order sequence number.
    TooOld,
    /// Ahead of the next number: out of order sequence number.
    Gap,
}

fn check_sequence(next: u64, seq: u64) -> Sequence {
    if seq == next {
        Sequence::Next
    } else if seq > next {
        Sequence::Gap
    } else if next - seq <= ANSWERED_BATCHES {
        Sequence::Stored
    } else {
        Sequence::TooOld
    }
}

fn len_u64<T>(items: &[T]) -> u64 {
    u64::try_from(items.len()).unwrap_or(0)
}

impl World {
    pub fn step_broker(&mut self, i: usize) {
        if !self.brokers[i].alive {
            return;
        }
        match std::mem::take(&mut self.brokers[i].phase) {
            Phase::Idle => self.take_batches(i),
            Phase::Built(pending) => self.upload(i, pending),
            Phase::Uploaded(pending) => self.commit(i, pending),
            Phase::Retrying {
                pending,
                txn,
                ops,
                not_before,
            } => {
                if self.tick < not_before {
                    self.brokers[i].phase = Phase::Retrying {
                        pending,
                        txn,
                        ops,
                        not_before,
                    };
                } else {
                    self.attempt(i, pending, txn, ops);
                }
            }
        }
    }

    /// Starts a new run for the broker.
    pub fn new_run(&mut self, i: usize) {
        let run = self.next_run;
        self.next_run = run.saturating_add(1);
        let b = &mut self.brokers[i];
        b.run = run;
    }

    fn crash(&mut self, i: usize) {
        let tick = self.tick;
        let b = &mut self.brokers[i];
        b.alive = false;
        b.died_at = tick;
        b.inbox.clear();
        b.phase = Phase::Idle;
    }

    /// Picks up to three batches, drops the ones already stored, and prepares a segment.
    fn take_batches(&mut self, i: usize) {
        if self.store.is_fenced(self.brokers[i].run) {
            self.new_run(i);
        }
        let take = self.brokers[i].inbox.len().min(3);
        let batches: Vec<Batch> = self.brokers[i].inbox.drain(..take).collect();
        let mut picked = self.screen(batches);
        if picked.is_empty() {
            return;
        }
        if self.cfg.bug == Some(PlantedBug::ReserveBeforeUpload) {
            self.reserve(&mut picked);
        }
        let run = self.brokers[i].run;
        let txn = self.new_txn();
        let Ok(values) = self.submit(txn, &[Op::NextSeq { run }]).result else {
            return;
        };
        let seq = values.first().copied().unwrap_or(1).saturating_sub(1);
        self.brokers[i].phase = Phase::Built(Pending {
            seq,
            picked,
            put_tick: 0,
        });
    }

    /// Checks each idempotent batch against its producer's state: a stored batch is answered,
    /// a batch out of order is dropped (the producer will send it again), the rest are kept.
    fn screen(&mut self, batches: Vec<Batch>) -> Vec<Picked> {
        let mut picked: Vec<Picked> = Vec::new();
        let mut offsets: BTreeMap<u32, u64> = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for batch in batches {
            let mut version = None;
            if let Some(ps) = batch.producer
                && self.cfg.bug != Some(PlantedBug::SkipProducerCheck)
            {
                if !seen.insert((batch.partition, ps.producer)) {
                    continue;
                }
                let state = self.store.producer(batch.partition, ps.producer);
                let next = state.map_or(0, |(_, last)| last.saturating_add(1));
                match check_sequence(next, ps.seq) {
                    Sequence::Next => {}
                    Sequence::Stored => {
                        if let Some(entry) = self.store.find_entry(batch.partition, ps) {
                            self.ack(&batch, entry.base);
                        }
                        continue;
                    }
                    // Kafka answers these with an error; the producer has long moved on.
                    Sequence::TooOld | Sequence::Gap => continue,
                }
                version = state.map(|(v, _)| v);
            }
            let start = match offsets.get(&batch.partition) {
                Some(offset) => *offset,
                None => self.store.counter(batch.partition),
            };
            offsets.insert(
                batch.partition,
                start.saturating_add(len_u64(&batch.records)),
            );
            picked.push(Picked {
                batch,
                version,
                guess: start,
                reserved: 0,
                acked: false,
            });
        }
        picked
    }

    /// Takes the batches' offsets in a `Submit` of their own.
    fn reserve(&mut self, picked: &mut [Picked]) {
        let ops: Vec<Op> = picked
            .iter()
            .map(|p| Op::Reserve {
                partition: p.batch.partition,
                count: len_u64(&p.batch.records),
            })
            .collect();
        let txn = self.new_txn();
        if let Ok(values) = self.submit(txn, &ops).result {
            for (p, end) in picked.iter_mut().zip(values) {
                p.reserved = end.saturating_sub(len_u64(&p.batch.records));
            }
        }
    }

    fn upload(&mut self, i: usize, mut pending: Pending) {
        let key = ObjectKey {
            run: self.brokers[i].run,
            seq: pending.seq,
        };
        let segment = Segment {
            batches: pending
                .picked
                .iter()
                .map(|p| BatchData {
                    records: p.batch.records.clone(),
                })
                .collect(),
        };
        self.s3.put(key, segment, self.tick);
        pending.put_tick = self.tick;
        if self.cfg.bug == Some(PlantedBug::AckBeforeSubmit) {
            for p in &mut pending.picked {
                p.acked = true;
                self.ack(&p.batch.clone(), p.guess);
            }
        }
        if self.roll(self.cfg.faults.crash_before_submit) {
            self.crash(i);
            return;
        }
        self.brokers[i].phase = Phase::Uploaded(pending);
    }

    /// Commits the uploaded segment, unless it has waited too long to be safe to commit.
    fn commit(&mut self, i: usize, pending: Pending) {
        if self.tick.saturating_sub(pending.put_tick) > MAX_COMMIT_AGE {
            self.requeue(i, pending);
            return;
        }
        let ops = self.commit_ops(self.brokers[i].run, &pending);
        let txn = self.new_txn();
        self.attempt(i, pending, txn, ops);
    }

    /// The ops of one segment's `Submit`.
    fn commit_ops(&self, run: u64, pending: &Pending) -> Vec<Op> {
        let object = ObjectKey {
            run,
            seq: pending.seq,
        };
        let bug = self.cfg.bug;
        let mut ops = vec![Op::PutIfAbsent(Key::Seg(object), Val::Marker)];
        if bug != Some(PlantedBug::SkipFenceCheck) {
            ops.push(Op::CheckAbsent(Key::Fence(run)));
        }
        for (index, p) in pending.picked.iter().enumerate() {
            let partition = p.batch.partition;
            let count = len_u64(&p.batch.records);
            let entry = Entry {
                base: 0,
                count,
                object,
                index,
                producer: p.batch.producer,
            };
            match bug {
                Some(PlantedBug::ReserveBeforeUpload) => ops.push(Op::PutEntry {
                    partition,
                    end: p.reserved.saturating_add(count),
                    entry: Entry {
                        base: p.reserved,
                        ..entry
                    },
                }),
                Some(PlantedBug::PutCounter) => {
                    let end = p.guess.saturating_add(count);
                    ops.push(Op::SetCounter {
                        partition,
                        value: end,
                    });
                    ops.push(Op::PutEntry {
                        partition,
                        end,
                        entry: Entry {
                            base: p.guess,
                            ..entry
                        },
                    });
                }
                _ => ops.push(Op::Append {
                    partition,
                    count,
                    entry,
                }),
            }
            if let Some(ps) = p.batch.producer
                && bug != Some(PlantedBug::SkipProducerCheck)
            {
                ops.push(Op::PutVersioned {
                    key: Key::Prod(partition, ps.producer),
                    expected: p.version,
                    val: Val::Prod { last_seq: ps.seq },
                });
            }
        }
        ops
    }

    /// Sends the transaction. The broker may crash first, or may never hear the answer.
    fn attempt(&mut self, i: usize, pending: Pending, txn: u64, ops: Vec<Op>) {
        let submitted = self.submit(txn, &ops);
        if submitted.fresh
            && submitted.result.is_ok()
            && self.roll(self.cfg.faults.crash_after_submit)
        {
            self.crash(i);
            return;
        }
        if self.roll(self.cfg.faults.lost_response) {
            let delay = if self.rng.chance(self.cfg.faults.late_retry) {
                self.rng.between(60, 120)
            } else {
                self.rng.between(1, 10)
            };
            self.brokers[i].phase = Phase::Retrying {
                pending,
                txn,
                ops,
                not_before: self.tick.saturating_add(delay),
            };
            return;
        }
        self.finish(i, pending, &ops, submitted.result);
    }

    fn finish(&mut self, i: usize, pending: Pending, ops: &[Op], result: SubmitResult) {
        match result {
            Ok(values) => {
                let applied = summarize(ops, &values);
                for (p, fact) in pending.picked.iter().zip(&applied.entries) {
                    if !p.acked {
                        self.ack(&p.batch, fact.base);
                    }
                }
            }
            Err(abort) => match abort.reason {
                // The segment record is there: an earlier send of this commit applied.
                AbortReason::AlreadyPresent if abort.op == 0 => self.answer_from_log(i, &pending),
                AbortReason::NotAbsent => {
                    self.new_run(i);
                    self.requeue(i, pending);
                }
                _ => self.requeue(i, pending),
            },
        }
    }

    /// Reads back where an earlier, applied commit put each batch, and answers.
    fn answer_from_log(&mut self, i: usize, pending: &Pending) {
        let object = ObjectKey {
            run: self.brokers[i].run,
            seq: pending.seq,
        };
        let stored = self.store.entries_of(object);
        let mut missing = Vec::new();
        for (index, p) in pending.picked.iter().enumerate() {
            match stored.iter().find(|(_, e)| e.index == index) {
                Some((_, entry)) if !p.acked => self.ack(&p.batch, entry.base),
                Some(_) => {}
                None => missing.push(p.clone()),
            }
        }
        self.brokers[i]
            .inbox
            .extend(missing.into_iter().filter(|p| !p.acked).map(|p| p.batch));
    }

    /// Puts the unanswered batches back in the inbox; the object is left for cleanup.
    fn requeue(&mut self, i: usize, pending: Pending) {
        self.brokers[i].inbox.extend(
            pending
                .picked
                .into_iter()
                .filter(|p| !p.acked)
                .map(|p| p.batch),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{Sequence, check_sequence};

    #[test]
    fn only_the_last_five_batches_are_answered() {
        assert_eq!(check_sequence(10, 10), Sequence::Next);
        assert_eq!(check_sequence(10, 9), Sequence::Stored);
        assert_eq!(check_sequence(10, 5), Sequence::Stored);
        assert_eq!(check_sequence(10, 4), Sequence::TooOld);
        assert_eq!(check_sequence(3, 0), Sequence::Stored);
        assert_eq!(check_sequence(10, 11), Sequence::Gap);
    }
}
