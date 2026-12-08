//! Work any broker or consumer may do: death detection, cleanup of orphans, fetches.

use crate::config::PlantedBug;
use crate::facts::{Event, ObjectKey};
use crate::model::{DEATH_TIMEOUT, ORPHAN_AGE, RESTART_DELAY, World};
use crate::store::{Key, Op, Val};

impl World {
    /// Gives a crashed broker a new run once its restart delay has passed.
    pub fn revive_brokers(&mut self) {
        for i in 0..self.brokers.len() {
            let b = &self.brokers[i];
            if !b.alive && self.tick >= b.died_at.saturating_add(RESTART_DELAY) {
                self.new_run(i);
                self.brokers[i].alive = true;
            }
        }
    }

    /// Fences the run of any broker that has been down past the timeout.
    pub fn death_job(&mut self) {
        for i in 0..self.brokers.len() {
            let b = &self.brokers[i];
            if !b.alive
                && self.tick >= b.died_at.saturating_add(DEATH_TIMEOUT)
                && !self.store.is_fenced(b.run)
            {
                let run = b.run;
                self.fence(run);
            }
        }
    }

    /// Fences the run of a broker that is still alive.
    pub fn false_fence(&mut self) {
        let n = u64::try_from(self.brokers.len()).unwrap_or(1);
        let i = usize::try_from(self.rng.below(n)).unwrap_or(0);
        let run = self.brokers[i].run;
        if !self.store.is_fenced(run) {
            self.fence(run);
        }
    }

    fn fence(&mut self, run: u64) {
        let txn = self.new_txn();
        self.submit(txn, &[Op::PutIfAbsent(Key::Fence(run), Val::Marker)]);
    }

    /// Goes through the segment numbers each run handed out and deletes the objects that no
    /// commit points at, once their run is fenced or they are old enough that no broker would
    /// still commit them. Each object is reached by its exact key.
    pub fn cleanup(&mut self) {
        for (run, count) in self.store.runs() {
            for seq in 0..count {
                let key = ObjectKey { run, seq };
                if self.store.has_seg(key) {
                    continue;
                }
                let Some(put_tick) = self.s3.put_tick(key) else {
                    continue;
                };
                let age = self.tick.saturating_sub(put_tick);
                let allowed = self.cfg.bug == Some(PlantedBug::DeleteBeforeFence)
                    || self.store.is_fenced(run)
                    || age > ORPHAN_AGE;
                if allowed {
                    self.delete_object(key);
                }
            }
        }
    }

    fn delete_object(&mut self, key: ObjectKey) {
        if self.s3.delete(key) {
            self.events.push(Event::ObjectDeleted { key });
        }
    }

    /// A consumer fetches a partition from the start or from a random offset.
    pub fn consumer_fetch(&mut self) {
        let partition = u32::try_from(self.rng.below(u64::from(self.cfg.partitions))).unwrap_or(0);
        let from = if self.rng.chance(500) {
            0
        } else {
            let hw = self.store.counter(partition);
            self.rng.below(hw.saturating_add(1))
        };
        self.fetch(partition, from);
    }

    /// Reads the counter, then every record at or after `from` that can still be read.
    pub fn fetch(&mut self, partition: u32, from: u64) {
        self.events.push(Event::HighWatermark {
            partition,
            value: self.store.counter(partition),
        });
        let mut records = Vec::new();
        for entry in self.store.entries_after(partition, from) {
            let Some(batch) = self
                .s3
                .get(entry.object)
                .and_then(|segment| segment.batches.get(entry.index))
            else {
                continue;
            };
            for (offset, record) in (entry.base..).zip(&batch.records) {
                if offset >= from {
                    records.push((offset, *record));
                }
            }
        }
        self.events.push(Event::Fetched {
            partition,
            from,
            records,
        });
    }
}
