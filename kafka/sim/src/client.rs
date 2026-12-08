//! Producers: each has at most one batch in flight and sends it again until it is answered.

use std::collections::BTreeMap;

use crate::facts::ProducerSeq;
use crate::model::{CLIENT_TIMEOUT, World};

#[derive(Clone, Debug)]
pub struct Batch {
    /// The first record's number: unique to the batch.
    pub id: u64,
    pub client: usize,
    pub partition: u32,
    pub producer: Option<ProducerSeq>,
    pub records: Vec<u64>,
}

#[derive(Debug)]
pub struct Client {
    /// The producer id of an idempotent producer.
    producer: Option<u64>,
    /// The next batch number, per partition.
    next_seq: BTreeMap<u32, u64>,
    inflight: Option<(Batch, u64)>,
}

impl Client {
    pub fn new(producer: Option<u64>) -> Self {
        Self {
            producer,
            next_seq: BTreeMap::new(),
            inflight: None,
        }
    }

    pub fn is_idle(&self) -> bool {
        self.inflight.is_none()
    }

    /// An answer for `batch` arrived. Only the first answer for the batch in flight counts.
    pub fn complete(&mut self, batch: &Batch) {
        if self
            .inflight
            .as_ref()
            .is_some_and(|(b, _)| b.id == batch.id)
        {
            self.inflight = None;
            if batch.producer.is_some() {
                *self.next_seq.entry(batch.partition).or_insert(0) += 1;
            }
        }
    }
}

impl World {
    pub fn step_client(&mut self, c: usize) {
        if let Some((batch, sent)) = self.clients[c].inflight.clone() {
            let late = self.tick.saturating_sub(sent) > CLIENT_TIMEOUT;
            if late || self.roll(self.cfg.faults.duplicate_send) {
                self.send(&batch);
                self.clients[c].inflight = Some((batch, self.tick));
            }
            return;
        }
        if self.quiet || !self.rng.chance(600) {
            return;
        }
        let partition = u32::try_from(self.rng.below(u64::from(self.cfg.partitions))).unwrap_or(0);
        let count = self.rng.between(1, 3);
        let first = self.next_record;
        self.next_record = first.saturating_add(count);
        let client = &mut self.clients[c];
        let producer = client.producer.map(|producer| ProducerSeq {
            producer,
            seq: *client.next_seq.entry(partition).or_insert(0),
        });
        let batch = Batch {
            id: first,
            client: c,
            partition,
            producer,
            records: (first..first.saturating_add(count)).collect(),
        };
        client.inflight = Some((batch.clone(), self.tick));
        self.send(&batch);
    }

    /// Sends a batch to the partition's usual broker, or to another live one.
    fn send(&mut self, batch: &Batch) {
        let alive: Vec<usize> = (0..self.brokers.len())
            .filter(|&i| self.brokers[i].alive)
            .collect();
        if alive.is_empty() {
            return;
        }
        let owner = usize::try_from(batch.partition).unwrap_or(0) % self.brokers.len();
        let target = if alive.contains(&owner) && !self.roll(self.cfg.faults.off_owner) {
            owner
        } else {
            let pick = self.rng.below(u64::try_from(alive.len()).unwrap_or(1));
            alive[usize::try_from(pick).unwrap_or(0)]
        };
        self.brokers[target].inbox.push(batch.clone());
    }
}
