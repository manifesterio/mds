//! A model of pulicat's `Submit`: an atomic transaction of ops over versioned keys, with a window
//! of recent transactions whose result is replayed to a retry.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::facts::{ObjectKey, ProducerSeq};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Key {
    /// The record that a segment's commit applied.
    Seg(ObjectKey),
    Fence(u64),
    /// How many segment numbers a run has handed out.
    Run(u64),
    /// The partition's counter: the next offset.
    Counter(u32),
    /// A log entry, keyed by the offset after its last record.
    Entry(u32, u64),
    /// A producer's state in a partition.
    Prod(u32, u64),
}

/// A log entry: a batch inside a segment object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub base: u64,
    pub count: u64,
    pub object: ObjectKey,
    pub index: usize,
    pub producer: Option<ProducerSeq>,
}

#[derive(Clone, Debug)]
pub enum Val {
    Marker,
    Counter(u64),
    Entry(Entry),
    Prod { last_seq: u64 },
}

#[derive(Clone, Debug)]
pub struct Slot {
    pub version: u64,
    pub val: Val,
}

#[derive(Clone, Debug)]
pub enum Op {
    PutIfAbsent(Key, Val),
    CheckAbsent(Key),
    /// Adds `count` to the partition's counter and puts `entry` at the new counter value. The
    /// result is the new counter value.
    Append {
        partition: u32,
        count: u64,
        entry: Entry,
    },
    /// Hands out the run's next segment number. The result is the run's count, one more than
    /// the number handed out.
    NextSeq {
        run: u64,
    },
    /// Adds `count` to the counter without an entry. The result is the new counter value.
    Reserve {
        partition: u32,
        count: u64,
    },
    /// Overwrites the counter. The result is the value.
    SetCounter {
        partition: u32,
        value: u64,
    },
    /// Puts an entry at `end` if there is none.
    PutEntry {
        partition: u32,
        end: u64,
        entry: Entry,
    },
    /// Puts `val` if the key's version is `expected` (`None` for an absent key).
    PutVersioned {
        key: Key,
        expected: Option<u64>,
        val: Val,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AbortReason {
    AlreadyPresent,
    NotAbsent,
    VersionMismatch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Abort {
    /// The index of the op that failed.
    pub op: usize,
    pub reason: AbortReason,
}

/// The values the counter ops returned, in op order.
pub type SubmitResult = Result<Vec<u64>, Abort>;

#[derive(Debug)]
pub struct Submitted {
    pub result: SubmitResult,
    /// False when the answer came from the dedup window and nothing was applied.
    pub fresh: bool,
}

#[derive(Debug)]
pub struct Store {
    slots: BTreeMap<Key, Slot>,
    window: VecDeque<(u64, SubmitResult)>,
    window_size: usize,
}

impl Store {
    pub fn new(window_size: usize) -> Self {
        Self {
            slots: BTreeMap::new(),
            window: VecDeque::new(),
            window_size,
        }
    }

    pub fn counter(&self, partition: u32) -> u64 {
        match self.slots.get(&Key::Counter(partition)) {
            Some(Slot {
                val: Val::Counter(v),
                ..
            }) => *v,
            _ => 0,
        }
    }

    pub fn is_fenced(&self, run: u64) -> bool {
        self.slots.contains_key(&Key::Fence(run))
    }

    pub fn fenced_runs(&self) -> BTreeSet<u64> {
        self.slots
            .keys()
            .filter_map(|k| match k {
                Key::Fence(run) => Some(*run),
                _ => None,
            })
            .collect()
    }

    /// Every run and how many segment numbers it has handed out.
    pub fn runs(&self) -> Vec<(u64, u64)> {
        self.slots
            .iter()
            .filter_map(|(k, s)| match (k, &s.val) {
                (Key::Run(run), Val::Counter(n)) => Some((*run, *n)),
                _ => None,
            })
            .collect()
    }

    pub fn has_seg(&self, key: ObjectKey) -> bool {
        self.slots.contains_key(&Key::Seg(key))
    }

    /// A producer's version and last batch number in a partition.
    pub fn producer(&self, partition: u32, producer: u64) -> Option<(u64, u64)> {
        match self.slots.get(&Key::Prod(partition, producer)) {
            Some(Slot {
                version,
                val: Val::Prod { last_seq },
            }) => Some((*version, *last_seq)),
            _ => None,
        }
    }

    /// The partition's entries whose last offset is past `from`, in key order.
    pub fn entries_after(&self, partition: u32, from: u64) -> Vec<Entry> {
        let lo = Key::Entry(partition, from.saturating_add(1));
        let hi = Key::Entry(partition, u64::MAX);
        self.slots
            .range(lo..=hi)
            .filter_map(|(_, s)| match &s.val {
                Val::Entry(e) => Some(e.clone()),
                _ => None,
            })
            .collect()
    }

    /// The entry a producer's batch was stored in.
    pub fn find_entry(&self, partition: u32, producer: ProducerSeq) -> Option<Entry> {
        self.entries_after(partition, 0)
            .into_iter()
            .find(|e| e.producer == Some(producer))
    }

    /// The entries that point into one segment object, by batch index.
    pub fn entries_of(&self, object: ObjectKey) -> Vec<(u32, Entry)> {
        self.slots
            .iter()
            .filter_map(|(k, s)| match (k, &s.val) {
                (Key::Entry(p, _), Val::Entry(e)) if e.object == object => Some((*p, e.clone())),
                _ => None,
            })
            .collect()
    }

    /// Applies every op or none. A transaction still in the window gets its old answer.
    pub fn submit(&mut self, txn: u64, ops: &[Op]) -> Submitted {
        if let Some((_, result)) = self.window.iter().find(|(t, _)| *t == txn) {
            return Submitted {
                result: result.clone(),
                fresh: false,
            };
        }
        let mut undo: Vec<(Key, Option<Slot>)> = Vec::new();
        let result = self.apply(ops, &mut undo);
        if result.is_err() {
            for (key, old) in undo.into_iter().rev() {
                match old {
                    Some(slot) => self.slots.insert(key, slot),
                    None => self.slots.remove(&key),
                };
            }
        }
        self.window.push_back((txn, result.clone()));
        while self.window.len() > self.window_size {
            self.window.pop_front();
        }
        Submitted {
            result,
            fresh: true,
        }
    }

    fn apply(&mut self, ops: &[Op], undo: &mut Vec<(Key, Option<Slot>)>) -> SubmitResult {
        let mut values = Vec::new();
        for (i, op) in ops.iter().enumerate() {
            let fail = |reason| Abort { op: i, reason };
            match op {
                Op::PutIfAbsent(key, val) => {
                    if self.slots.contains_key(key) {
                        return Err(fail(AbortReason::AlreadyPresent));
                    }
                    self.put(undo, *key, val.clone());
                }
                Op::CheckAbsent(key) => {
                    if self.slots.contains_key(key) {
                        return Err(fail(AbortReason::NotAbsent));
                    }
                }
                Op::Append {
                    partition,
                    count,
                    entry,
                } => {
                    let end = self.counter(*partition).saturating_add(*count);
                    let mut entry = entry.clone();
                    entry.base = end.saturating_sub(*count);
                    self.put(undo, Key::Counter(*partition), Val::Counter(end));
                    self.put(undo, Key::Entry(*partition, end), Val::Entry(entry));
                    values.push(end);
                }
                Op::NextSeq { run } => {
                    let count = match self.slots.get(&Key::Run(*run)) {
                        Some(Slot {
                            val: Val::Counter(v),
                            ..
                        }) => v.saturating_add(1),
                        _ => 1,
                    };
                    self.put(undo, Key::Run(*run), Val::Counter(count));
                    values.push(count);
                }
                Op::Reserve { partition, count } => {
                    let end = self.counter(*partition).saturating_add(*count);
                    self.put(undo, Key::Counter(*partition), Val::Counter(end));
                    values.push(end);
                }
                Op::SetCounter { partition, value } => {
                    self.put(undo, Key::Counter(*partition), Val::Counter(*value));
                    values.push(*value);
                }
                Op::PutEntry {
                    partition,
                    end,
                    entry,
                } => {
                    let key = Key::Entry(*partition, *end);
                    if self.slots.contains_key(&key) {
                        return Err(fail(AbortReason::AlreadyPresent));
                    }
                    self.put(undo, key, Val::Entry(entry.clone()));
                }
                Op::PutVersioned { key, expected, val } => {
                    if self.slots.get(key).map(|s| s.version) != *expected {
                        return Err(fail(AbortReason::VersionMismatch));
                    }
                    self.put(undo, *key, val.clone());
                }
            }
        }
        Ok(values)
    }

    fn put(&mut self, undo: &mut Vec<(Key, Option<Slot>)>, key: Key, val: Val) {
        let old = self.slots.get(&key).cloned();
        let version = old.as_ref().map_or(1, |s| s.version.saturating_add(1));
        undo.push((key, old));
        self.slots.insert(key, Slot { version, val });
    }
}
