//! The facts a checker may see: what was observed, never how the model produced it.

use std::collections::{BTreeMap, BTreeSet};

/// An object in the store: segment `seq` of broker run `run`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ObjectKey {
    pub run: u64,
    pub seq: u64,
}

/// An idempotent producer's batch number within one partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ProducerSeq {
    pub producer: u64,
    pub seq: u64,
}

/// One batch's place in a partition's log, as committed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryFact {
    pub partition: u32,
    pub base: u64,
    pub count: u64,
    pub producer: Option<ProducerSeq>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A broker told a producer its batch is stored at `base`.
    Acked {
        partition: u32,
        producer: Option<ProducerSeq>,
        base: u64,
        records: Vec<u64>,
    },
    /// A fetch from `from` returned these `(offset, record)` pairs.
    Fetched {
        partition: u32,
        from: u64,
        records: Vec<(u64, u64)>,
    },
    /// A `Submit` for a segment applied.
    Committed {
        run: u64,
        seq: u64,
        entries: Vec<EntryFact>,
    },
    /// The fence for a run was written.
    Fenced {
        run: u64,
    },
    ObjectDeleted {
        key: ObjectKey,
    },
    /// A read of a partition's counter, or the value a write left in it.
    HighWatermark {
        partition: u32,
        value: u64,
    },
}

/// Every event of a run, in the order it happened.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct History {
    pub events: Vec<Event>,
}

/// A log entry as read back from the store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntryView {
    pub base: u64,
    pub count: u64,
    pub object: ObjectKey,
    pub producer: Option<ProducerSeq>,
}

/// What can be read from the stores when the run ends.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StateView {
    /// Each partition's entries, in key order.
    pub log: BTreeMap<u32, Vec<LogEntryView>>,
    pub objects: BTreeSet<ObjectKey>,
    pub fenced: BTreeSet<u64>,
    pub high_watermarks: BTreeMap<u32, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    pub invariant: &'static str,
    pub detail: String,
}

#[derive(Clone, Debug)]
pub struct Outcome {
    pub history: History,
    pub state: StateView,
    pub violations: Vec<Violation>,
}
