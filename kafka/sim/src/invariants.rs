//! The six rules of the commit path, each checked from the history and the final state alone.

use std::collections::{BTreeMap, BTreeSet};

use crate::facts::{Event, History, ObjectKey, StateView, Violation};

pub const OFFSETS_DENSE: &str = "offsets are dense";
pub const NO_DUPLICATE_BATCH: &str = "no idempotent batch is stored twice";
pub const ACKED_RECORDS_FETCHABLE: &str = "every acknowledged record can be fetched";
pub const NO_DANGLING_ENTRY: &str = "no log entry points at a deleted object";
pub const HIGH_WATERMARK_MONOTONIC: &str = "the high watermark never falls";
pub const FENCED_COMMITS_ABORT: &str = "a fenced run's commits all abort";

pub trait Invariant {
    fn name(&self) -> &'static str;
    fn check(&self, h: &History, s: &StateView) -> Result<(), Violation>;
}

pub fn all_invariants() -> Vec<Box<dyn Invariant>> {
    vec![
        Box::new(OffsetsDense),
        Box::new(NoDuplicateBatch),
        Box::new(AckedRecordsFetchable),
        Box::new(NoDanglingEntry),
        Box::new(HighWatermarkMonotonic),
        Box::new(FencedCommitsAbort),
    ]
}

fn violation(invariant: &'static str, detail: String) -> Result<(), Violation> {
    Err(Violation { invariant, detail })
}

/// Each partition's entries cover `0..high watermark` with no gap and no overlap.
struct OffsetsDense;

impl Invariant for OffsetsDense {
    fn name(&self) -> &'static str {
        OFFSETS_DENSE
    }

    fn check(&self, _h: &History, s: &StateView) -> Result<(), Violation> {
        for (partition, entries) in &s.log {
            let mut sorted: Vec<_> = entries.iter().collect();
            sorted.sort_by_key(|e| e.base);
            let mut expected = 0;
            for e in sorted {
                if e.base != expected {
                    return violation(
                        OFFSETS_DENSE,
                        format!(
                            "partition {partition}: an entry starts at {} where {expected} is next",
                            e.base
                        ),
                    );
                }
                expected = e.base.saturating_add(e.count);
            }
            let hw = s.high_watermarks.get(partition).copied().unwrap_or(0);
            if hw != expected {
                return violation(
                    OFFSETS_DENSE,
                    format!("partition {partition}: entries end at {expected}, counter is {hw}"),
                );
            }
        }
        Ok(())
    }
}

/// A producer's batch is committed once per partition.
struct NoDuplicateBatch;

impl Invariant for NoDuplicateBatch {
    fn name(&self) -> &'static str {
        NO_DUPLICATE_BATCH
    }

    fn check(&self, h: &History, _s: &StateView) -> Result<(), Violation> {
        let mut stored = BTreeSet::new();
        for event in &h.events {
            let Event::Committed { entries, .. } = event else {
                continue;
            };
            for e in entries {
                if let Some(ps) = e.producer
                    && !stored.insert((e.partition, ps))
                {
                    return violation(
                        NO_DUPLICATE_BATCH,
                        format!(
                            "partition {}: producer {} batch {} stored again at {}",
                            e.partition, ps.producer, ps.seq, e.base
                        ),
                    );
                }
            }
        }
        Ok(())
    }
}

/// Once a batch is acknowledged, every later fetch that reaches its offsets returns its records.
struct AckedRecordsFetchable;

impl Invariant for AckedRecordsFetchable {
    fn name(&self) -> &'static str {
        ACKED_RECORDS_FETCHABLE
    }

    fn check(&self, h: &History, _s: &StateView) -> Result<(), Violation> {
        let mut acked: Vec<(u32, u64, &[u64])> = Vec::new();
        for event in &h.events {
            match event {
                Event::Acked {
                    partition,
                    base,
                    records,
                    ..
                } => acked.push((*partition, *base, records)),
                Event::Fetched {
                    partition,
                    from,
                    records,
                } => {
                    let got: BTreeSet<(u64, u64)> = records.iter().copied().collect();
                    for (_, base, ids) in acked.iter().filter(|a| a.0 == *partition) {
                        for (offset, id) in (*base..).zip(*ids) {
                            if offset >= *from && !got.contains(&(offset, *id)) {
                                return violation(
                                    ACKED_RECORDS_FETCHABLE,
                                    format!(
                                        "partition {partition}: record {id} acknowledged at \
                                         {offset} is missing from a fetch from {from}"
                                    ),
                                );
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// No object is deleted that a commit points at.
struct NoDanglingEntry;

impl Invariant for NoDanglingEntry {
    fn name(&self) -> &'static str {
        NO_DANGLING_ENTRY
    }

    fn check(&self, h: &History, s: &StateView) -> Result<(), Violation> {
        let mut committed: BTreeSet<ObjectKey> = BTreeSet::new();
        let mut deleted: BTreeSet<ObjectKey> = BTreeSet::new();
        for event in &h.events {
            match event {
                Event::Committed { run, seq, .. } => {
                    committed.insert(ObjectKey {
                        run: *run,
                        seq: *seq,
                    });
                }
                Event::ObjectDeleted { key } => {
                    deleted.insert(*key);
                }
                _ => {}
            }
        }
        if let Some(key) = committed.intersection(&deleted).next() {
            return violation(
                NO_DANGLING_ENTRY,
                format!("segment {}/{} was committed and deleted", key.run, key.seq),
            );
        }
        for (partition, entries) in &s.log {
            if let Some(e) = entries.iter().find(|e| !s.objects.contains(&e.object)) {
                return violation(
                    NO_DANGLING_ENTRY,
                    format!(
                        "partition {partition}: entry at {} points at missing {}/{}",
                        e.base, e.object.run, e.object.seq
                    ),
                );
            }
        }
        Ok(())
    }
}

/// A partition's counter, as seen or written, never goes down.
struct HighWatermarkMonotonic;

impl Invariant for HighWatermarkMonotonic {
    fn name(&self) -> &'static str {
        HIGH_WATERMARK_MONOTONIC
    }

    fn check(&self, h: &History, _s: &StateView) -> Result<(), Violation> {
        let mut last: BTreeMap<u32, u64> = BTreeMap::new();
        for event in &h.events {
            let Event::HighWatermark { partition, value } = event else {
                continue;
            };
            let before = last.insert(*partition, *value).unwrap_or(0);
            if *value < before {
                return violation(
                    HIGH_WATERMARK_MONOTONIC,
                    format!("partition {partition}: counter fell from {before} to {value}"),
                );
            }
        }
        Ok(())
    }
}

/// Nothing commits for a run after its fence is written.
struct FencedCommitsAbort;

impl Invariant for FencedCommitsAbort {
    fn name(&self) -> &'static str {
        FENCED_COMMITS_ABORT
    }

    fn check(&self, h: &History, _s: &StateView) -> Result<(), Violation> {
        let mut fenced = BTreeSet::new();
        for event in &h.events {
            match event {
                Event::Fenced { run } => {
                    fenced.insert(*run);
                }
                Event::Committed { run, seq, .. } if fenced.contains(run) => {
                    return violation(
                        FENCED_COMMITS_ABORT,
                        format!("segment {run}/{seq} committed after run {run} was fenced"),
                    );
                }
                _ => {}
            }
        }
        Ok(())
    }
}
