//! Invariant checks for a loglet: plain functions of the entries in the store and a ledger of
//! what callers were told. The ledger lives outside every node, so a crash loses none of it.
use pulicat_core::{
    AppendResult, BatchId, Entry, EntryV, LogPos, LogletLayout, ReadResult, SealResult, Stored,
    Tail, decode_entry,
};
use std::collections::{BTreeMap, BTreeSet};

/// Names one observer (for example one client) so tails can be checked per observer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ObserverId(pub u32);

/// What callers have been told. The world records each answer as it reaches a caller.
#[derive(Clone, Debug, Default)]
pub struct Ledger {
    acked: Vec<(LogPos, BatchId)>,
    rejected: Vec<BatchId>,
    seals: Vec<LogPos>,
    tails: Vec<(ObserverId, Tail)>,
    reads: Vec<(LogPos, BatchId)>,
}

impl Ledger {
    pub fn new() -> Self {
        Self::default()
    }
    /// An append of `batch` was answered with `result`.
    pub fn append_told(&mut self, batch: BatchId, result: AppendResult) {
        match result {
            AppendResult::Appended(pos) => self.acked.push((pos, batch)),
            AppendResult::Sealed { end } => {
                self.rejected.push(batch);
                self.seals.push(end);
            }
            AppendResult::PastBound => self.rejected.push(batch),
        }
    }
    pub fn seal_told(&mut self, result: SealResult) {
        let SealResult::Sealed { end } = result;
        self.seals.push(end);
    }
    pub fn tail_told(&mut self, observer: ObserverId, tail: Tail) {
        if let Tail::Sealed { end } = tail {
            self.seals.push(end);
        }
        self.tails.push((observer, tail));
    }
    pub fn read_told(&mut self, result: &ReadResult) {
        match result {
            ReadResult::Entries(entries) => self
                .reads
                .extend(entries.iter().map(|(pos, entry)| (*pos, entry.batch()))),
            ReadResult::Sealed { end } => self.seals.push(*end),
        }
    }
    /// How many answers have been recorded; it changes whenever the ledger does.
    pub fn records(&self) -> usize {
        [
            self.acked.len(),
            self.rejected.len(),
            self.seals.len(),
            self.tails.len(),
            self.reads.len(),
        ]
        .iter()
        .fold(0, |sum: usize, n| sum.saturating_add(*n))
    }
    /// Seal positions told to callers.
    pub fn seals(&self) -> &[LogPos] {
        &self.seals
    }
    /// Acknowledged appends: (position, batch).
    pub fn acked(&self) -> &[(LogPos, BatchId)] {
        &self.acked
    }
}

/// The decoded entries of one loglet. `refresh` decodes only items that are new or changed.
#[derive(Clone, Debug)]
pub struct Contents {
    layout: LogletLayout,
    raw: BTreeMap<pulicat_core::StoreKey, Stored>,
    entries: BTreeMap<LogPos, Entry>,
}

impl Contents {
    pub fn new(layout: LogletLayout) -> Self {
        Self {
            layout,
            raw: BTreeMap::new(),
            entries: BTreeMap::new(),
        }
    }

    /// Takes in the store's current items; keys of other loglets are ignored.
    pub fn refresh<'a>(
        &mut self,
        items: impl Iterator<Item = &'a Stored>,
    ) -> Result<(), LogletViolation> {
        for item in items {
            let Some(pos) = self.layout.pos_of(item.key()) else {
                continue;
            };
            if self.raw.get(item.key()) == Some(item) {
                continue;
            }
            match decode_entry(item.value().as_bytes()) {
                Ok(EntryV::V1(entry)) => self.entries.insert(pos, entry),
                Err(_) => {
                    return Err(LogletViolation {
                        kind: ViolationKind::Undecodable,
                        pos: Some(pos),
                    });
                }
            };
            self.raw.insert(item.key().clone(), item.clone());
        }
        Ok(())
    }

    /// The batch of the data entry at `pos`; `None` when the position is empty or holds a seal.
    pub fn batch_at(&self, pos: LogPos) -> Option<BatchId> {
        match self.entries.get(&pos) {
            Some(Entry::Data(data)) => Some(data.batch()),
            _ => None,
        }
    }

    /// Every data entry's position and batch, lowest position first.
    pub fn data_batches(&self) -> impl Iterator<Item = (LogPos, BatchId)> + '_ {
        self.entries.iter().filter_map(|(pos, entry)| match entry {
            Entry::Data(data) => Some((*pos, data.batch())),
            Entry::Seal => None,
        })
    }

    /// The positions of all seal markers, lowest first.
    pub fn seals(&self) -> Vec<LogPos> {
        self.entries
            .iter()
            .filter(|(_, e)| matches!(e, Entry::Seal))
            .map(|(pos, _)| *pos)
            .collect()
    }

    /// The first empty position that has a stored position above it, counting from the loglet's
    /// start.
    pub fn first_hole(&self) -> Option<LogPos> {
        let mut expected = self.layout.start();
        for pos in self.entries.range(expected..).map(|(pos, _)| *pos) {
            if pos != expected {
                return Some(expected);
            }
            expected = LogPos::new(expected.get().saturating_add(1));
        }
        None
    }

    /// The second stored position at or above `end`: the first one that is past a seal at `end`.
    pub fn first_stored_above(&self, end: LogPos) -> Option<LogPos> {
        self.entries.range(end..).nth(1).map(|(pos, _)| *pos)
    }
}

/// Which invariant a check found broken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ViolationKind {
    Undecodable,
    /// An acknowledged append is missing, moved or holds a different batch.
    AckedLost,
    /// A reader saw an entry that differs from the one in the store.
    ReadersDisagree,
    /// A position is empty although a higher one is written.
    Hole,
    /// An observer saw a tail lower than one it saw before.
    TailRegressed,
    /// One batch id is stored at two positions.
    DuplicateBatch,
    /// An entry exists above the seal position.
    WrittenAfterSeal,
    /// Callers were told different seal positions, or one that is not where the seal is stored.
    SealDisagree,
    /// More than one seal marker exists.
    MultipleSeals,
    /// An append answered `Sealed` or `PastBound` is nevertheless in the loglet.
    RejectedPresent,
}

/// A failed check: what broke, and the position involved when there is one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogletViolation {
    pub kind: ViolationKind,
    pub pos: Option<LogPos>,
}

type Check = Result<(), LogletViolation>;

fn fail(kind: ViolationKind, pos: Option<LogPos>) -> Check {
    Err(LogletViolation { kind, pos })
}

/// Every acknowledged append is at its position with the same batch id.
pub fn acked_stay_put(contents: &Contents, ledger: &Ledger) -> Check {
    match ledger
        .acked
        .iter()
        .find(|(pos, batch)| contents.batch_at(*pos) != Some(*batch))
    {
        Some((pos, _)) => fail(ViolationKind::AckedLost, Some(*pos)),
        None => Ok(()),
    }
}

/// Every entry a reader returned matches the store at that position.
pub fn readers_agree(contents: &Contents, ledger: &Ledger) -> Check {
    match ledger
        .reads
        .iter()
        .find(|(pos, batch)| contents.batch_at(*pos) != Some(*batch))
    {
        Some((pos, _)) => fail(ViolationKind::ReadersDisagree, Some(*pos)),
        None => Ok(()),
    }
}

/// Every position from the loglet's start up to the highest stored one is filled.
pub fn no_holes(contents: &Contents) -> Check {
    match contents.first_hole() {
        Some(pos) => fail(ViolationKind::Hole, Some(pos)),
        None => Ok(()),
    }
}

/// For each observer, the tails it saw never decrease, and a sealed tail never reopens.
pub fn tails_never_decrease(ledger: &Ledger) -> Check {
    let mut last: BTreeMap<ObserverId, (u64, Option<u64>)> = BTreeMap::new();
    for (observer, tail) in &ledger.tails {
        let (value, sealed) = match tail {
            Tail::Open { next } => (next.get(), None),
            Tail::Sealed { end } => (end.get(), Some(end.get())),
        };
        let (prev, prev_sealed) = last.get(observer).copied().unwrap_or((0, None));
        if value < prev || (prev_sealed.is_some() && sealed != prev_sealed) {
            return fail(ViolationKind::TailRegressed, Some(LogPos::new(value)));
        }
        last.insert(*observer, (value, sealed));
    }
    Ok(())
}

/// No batch id is stored twice.
pub fn batch_ids_unique(contents: &Contents) -> Check {
    let mut seen = BTreeSet::new();
    for (pos, batch) in contents.data_batches() {
        if !seen.insert(batch) {
            return fail(ViolationKind::DuplicateBatch, Some(pos));
        }
    }
    Ok(())
}

/// At most one seal marker exists.
pub fn single_seal(contents: &Contents) -> Check {
    match contents.seals().get(1) {
        Some(pos) => fail(ViolationKind::MultipleSeals, Some(*pos)),
        None => Ok(()),
    }
}

/// Nothing is stored above the seal position.
pub fn nothing_above_seal(contents: &Contents) -> Check {
    if let Some(end) = contents.seals().first()
        && let Some(pos) = contents.first_stored_above(*end)
    {
        return fail(ViolationKind::WrittenAfterSeal, Some(pos));
    }
    Ok(())
}

/// Every seal position told to any caller (sealer, writer or reader) is the one position where
/// the seal is stored.
pub fn seal_agreement(contents: &Contents, ledger: &Ledger) -> Check {
    let stored = contents.seals().first().copied();
    match ledger.seals.iter().find(|told| Some(**told) != stored) {
        Some(told) => fail(ViolationKind::SealDisagree, Some(*told)),
        None => Ok(()),
    }
}

/// No append answered `Sealed` or `PastBound` is in the loglet.
pub fn rejected_absent(contents: &Contents, ledger: &Ledger) -> Check {
    let rejected: BTreeSet<&BatchId> = ledger.rejected.iter().collect();
    for (pos, batch) in contents.data_batches() {
        if rejected.contains(&batch) {
            return fail(ViolationKind::RejectedPresent, Some(pos));
        }
    }
    Ok(())
}

/// All checks, in order.
pub fn check_all(contents: &Contents, ledger: &Ledger) -> Check {
    acked_stay_put(contents, ledger)?;
    readers_agree(contents, ledger)?;
    no_holes(contents)?;
    tails_never_decrease(ledger)?;
    batch_ids_unique(contents)?;
    single_seal(contents)?;
    nothing_above_seal(contents)?;
    seal_agreement(contents, ledger)?;
    rejected_absent(contents, ledger)
}
