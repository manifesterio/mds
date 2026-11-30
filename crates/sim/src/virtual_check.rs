//! Invariant checks for the virtual log: plain functions of the chain history, the contents of
//! every loglet the chain names, and a ledger of what callers were told.
use crate::{
    Contents, LogletViolation, MemStore, ObserverId, ViolationKind, batch_ids_unique, no_holes,
    nothing_above_seal, single_seal,
};
use pulicat_core::{
    BatchId, Chain, Entry, ExtendResult, LogPos, LogletConfig, LogletId, LogletLayout, Stored,
    StoredChain, VirtualDest, VirtualRead,
};
use std::collections::{BTreeMap, BTreeSet};

/// What callers of the virtual log have been told. The world records each answer as it reaches
/// a caller; the ledger lives outside every node, so a crash loses none of it.
#[derive(Clone, Debug, Default)]
pub struct VirtualLedger {
    acked: Vec<(LogPos, BatchId)>,
    reads: Vec<(LogPos, BatchId)>,
    tails: Vec<(ObserverId, LogPos)>,
    extends: Vec<ExtendTold>,
}

/// One answer to an `Extend` request, with the admin it was told to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtendTold {
    pub admin: u32,
    pub after: LogletId,
    pub new: LogletConfig,
    pub result: ExtendResult,
}

impl VirtualLedger {
    pub fn new() -> Self {
        Self::default()
    }
    /// An append of `batch` was answered `Appended(pos)`.
    pub fn append_told(&mut self, batch: BatchId, pos: LogPos) {
        self.acked.push((pos, batch));
    }
    /// A read was answered; `SegmentEnd` carries no entries.
    pub fn read_told(&mut self, result: &VirtualRead) {
        if let VirtualRead::Entries(entries) = result {
            self.reads
                .extend(entries.iter().map(|(pos, entry)| (*pos, entry.batch())));
        }
    }
    pub fn tail_told(&mut self, observer: ObserverId, tail: LogPos) {
        self.tails.push((observer, tail));
    }
    /// `admin` asked `Extend { after, new }` and was answered `result`.
    pub fn extend_told(
        &mut self,
        admin: u32,
        after: LogletId,
        new: LogletConfig,
        result: ExtendResult,
    ) {
        self.extends.push(ExtendTold {
            admin,
            after,
            new,
            result,
        });
    }
    /// How many answers have been recorded; it changes whenever the ledger does.
    pub fn records(&self) -> usize {
        self.acked
            .len()
            .saturating_add(self.reads.len())
            .saturating_add(self.tails.len())
            .saturating_add(self.extends.len())
    }
    /// Entries returned to readers: (virtual position, batch).
    pub fn reads(&self) -> &[(LogPos, BatchId)] {
        &self.reads
    }
    /// Acknowledged appends: (virtual position, batch).
    pub fn acked(&self) -> &[(LogPos, BatchId)] {
        &self.acked
    }
    pub fn extends(&self) -> &[ExtendTold] {
        &self.extends
    }
}

/// Every distinct chain record seen in the meta store, in the order it was seen.
#[derive(Clone, Debug, Default)]
pub struct ChainHistory {
    records: Vec<StoredChain>,
}

impl ChainHistory {
    pub fn new() -> Self {
        Self::default()
    }
    /// Takes in the record the meta store holds now (`None` before it is created). Adds a
    /// record only when the stored token changed since the last call, so the world can call it
    /// after every event.
    pub fn observe(&mut self, stored: Option<&Stored>) -> Result<(), VirtualViolation> {
        let Some(stored) = stored else { return Ok(()) };
        if self
            .latest()
            .is_some_and(|l| l.version() == stored.version())
        {
            return Ok(());
        }
        let record = StoredChain::from_stored(stored)
            .map_err(|_| fail(VirtualViolationKind::Undecodable, None, None))?;
        self.records.push(record);
        Ok(())
    }
    pub fn records(&self) -> &[StoredChain] {
        &self.records
    }
    pub fn latest(&self) -> Option<&StoredChain> {
        self.records.last()
    }
}

/// The decoded entries of every loglet the latest chain names, for one moment of a run.
#[derive(Clone, Debug)]
pub struct VirtualSnapshot {
    chain: Chain,
    loglets: BTreeMap<LogletId, Contents>,
}

impl VirtualSnapshot {
    pub fn new(chain: Chain) -> Self {
        Self {
            chain,
            loglets: BTreeMap::new(),
        }
    }
    /// Takes in the items of the store that holds the loglet laid out as `layout`.
    pub fn load<'a>(
        &mut self,
        layout: LogletLayout,
        items: impl Iterator<Item = &'a Stored>,
    ) -> Result<(), VirtualViolation> {
        let contents = self
            .loglets
            .entry(layout.id())
            .or_insert_with(|| Contents::new(layout));
        contents
            .refresh(items)
            .map_err(|v| from_loglet(layout.id(), v))
    }
    pub fn chain(&self) -> &Chain {
        &self.chain
    }
    pub fn contents(&self, loglet: LogletId) -> Option<&Contents> {
        self.loglets.get(&loglet)
    }
}

/// The stores of a simulated run: one for the chain record and one per loglet configuration,
/// each a `MemStore`. Two configurations that differ stand for two backends, so extending from
/// one to the other moves the log between stores.
#[derive(Debug)]
pub struct VirtualStores {
    meta: MemStore,
    loglets: BTreeMap<LogletConfig, MemStore>,
}

impl VirtualStores {
    pub fn new(meta: MemStore, loglets: Vec<(LogletConfig, MemStore)>) -> Self {
        Self {
            meta,
            loglets: loglets.into_iter().collect(),
        }
    }
    /// The store a message is for; `None` for the caller and for a configuration the world
    /// does not have.
    pub fn store_for(&mut self, dest: &VirtualDest) -> Option<&mut MemStore> {
        match dest {
            VirtualDest::Caller => None,
            VirtualDest::Meta => Some(&mut self.meta),
            VirtualDest::Loglet(config) => self.loglets.get_mut(config),
        }
    }
    pub fn meta(&self) -> &MemStore {
        &self.meta
    }
    pub fn loglet_store(&self, config: &LogletConfig) -> Option<&MemStore> {
        self.loglets.get(config)
    }
    pub fn configs(&self) -> impl Iterator<Item = &LogletConfig> {
        self.loglets.keys()
    }
    /// How many versions the stores have issued in all; it changes whenever any stored data does.
    pub fn writes(&self) -> u64 {
        self.loglets
            .values()
            .fold(self.meta.writes(), |sum, s| sum.saturating_add(s.writes()))
    }
    /// How many listings in all returned fewer items than they could have.
    pub fn short_pages(&self) -> u64 {
        self.loglets
            .values()
            .fold(self.meta.short_pages(), |sum, s| {
                sum.saturating_add(s.short_pages())
            })
    }
    /// Points `snapshot` at `chain` and brings the contents of every loglet it names up to date,
    /// each from the store of its configuration.
    pub fn refresh(
        &self,
        snapshot: &mut VirtualSnapshot,
        chain: &Chain,
    ) -> Result<(), VirtualViolation> {
        snapshot.chain = chain.clone();
        for seg in chain.segments() {
            let store = self
                .loglets
                .get(seg.config())
                .ok_or_else(|| fail(VirtualViolationKind::Undecodable, Some(seg.loglet()), None))?;
            snapshot.load(
                LogletLayout::new(seg.loglet(), seg.start()),
                store.entries(),
            )?;
        }
        Ok(())
    }
}

/// Which invariant a check found broken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VirtualViolationKind {
    /// A stored record could not be decoded.
    Undecodable,
    /// Chain versions did not strictly increase, or two different chains share a version.
    VersionNotIncreasing,
    /// A newer chain changed, removed or reordered a segment of the older one, or its new tail
    /// does not start where the old tail ended.
    PrefixChanged,
    /// A sealed segment's end differs from the seal position stored in its loglet, or the
    /// loglet has no seal.
    SealMismatch,
    /// A position below a sealed end holds no data entry.
    Unfilled,
    /// One batch id is stored in two places, in one loglet or in two.
    DuplicateBatch,
    /// An acknowledged append is not at its virtual position with the same batch id.
    AckedMoved,
    /// A reader saw an entry that differs from the one stored at that position.
    ReadDisagrees,
    /// An observer saw a tail lower than one it saw before.
    TailRegressed,
    /// An admin was told its extension was in the chain when it is not, or told it was not
    /// when it is.
    ExtendResultWrong,
    /// A single loglet broke one of its own invariants.
    Loglet(ViolationKind),
}

/// A failed check: what broke, in which loglet and at which virtual position, when known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VirtualViolation {
    pub kind: VirtualViolationKind,
    pub loglet: Option<LogletId>,
    pub pos: Option<LogPos>,
}

type VirtualCheck = Result<(), VirtualViolation>;

fn fail(
    kind: VirtualViolationKind,
    loglet: Option<LogletId>,
    pos: Option<LogPos>,
) -> VirtualViolation {
    VirtualViolation { kind, loglet, pos }
}

fn from_loglet(loglet: LogletId, v: LogletViolation) -> VirtualViolation {
    fail(VirtualViolationKind::Loglet(v.kind), Some(loglet), v.pos)
}

/// Chain versions strictly increase over time, by one each time, so no two records share one.
pub fn chain_versions_increase(history: &ChainHistory) -> VirtualCheck {
    for pair in history.records.windows(2) {
        if let [a, b] = pair
            && a.chain().version().next() != Some(b.chain().version())
        {
            return Err(fail(VirtualViolationKind::VersionNotIncreasing, None, None));
        }
    }
    Ok(())
}

/// Between consecutive records the sealed segments stay as they were. The old tail becomes the
/// next sealed segment with the same id, configuration and start, and the new tail starts where
/// it ends.
pub fn chain_prefix_stable(history: &ChainHistory) -> VirtualCheck {
    for pair in history.records.windows(2) {
        let [a, b] = pair else { continue };
        let (a, b) = (a.chain(), b.chain());
        let kept = b.sealed().get(..a.sealed().len()) == Some(a.sealed());
        let added = b.sealed().get(a.sealed().len()..).unwrap_or_default();
        let ok = kept
            && matches!(added, [s] if s.loglet() == a.tail().loglet()
                && s.config() == a.tail().config()
                && s.start() == a.tail().start()
                && s.end() == b.tail().start());
        if !ok {
            return Err(fail(
                VirtualViolationKind::PrefixChanged,
                Some(a.tail().loglet()),
                Some(b.tail().start()),
            ));
        }
    }
    Ok(())
}

/// Each sealed segment's `end` is the position of the one seal marker stored in its loglet.
pub fn sealed_ends_match_seals(snapshot: &VirtualSnapshot) -> VirtualCheck {
    for seg in snapshot.chain.sealed() {
        let seal = snapshot.contents(seg.loglet()).and_then(|c| {
            c.entries()
                .iter()
                .find(|(_, e)| matches!(e, Entry::Seal))
                .map(|(pos, _)| *pos)
        });
        if seal != Some(seg.end()) {
            return Err(fail(
                VirtualViolationKind::SealMismatch,
                Some(seg.loglet()),
                Some(seg.end()),
            ));
        }
    }
    Ok(())
}

/// Every position below a sealed end, in every sealed segment, holds a data entry, so virtual
/// positions run without a gap across segments.
pub fn no_unfilled_below_seals(snapshot: &VirtualSnapshot) -> VirtualCheck {
    for seg in snapshot.chain.sealed() {
        let contents = snapshot.contents(seg.loglet());
        for p in seg.start().get()..seg.end().get() {
            let pos = LogPos::new(p);
            let filled = contents.and_then(|c| c.entries().get(&pos));
            if !matches!(filled, Some(Entry::Data(_))) {
                return Err(fail(
                    VirtualViolationKind::Unfilled,
                    Some(seg.loglet()),
                    Some(pos),
                ));
            }
        }
    }
    Ok(())
}

/// No batch id appears more than once across all loglets.
pub fn batch_ids_unique_across(snapshot: &VirtualSnapshot) -> VirtualCheck {
    let mut seen = BTreeSet::new();
    for (id, contents) in &snapshot.loglets {
        for (pos, entry) in contents.entries() {
            if let Entry::Data(data) = entry
                && !seen.insert(data.batch())
            {
                return Err(fail(
                    VirtualViolationKind::DuplicateBatch,
                    Some(*id),
                    Some(*pos),
                ));
            }
        }
    }
    Ok(())
}

/// The batch stored at a virtual position, found through the chain.
fn batch_at(snapshot: &VirtualSnapshot, pos: LogPos) -> Option<BatchId> {
    let seg = snapshot.chain.locate(pos)?;
    match snapshot.contents(seg.loglet())?.entries().get(&pos) {
        Some(Entry::Data(data)) => Some(data.batch()),
        _ => None,
    }
}

/// Every acknowledged append is stored at its virtual position, in the loglet of the segment
/// that holds that position, with the same batch id. Every entry a reader returned matches too.
pub fn acked_stay_put_virtual(snapshot: &VirtualSnapshot, ledger: &VirtualLedger) -> VirtualCheck {
    let checks = [
        (&ledger.acked, VirtualViolationKind::AckedMoved),
        (&ledger.reads, VirtualViolationKind::ReadDisagrees),
    ];
    for (told, kind) in checks {
        if let Some((pos, _)) = told
            .iter()
            .find(|(pos, batch)| batch_at(snapshot, *pos) != Some(*batch))
        {
            return Err(fail(kind, None, Some(*pos)));
        }
    }
    Ok(())
}

/// For each observer, the tails it saw never decrease.
pub fn virtual_tails_never_decrease(ledger: &VirtualLedger) -> VirtualCheck {
    let mut last: BTreeMap<ObserverId, LogPos> = BTreeMap::new();
    for (observer, tail) in &ledger.tails {
        if last
            .insert(*observer, *tail)
            .is_some_and(|prev| *tail < prev)
        {
            return Err(fail(VirtualViolationKind::TailRegressed, None, Some(*tail)));
        }
    }
    Ok(())
}

/// What each admin was told about its extension agrees with the latest chain: `Extended` and
/// `AlreadyExtended` mean the chain holds it, `Diverged` means it does not.
pub fn extend_results_match_chain(history: &ChainHistory, ledger: &VirtualLedger) -> VirtualCheck {
    let Some(latest) = history.latest() else {
        return Ok(());
    };
    for t in &ledger.extends {
        let holds = latest.chain().holds_extension(t.after, &t.new);
        let ok = match t.result {
            ExtendResult::Extended { .. } | ExtendResult::AlreadyExtended { .. } => holds,
            ExtendResult::Diverged { .. } => !holds,
            ExtendResult::Exhausted => true,
        };
        if !ok {
            return Err(fail(
                VirtualViolationKind::ExtendResultWrong,
                Some(t.after),
                None,
            ));
        }
    }
    Ok(())
}

/// Each loglet's own invariants that need only its contents: no holes, unique batch ids, at
/// most one seal, nothing above the seal.
pub fn loglets_hold(snapshot: &VirtualSnapshot) -> VirtualCheck {
    for (id, contents) in &snapshot.loglets {
        no_holes(contents)
            .and_then(|()| batch_ids_unique(contents))
            .and_then(|()| single_seal(contents))
            .and_then(|()| nothing_above_seal(contents))
            .map_err(|v| from_loglet(*id, v))?;
    }
    Ok(())
}

/// All checks, in order.
pub fn check_virtual(
    history: &ChainHistory,
    snapshot: &VirtualSnapshot,
    ledger: &VirtualLedger,
) -> VirtualCheck {
    chain_versions_increase(history)?;
    chain_prefix_stable(history)?;
    extend_results_match_chain(history, ledger)?;
    sealed_ends_match_seals(snapshot)?;
    no_unfilled_below_seals(snapshot)?;
    batch_ids_unique_across(snapshot)?;
    acked_stay_put_virtual(snapshot, ledger)?;
    virtual_tails_never_decrease(ledger)?;
    loglets_hold(snapshot)
}
