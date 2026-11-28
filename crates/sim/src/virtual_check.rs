//! Invariant checks for the virtual log: plain functions of the chain history, the contents of
//! every loglet the chain names, and a ledger of what callers were told.
#![allow(unused_variables, clippy::needless_pass_by_value)]
use crate::{Contents, MemStore, ObserverId, ViolationKind};
use pulicat_core::{
    BatchId, Chain, ExtendResult, LogPos, LogletConfig, LogletId, LogletLayout, Stored,
    StoredChain, VirtualDest, VirtualRead,
};
use std::collections::BTreeMap;

/// What callers of the virtual log have been told. The world records each answer as it reaches
/// a caller; the ledger lives outside every node, so a crash loses none of it.
#[derive(Clone, Debug, Default)]
pub struct VirtualLedger {
    acked: Vec<(LogPos, BatchId)>,
    reads: Vec<(LogPos, BatchId)>,
    tails: Vec<(ObserverId, LogPos)>,
    extends: Vec<(LogletId, ExtendResult)>,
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
    /// An `Extend { after, .. }` was answered.
    pub fn extend_told(&mut self, after: LogletId, result: ExtendResult) {
        self.extends.push((after, result));
    }
    /// Acknowledged appends: (virtual position, batch).
    pub fn acked(&self) -> &[(LogPos, BatchId)] {
        &self.acked
    }
    pub fn extends(&self) -> &[(LogletId, ExtendResult)] {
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
        todo!()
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
        todo!()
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
    /// Decodes the contents of every loglet that `chain` names, each from the store of its
    /// configuration.
    pub fn snapshot(&self, chain: &Chain) -> Result<VirtualSnapshot, VirtualViolation> {
        todo!()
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

/// Chain versions strictly increase over time, and no two records share a version.
pub fn chain_versions_increase(history: &ChainHistory) -> VirtualCheck {
    todo!()
}

/// Between consecutive records the sealed segments stay as they were. The old tail either
/// becomes the next sealed segment with the same id, configuration and start, or, when it held
/// no data, is replaced by a tail that starts at the same position.
pub fn chain_prefix_stable(history: &ChainHistory) -> VirtualCheck {
    todo!()
}

/// Each sealed segment's `end` is the position of the one seal marker stored in its loglet.
pub fn sealed_ends_match_seals(snapshot: &VirtualSnapshot) -> VirtualCheck {
    todo!()
}

/// Every position below a sealed end, in every sealed segment, holds a data entry, so virtual
/// positions run without a gap across segments.
pub fn no_unfilled_below_seals(snapshot: &VirtualSnapshot) -> VirtualCheck {
    todo!()
}

/// No batch id appears more than once across all loglets.
pub fn batch_ids_unique_across(snapshot: &VirtualSnapshot) -> VirtualCheck {
    todo!()
}

/// Every acknowledged append is stored at its virtual position, in the loglet of the segment
/// that holds that position, with the same batch id. Every entry a reader returned matches too.
pub fn acked_stay_put_virtual(snapshot: &VirtualSnapshot, ledger: &VirtualLedger) -> VirtualCheck {
    todo!()
}

/// For each observer, the tails it saw never decrease.
pub fn virtual_tails_never_decrease(ledger: &VirtualLedger) -> VirtualCheck {
    todo!()
}

/// Each loglet's own invariants that need only its contents: no holes, unique batch ids, at
/// most one seal, nothing above the seal.
pub fn loglets_hold(snapshot: &VirtualSnapshot) -> VirtualCheck {
    todo!()
}

/// All checks, in order.
pub fn check_virtual(
    history: &ChainHistory,
    snapshot: &VirtualSnapshot,
    ledger: &VirtualLedger,
) -> VirtualCheck {
    chain_versions_increase(history)?;
    chain_prefix_stable(history)?;
    sealed_ends_match_seals(snapshot)?;
    no_unfilled_below_seals(snapshot)?;
    batch_ids_unique_across(snapshot)?;
    acked_stay_put_virtual(snapshot, ledger)?;
    virtual_tails_never_decrease(ledger)?;
    loglets_hold(snapshot)
}
