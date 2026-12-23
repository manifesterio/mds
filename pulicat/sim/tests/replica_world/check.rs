//! Invariants over the replica world.
use super::cluster::Cluster;
use super::cluster::{Addr, Msg};
use pulicat_core::Instant;
use pulicat_core::{
    DEDUP_WINDOW, DataEntry, Entry, EntryV, LogPos, LogletLayout, MAX_ENTRY_BYTES, ReplicaId,
    SnapshotReader, StoredChain, decode_entry,
};
use pulicat_sim::{
    ChainHistory, Checker, Event, RefModel, ReplicaSnapshot, ReplicaView, ReplicaViolation,
    ReplicaWatch, TxnIds, Violation, commits_at_most_once, matches_reference, replicas_converge,
};

pub(crate) struct Invariants {
    history: ChainHistory,
    /// The committed log, in position order, read from the stores.
    log: Vec<(LogPos, DataEntry)>,
    watch: ReplicaWatch,
    /// Stores, ledger and applied positions at the last check.
    last: Option<(u64, usize, Vec<(ReplicaId, LogPos)>)>,
    events: u64,
    /// The largest stored entry, in bytes.
    largest: usize,
    /// The id of the last published snapshot whose object was checked.
    verified: Option<pulicat_core::SnapshotId>,
    /// How many of the world's loads were checked.
    loads_seen: usize,
}

fn violated(v: ReplicaViolation) -> Violation {
    Violation(format!("{:?} at {:?} pos {:?}", v.kind, v.replica, v.pos))
}

impl Invariants {
    pub(crate) fn new() -> Self {
        Self {
            history: ChainHistory::new(),
            log: Vec::new(),
            watch: ReplicaWatch::new(DEDUP_WINDOW, TxnIds::Unique),
            last: None,
            events: 0,
            largest: 0,
            verified: None,
            loads_seen: 0,
        }
    }

    /// The state of the reference model with every entry below `covers` applied; the log read so
    /// far must reach that far.
    fn model_at(&self, covers: LogPos) -> Result<RefModel, Violation> {
        if covers.get() > self.log.len() as u64 {
            return Err(Violation(format!(
                "a state covers {covers:?} but only {} entries were committed",
                self.log.len()
            )));
        }
        Ok(RefModel::replay(&self.log, covers, DEDUP_WINDOW))
    }

    /// The chain's published snapshot, once per snapshot: its object exists and is complete, is
    /// as large as the manifest says, decodes, and holds the reference model's state at the
    /// position it covers. Publishing before the upload completed fails the first of these.
    fn check_published(&mut self, world: &Cluster) -> Result<(), Violation> {
        let Some(m) = self
            .history
            .latest()
            .and_then(|c| c.chain().snapshot().cloned())
        else {
            return Ok(());
        };
        if self.verified == Some(m.id()) {
            return Ok(());
        }
        let Some(parts) = world.snapshot_parts(m.id(), m.at()) else {
            return Err(Violation(format!(
                "snapshot {:?} is published but its object is not complete in the store",
                m.id()
            )));
        };
        let bytes: usize = parts.iter().map(Vec::len).sum();
        if bytes as u64 != m.bytes() || parts.len() as u64 != u64::from(m.parts()) {
            return Err(Violation(format!(
                "snapshot {:?}: manifest says {} bytes in {} parts, the object has {bytes} in {}",
                m.id(),
                m.bytes(),
                m.parts(),
                parts.len()
            )));
        }
        let mut reader = SnapshotReader::new(&m);
        for part in parts {
            reader
                .push(part)
                .map_err(|e| Violation(format!("snapshot {:?} part: {e:?}", m.id())))?;
        }
        let kv = reader
            .finish()
            .map_err(|e| Violation(format!("snapshot {:?}: {e:?}", m.id())))?;
        if kv.applied() != m.covers() || !self.model_at(m.covers())?.agrees(&kv) {
            return Err(Violation(format!(
                "snapshot {:?} differs from the reference model at {:?}",
                m.id(),
                m.covers()
            )));
        }
        self.verified = Some(m.id());
        Ok(())
    }

    /// Every state a replica started from because of a snapshot equals the reference model's
    /// state at the position the snapshot covers.
    fn check_loads(&mut self, world: &Cluster) -> Result<(), Violation> {
        for load in world.loads().iter().skip(self.loads_seen) {
            if load.state.applied() != load.covers
                || !self.model_at(load.covers)?.agrees(&load.state)
            {
                return Err(Violation(format!(
                    "replica {:?} started from a state that differs from the model at {:?}",
                    load.replica, load.covers
                )));
            }
        }
        self.loads_seen = world.loads().len();
        Ok(())
    }

    /// Reads the committed entries the stores hold beyond those already known: from position
    /// zero, each entry from the loglet the latest chain assigns its position to, stopping at
    /// the first position with no data entry.
    fn refresh_log(&mut self, world: &Cluster) -> Result<(), Violation> {
        self.history
            .observe(world.chain_stored())
            .map_err(|v| Violation(format!("{v:?}")))?;
        let Some(chain) = self.history.latest().map(StoredChain::chain) else {
            return Ok(());
        };
        loop {
            let next = LogPos::new(u64::try_from(self.log.len()).unwrap_or(0));
            if next < chain.first_readable() {
                return Err(Violation(format!(
                    "the chain no longer reads below {:?} but the log was read only to {next:?}",
                    chain.first_readable()
                )));
            }
            let Some(seg) = chain.locate(next) else { break };
            let slot = LogletLayout::new(seg.loglet(), seg.start()).slot_key(next);
            let item = world.peek_slot(seg.config(), &slot);
            let Some(item) = item else { break };
            let bytes = item.value().as_bytes();
            if bytes.len() > MAX_ENTRY_BYTES {
                return Err(Violation(format!(
                    "entry at {next:?} holds {} bytes",
                    bytes.len()
                )));
            }
            self.largest = self.largest.max(bytes.len());
            match decode_entry(bytes) {
                Ok(EntryV::V1(Entry::Data(data))) => self.log.push((next, data)),
                Ok(EntryV::V1(Entry::Seal)) => break,
                Err(_) => return Err(Violation(format!("undecodable entry at {next:?}"))),
            }
        }
        Ok(())
    }

    fn views(world: &Cluster) -> Vec<ReplicaView<'_>> {
        world.replica_views()
    }

    /// The checks that look at whole logs and ledgers, which are too slow to run on every event.
    pub(crate) fn log_len(&self) -> usize {
        self.log.len()
    }

    pub(crate) fn log(&self) -> &[(LogPos, DataEntry)] {
        &self.log
    }

    pub(crate) fn watch_stats(&self) -> pulicat_sim::RefStats {
        self.watch.stats()
    }

    pub(crate) fn largest(&self) -> usize {
        self.largest
    }

    pub(crate) fn latest(&self) -> Option<&StoredChain> {
        self.history.latest()
    }

    pub(crate) fn full(&self, world: &Cluster) -> Result<(), ReplicaViolation> {
        let mut snapshot = ReplicaSnapshot::new(&self.log, DEDUP_WINDOW);
        for view in Self::views(world) {
            snapshot.add_view(view);
        }
        matches_reference(&snapshot, world.ledger())?;
        commits_at_most_once(&snapshot, world.ledger())?;
        replicas_converge(&snapshot)
    }
}

impl Checker<Cluster> for Invariants {
    fn check(
        &mut self,
        world: &Cluster,
        _: &Event<Msg, Addr>,
        _: Instant,
    ) -> Result<(), Violation> {
        if let Some(r) = world.bad_extend() {
            return Err(Violation(format!("admin extend answered {r:?}")));
        }
        if let Some(what) = world.unsafe_note() {
            return Err(Violation(what.clone()));
        }
        world.ledger().answered_once().map_err(violated)?;
        self.events += 1;
        let writes = world.store_writes();
        let applied = world.replica_applied();
        let now = (writes, world.ledger().records(), applied);
        let periodic = self.events.is_multiple_of(2048);
        let prev = self.last.replace(now.clone());
        if prev.as_ref().is_none_or(|p| p.0 != writes) {
            self.refresh_log(world)?;
            self.check_published(world)?;
        }
        self.check_loads(world)?;
        let applied_moved = prev.as_ref().map(|p| &p.2) != Some(&now.2);
        if prev.as_ref() == Some(&now) && !periodic {
            return Ok(());
        }
        let views = Self::views(world);
        self.watch
            .check(&self.log, &views, world.ledger())
            .map_err(violated)?;
        if periodic {
            self.full(world).map_err(violated)?;
        } else if applied_moved {
            let mut snapshot = ReplicaSnapshot::new(&self.log, DEDUP_WINDOW);
            for v in &views {
                snapshot.add_view(*v);
            }
            replicas_converge(&snapshot).map_err(violated)?;
        }
        Ok(())
    }
}
