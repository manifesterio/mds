//! Checks that need no running server: each takes plain data (a chain, a list of deleted keys,
//! the objects of the snapshot store, a history) and says whether an invariant holds, so each
//! can be tried on hand-made inputs.
use crate::history::{Event, Outcome, Violation};
use pulicat_core::{
    Chain, DEDUP_WINDOW, DataEntry, DecodeError, GarbageItem, LogPos, LogletId, SnapshotId,
    SnapshotManifest, SnapshotReader, StoreKey, decode_chain,
};
use pulicat_sim::RefModel;
use std::collections::BTreeMap;

/// How long after the faults end a call has to find a server that answers it.
pub const SETTLE_MS: u64 = 3_000;

/// A call that is still unanswered this long after the faults ended is lost.
pub const PATIENCE_MS: u64 = 60_000;

/// Every chain record the meta store ever held, oldest first.
#[derive(Clone, Debug, Default)]
pub struct ChainHistory(Vec<Chain>);

impl ChainHistory {
    pub fn new(chains: Vec<Chain>) -> Self {
        Self(chains)
    }

    /// Decodes the values the meta store held under the chain key, oldest first.
    pub fn from_values(values: &[Vec<u8>]) -> Result<Self, DecodeError> {
        values
            .iter()
            .map(|v| decode_chain(v))
            .collect::<Result<_, _>>()
            .map(Self)
    }

    pub fn chains(&self) -> &[Chain] {
        &self.0
    }

    /// The span of every loglet the chain ever listed: its first position and, once it was
    /// sealed, its end. A later chain's view of a loglet replaces an earlier one's.
    pub fn segments(&self) -> BTreeMap<LogletId, (LogPos, Option<LogPos>)> {
        let mut spans = BTreeMap::new();
        for chain in &self.0 {
            for seg in chain.segments() {
                spans.insert(seg.loglet(), (seg.start(), seg.end()));
            }
        }
        spans
    }

    /// Every snapshot the chain ever published.
    pub fn manifests(&self) -> BTreeMap<SnapshotId, SnapshotManifest> {
        let mut found = BTreeMap::new();
        for chain in &self.0 {
            if let Some(m) = chain.snapshot() {
                found.insert(m.id(), m.clone());
            }
        }
        found
    }
}

/// Garbage the chain lists, as a deletion names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Item {
    Loglet(LogletId),
    Snapshot(SnapshotId),
}

/// The keys a loglet delete removed must not belong to a loglet the chain still lists.
pub fn check_delete(chain: &Chain, deleted: &[StoreKey]) -> Result<(), Violation> {
    let listed: Vec<LogletId> = chain
        .segments()
        .map(pulicat_core::SegmentRef::loglet)
        .collect();
    for key in deleted {
        if let Some((loglet, pos)) = key.slot()
            && listed.contains(&loglet)
        {
            return Err(Violation::new(
                "trim_referenced",
                format!(
                    "a delete removed position {pos:?} of loglet {}, which chain version {} lists",
                    loglet.get(),
                    chain.version().get()
                ),
            ));
        }
    }
    Ok(())
}

/// A snapshot delete must not remove the published snapshot.
pub fn check_snapshot_delete(chain: &Chain, deleted: SnapshotId) -> Result<(), Violation> {
    match chain.snapshot() {
        Some(m) if m.id() == deleted => Err(Violation::new(
            "trim_referenced",
            format!(
                "a delete removed snapshot {}, which chain version {} publishes",
                deleted.get(),
                chain.version().get()
            ),
        )),
        _ => Ok(()),
    }
}

/// An item may be deleted only once the chain lists it as garbage marked for deletion, and its
/// grace period has passed on the true clock. An item the chain no longer lists was deleted
/// before, and deleting it again is harmless.
pub fn check_grace(chain: &Chain, item: Item, now_ms: u64, grace_ms: u64) -> Result<(), Violation> {
    let named = |g: &&pulicat_core::Garbage| match (g.item(), item) {
        (GarbageItem::Loglet(s), Item::Loglet(id)) => s.loglet() == id,
        (GarbageItem::Snapshot { id, .. }, Item::Snapshot(want)) => *id == want,
        _ => false,
    };
    let Some(garbage) = chain.garbage().iter().find(named) else {
        return Ok(());
    };
    let ripe = garbage.since().get().saturating_add(grace_ms);
    if !garbage.deleting() {
        return Err(Violation::new(
            "trim_grace",
            format!("{item:?} was deleted before the chain marked it"),
        ));
    }
    if now_ms < ripe {
        return Err(Violation::new(
            "trim_grace",
            format!("{item:?} was deleted at {now_ms} ms, before its grace ended at {ripe} ms"),
        ));
    }
    Ok(())
}

/// The calls of a snapshot upload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Call {
    Begin,
    PutPart,
    Complete,
}

/// Watches the calls one server process makes to the snapshot store: one upload at a time, and
/// one `put_part` at a time within it.
#[derive(Debug, Default)]
pub struct UploadTracker {
    /// The upload most recently begun.
    latest: Option<SnapshotId>,
    /// Calls in flight, by upload.
    calls: BTreeMap<SnapshotId, u32>,
    /// Part uploads in flight, by upload.
    parts: BTreeMap<SnapshotId, u32>,
}

fn bump(map: &mut BTreeMap<SnapshotId, u32>, id: SnapshotId) -> u32 {
    let count = map.entry(id).or_default();
    let before = *count;
    *count = count.saturating_add(1);
    before
}

impl UploadTracker {
    /// A call of upload `id` starts. The call is counted even when it is flagged, so `exit`
    /// balances it.
    pub fn enter(&mut self, call: Call, id: SnapshotId) -> Result<(), Violation> {
        let others = self.calls.iter().any(|(other, n)| *other != id && *n > 0);
        bump(&mut self.calls, id);
        let parts_before = if call == Call::PutPart {
            bump(&mut self.parts, id)
        } else {
            0
        };
        let gate = |what: String| Err(Violation::new("snapshot_gate", what));
        if call == Call::Begin {
            self.latest = Some(id);
            if others {
                return gate(format!(
                    "upload {} began while another was in a call",
                    id.get()
                ));
            }
        } else if self.latest.is_some_and(|latest| latest != id) {
            return gate(format!(
                "{call:?} of upload {} after upload {} began",
                id.get(),
                self.latest.map_or(0, SnapshotId::get)
            ));
        }
        if parts_before > 0 {
            return Err(Violation::new(
                "put_part_in_flight",
                format!("two parts of upload {} were in flight at once", id.get()),
            ));
        }
        Ok(())
    }

    /// A call of upload `id` ends or is dropped.
    pub fn exit(&mut self, call: Call, id: SnapshotId) {
        if let Some(n) = self.calls.get_mut(&id) {
            *n = n.saturating_sub(1);
        }
        if call == Call::PutPart
            && let Some(n) = self.parts.get_mut(&id)
        {
            *n = n.saturating_sub(1);
        }
    }
}

/// Every published snapshot object must hold exactly the state of the log below the position it
/// covers.
pub fn check_snapshot_contents(
    history: &ChainHistory,
    objects: &BTreeMap<SnapshotId, Vec<Vec<u8>>>,
    log: &[(LogPos, DataEntry)],
) -> Result<(), Violation> {
    let fail = |id: SnapshotId, what: String| {
        Err(Violation::new(
            "snapshot_contents",
            format!("snapshot {}: {what}", id.get()),
        ))
    };
    for (id, manifest) in history.manifests() {
        let Some(parts) = objects.get(&id) else {
            return fail(id, "published, but no such object was completed".to_owned());
        };
        let covers = manifest.covers();
        if usize::try_from(covers.get()).is_ok_and(|c| c > log.len()) {
            return fail(
                id,
                format!("covers {covers:?}, past the {} entries logged", log.len()),
            );
        }
        let mut reader = SnapshotReader::new(&manifest);
        for part in parts {
            if let Err(e) = reader.push(part) {
                return fail(id, format!("a part cannot be decoded: {e:?}"));
            }
        }
        let kv = match reader.finish() {
            Ok(kv) => kv,
            Err(e) => return fail(id, format!("the object does not match its manifest: {e:?}")),
        };
        if !RefModel::replay(log, covers, DEDUP_WINDOW).agrees(&kv) {
            return fail(
                id,
                format!("does not hold the state of the log below {covers:?}"),
            );
        }
    }
    Ok(())
}

/// The calls that are not for an application key: the admin calls.
fn is_admin(event: &Event) -> bool {
    matches!(event.op, "extend" | "snapshot" | "trim")
}

/// Calls that ended without an answer after the faults healed: a call that began after the
/// servers had time to settle, or one that was still waiting when patience ran out.
pub fn check_answered(history: &[Event], heal_ms: u64) -> Vec<Violation> {
    history
        .iter()
        .filter(|event| !is_admin(event))
        .filter(|event| match event.outcome {
            Outcome::Failed(_) => {
                event.start_ms >= heal_ms.saturating_add(SETTLE_MS)
                    || event.end_ms >= heal_ms.saturating_add(PATIENCE_MS)
            }
            Outcome::Unknown => event.start_ms >= heal_ms.saturating_add(SETTLE_MS),
            _ => false,
        })
        .map(|event| Violation::new("answered", format!("{event:?}")))
        .collect()
}

/// Every server must be serving once the faults have healed.
pub fn check_serving(serving: &BTreeMap<u64, bool>) -> Result<(), Violation> {
    match serving.iter().find(|(_, up)| !**up) {
        Some((host, _)) => Err(Violation::new(
            "available",
            format!("server {host} is not serving after the faults healed"),
        )),
        None => Ok(()),
    }
}

/// Whether `source` creates an unbounded channel.
pub fn uses_unbounded_channel(source: &str) -> bool {
    source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .any(|line| {
            line.contains("unbounded_channel")
                || line.contains("UnboundedSender")
                || line.contains("UnboundedReceiver")
        })
}
