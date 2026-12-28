//! The chain: the meta-store record listing a virtual table's loglets.
use crate::{
    BucketName, ChainVersion, KeyPrefix, LogPos, LogletId, SnapshotChecksum, SnapshotId, TableName,
    WallTime,
};

/// Where one loglet lives. Exhaustive: a new backend is a compile error until handled.
/// Ordered so a driver can keep one backend client per configuration in a map.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub enum LogletConfig {
    S3 {
        bucket: BucketName,
        prefix: KeyPrefix,
    },
    Dynamo {
        table: TableName,
    },
    Postgres {
        table: TableName,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChainError {
    /// A sealed segment ends before it starts.
    EndBeforeStart,
    /// A segment does not start where the previous one ended.
    Gap,
    /// The next chain version or loglet id does not fit in 64 bits.
    Exhausted,
    /// There is no snapshot and the first segment does not start at position 0.
    FirstNotAtZero,
    /// There is a snapshot and the first segment starts after the position it covers.
    FirstAfterSnapshot,
}

/// Where a snapshot object lives: an S3 bucket and a key prefix. The adapter derives the object
/// key from the prefix, the virtual table and the snapshot id.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct SnapshotLocation {
    pub bucket: BucketName,
    pub prefix: KeyPrefix,
}

/// A published snapshot: the state after applying every position below `covers`, stored as one
/// object of `bytes` bytes written in `parts` parts.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SnapshotManifest {
    id: SnapshotId,
    covers: LogPos,
    at: SnapshotLocation,
    bytes: u64,
    parts: u32,
    checksum: SnapshotChecksum,
}

impl SnapshotManifest {
    pub fn new(
        id: SnapshotId,
        covers: LogPos,
        at: SnapshotLocation,
        bytes: u64,
        parts: u32,
        checksum: SnapshotChecksum,
    ) -> Self {
        Self {
            id,
            covers,
            at,
            bytes,
            parts,
            checksum,
        }
    }
    pub fn id(&self) -> SnapshotId {
        self.id
    }
    /// The snapshot holds the effect of every position below this one.
    pub fn covers(&self) -> LogPos {
        self.covers
    }
    pub fn at(&self) -> &SnapshotLocation {
        &self.at
    }
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
    pub fn parts(&self) -> u32 {
        self.parts
    }
    /// The CRC-64/NVME of the whole object.
    pub fn checksum(&self) -> SnapshotChecksum {
        self.checksum
    }
}

/// Something the chain no longer needs and that waits to be deleted from storage.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum GarbageItem {
    /// A loglet that left the chain's segment list.
    Loglet(SealedSegment),
    /// A snapshot object that is no longer the published one, or never got published.
    Snapshot {
        id: SnapshotId,
        at: SnapshotLocation,
    },
}

/// The `since` of garbage whose wait has not started, a time in the year 2109. A server that does
/// not know this value never finds such an item ripe, and it takes no more room in the record than
/// a real time.
const NOT_STARTED: WallTime = WallTime::new(0x3ff_ffff_ffff);

/// A [`GarbageItem`] with the time its wait started and whether its deletion has started.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Garbage {
    item: GarbageItem,
    since: WallTime,
    deleting: bool,
}

impl Garbage {
    pub fn new(item: GarbageItem, since: WallTime, deleting: bool) -> Self {
        Self {
            item,
            since,
            deleting,
        }
    }
    /// `item`, whose wait has not started.
    fn fresh(item: GarbageItem) -> Self {
        Self::new(item, NOT_STARTED, false)
    }
    pub fn item(&self) -> &GarbageItem {
        &self.item
    }
    /// The store time from which the item waits; see [`Chain::stamped`].
    pub fn since(&self) -> WallTime {
        self.since
    }
    /// True once a deletion of the item has been recorded as started.
    pub fn deleting(&self) -> bool {
        self.deleting
    }
}

/// What publishing a snapshot did to the chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Publish {
    /// The chain to write: the snapshot is now the published one.
    Next(Chain),
    /// The chain already publishes this snapshot; nothing to write.
    Done,
    /// The chain no longer lists the attempt; the object is garbage and nothing is published.
    Abandoned,
    /// The chain publishes a snapshot that covers at least as much; nothing is published.
    Superseded,
}

/// A closed loglet covering the data positions `start..end` (end exclusive). A loglet sealed
/// before anything was written has `start == end` and covers nothing.
///
/// The loglet's seal marker is stored inside that loglet at key `end`, which belongs to the
/// loglet only and is not a virtual-log position. The next segment starts at `end`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "SealedRaw")]
pub struct SealedSegment {
    loglet: LogletId,
    config: LogletConfig,
    start: LogPos,
    end: LogPos,
}

display_as_debug!(ChainError);

/// Unvalidated wire form of [`SealedSegment`]; decoding goes through [`SealedSegment::new`].
#[derive(serde::Deserialize)]
struct SealedRaw {
    loglet: LogletId,
    config: LogletConfig,
    start: LogPos,
    end: LogPos,
}

impl TryFrom<SealedRaw> for SealedSegment {
    type Error = ChainError;
    fn try_from(raw: SealedRaw) -> Result<Self, ChainError> {
        Self::new(raw.loglet, raw.config, raw.start, raw.end)
    }
}

impl SealedSegment {
    pub fn new(
        loglet: LogletId,
        config: LogletConfig,
        start: LogPos,
        end: LogPos,
    ) -> Result<Self, ChainError> {
        if start <= end {
            Ok(Self {
                loglet,
                config,
                start,
                end,
            })
        } else {
            Err(ChainError::EndBeforeStart)
        }
    }
    pub fn loglet(&self) -> LogletId {
        self.loglet
    }
    pub fn config(&self) -> &LogletConfig {
        &self.config
    }
    pub fn start(&self) -> LogPos {
        self.start
    }
    pub fn end(&self) -> LogPos {
        self.end
    }
}

/// The one segment still accepting appends; it has no end yet.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OpenSegment {
    loglet: LogletId,
    config: LogletConfig,
    start: LogPos,
}

impl OpenSegment {
    pub fn new(loglet: LogletId, config: LogletConfig, start: LogPos) -> Self {
        Self {
            loglet,
            config,
            start,
        }
    }
    pub fn loglet(&self) -> LogletId {
        self.loglet
    }
    pub fn config(&self) -> &LogletConfig {
        &self.config
    }
    pub fn start(&self) -> LogPos {
        self.start
    }
}

/// Sealed segments (oldest first, contiguous) followed by exactly one open tail.
/// A chain with zero or two open segments cannot be expressed.
///
/// Each segment starts where the previous one's data ended. Seal markers live inside their
/// own loglets and take no virtual-log position, so the chain covers every position once.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "ChainRaw")]
pub struct Chain {
    version: ChainVersion,
    sealed: Vec<SealedSegment>,
    tail: OpenSegment,
    snapshot: Option<Box<SnapshotManifest>>,
    garbage: Vec<Garbage>,
}

/// Unvalidated wire form of [`Chain`]; decoding goes through [`Chain::with_parts`].
#[derive(serde::Deserialize)]
struct ChainRaw {
    version: ChainVersion,
    sealed: Vec<SealedSegment>,
    tail: OpenSegment,
    snapshot: Option<SnapshotManifest>,
    garbage: Vec<Garbage>,
}

impl TryFrom<ChainRaw> for Chain {
    type Error = ChainError;
    fn try_from(raw: ChainRaw) -> Result<Self, ChainError> {
        Self::with_parts(raw.version, raw.sealed, raw.tail, raw.snapshot, raw.garbage)
    }
}

impl Chain {
    /// Fails with [`ChainError::Gap`] unless each segment starts where the previous one ended.
    pub fn new(
        version: ChainVersion,
        sealed: Vec<SealedSegment>,
        tail: OpenSegment,
    ) -> Result<Self, ChainError> {
        Self::with_parts(version, sealed, tail, None, Vec::new())
    }

    /// Like [`Chain::new`], with the published snapshot and the garbage list.
    pub fn with_parts(
        version: ChainVersion,
        sealed: Vec<SealedSegment>,
        tail: OpenSegment,
        snapshot: Option<SnapshotManifest>,
        garbage: Vec<Garbage>,
    ) -> Result<Self, ChainError> {
        let first = sealed.first().map_or(tail.start, |s| s.start);
        match &snapshot {
            None if first.get() != 0 => return Err(ChainError::FirstNotAtZero),
            Some(m) if first > m.covers => return Err(ChainError::FirstAfterSnapshot),
            _ => {}
        }
        let mut expected: Option<LogPos> = None;
        for s in &sealed {
            if expected.is_some_and(|e| e != s.start) {
                return Err(ChainError::Gap);
            }
            expected = Some(s.end);
        }
        if expected.is_some_and(|e| e != tail.start) {
            return Err(ChainError::Gap);
        }
        Ok(Self {
            version,
            sealed,
            tail,
            snapshot: snapshot.map(Box::new),
            garbage,
        })
    }
    pub fn version(&self) -> ChainVersion {
        self.version
    }
    pub fn sealed(&self) -> &[SealedSegment] {
        &self.sealed
    }
    pub fn tail(&self) -> &OpenSegment {
        &self.tail
    }
    /// The published snapshot, if any.
    pub fn snapshot(&self) -> Option<&SnapshotManifest> {
        self.snapshot.as_deref()
    }
    /// Items waiting to be deleted from storage, oldest first.
    pub fn garbage(&self) -> &[Garbage] {
        &self.garbage
    }

    /// The first chain of a new virtual table: version 1, one open loglet with id 1 from
    /// position 0.
    pub fn genesis(config: LogletConfig) -> Self {
        Self {
            version: ChainVersion::new(1),
            sealed: Vec::new(),
            tail: OpenSegment::new(LogletId::new(1), config, LogPos::new(0)),
            snapshot: None,
            garbage: Vec::new(),
        }
    }

    /// Every segment, oldest first, the open tail last.
    pub fn segments(&self) -> impl Iterator<Item = SegmentRef<'_>> {
        self.sealed
            .iter()
            .map(SegmentRef::Sealed)
            .chain(core::iter::once(SegmentRef::Open(&self.tail)))
    }

    /// The segment that holds virtual position `pos`, or `None` if `pos` is below the first one.
    pub fn locate(&self, pos: LogPos) -> Option<SegmentRef<'_>> {
        self.segments()
            .find(|s| s.end().is_none_or(|end| pos < end))
            .filter(|s| s.start() <= pos)
    }

    /// The id a new loglet gets: one more than the largest id in the chain. Every admin that
    /// reads the same chain derives the same id.
    pub fn next_loglet_id(&self) -> Option<LogletId> {
        let max = self.segments().map(SegmentRef::loglet).max()?;
        max.get().checked_add(1).map(LogletId::new)
    }

    /// The chain one version later, after the tail loglet was sealed at `end`. The old tail
    /// becomes a sealed segment `start..end` (empty if nothing was written to it), and a new
    /// tail with `config` and the next loglet id starts at `end`.
    pub fn extended(&self, config: LogletConfig, end: LogPos) -> Result<Self, ChainError> {
        let id = self.next_loglet_id().ok_or(ChainError::Exhausted)?;
        let version = self.version.next().ok_or(ChainError::Exhausted)?;
        let old = &self.tail;
        let mut sealed = self.sealed.clone();
        sealed.push(SealedSegment::new(
            old.loglet,
            old.config.clone(),
            old.start,
            end,
        )?);
        Self::with_parts(
            version,
            sealed,
            OpenSegment::new(id, config, end),
            self.snapshot.as_deref().cloned(),
            self.garbage.clone(),
        )
    }

    /// The chain one version later with `garbage`; `None` if the version does not fit.
    fn with_garbage(&self, garbage: Vec<Garbage>) -> Option<Chain> {
        let version = self.version.next()?;
        Some(Self {
            version,
            garbage,
            ..self.clone()
        })
    }

    /// The chain one version later that records an attempt to write a snapshot under `at`,
    /// with the id the attempt will use. The attempt is listed as garbage, so an
    /// object left behind by a crashed attempt is found and deleted.
    pub fn with_attempt(&self, at: SnapshotLocation) -> Result<(Chain, SnapshotId), ChainError> {
        let version = self.version.next().ok_or(ChainError::Exhausted)?;
        let id = SnapshotId::new(version.get());
        let item = GarbageItem::Snapshot { id, at };
        let mut garbage = self.garbage.clone();
        garbage.push(Garbage::fresh(item));
        let chain = self.with_garbage(garbage).ok_or(ChainError::Exhausted)?;
        Ok((chain, id))
    }

    /// What publishing the written snapshot `m` does to the chain. The loglets that end at or
    /// below what `m` covers, and the snapshot it replaces, become garbage.
    pub fn published(&self, m: &SnapshotManifest) -> Publish {
        let current = self.snapshot.as_deref();
        if current.is_some_and(|s| s.id == m.id) {
            return Publish::Done;
        }
        let is_attempt =
            |g: &Garbage| matches!(&g.item, GarbageItem::Snapshot { id, .. } if *id == m.id);
        if !self.garbage.iter().any(|g| is_attempt(g) && !g.deleting) {
            return Publish::Abandoned;
        }
        if current.is_some_and(|s| s.covers >= m.covers) {
            return Publish::Superseded;
        }
        let (dropped, sealed): (Vec<_>, Vec<_>) =
            self.sealed.iter().cloned().partition(|s| s.end <= m.covers);
        let old = current.map(|s| GarbageItem::Snapshot {
            id: s.id,
            at: s.at.clone(),
        });
        let lost = old
            .into_iter()
            .chain(dropped.into_iter().map(GarbageItem::Loglet));
        let kept = self.garbage.iter().filter(|g| !is_attempt(g)).cloned();
        let garbage = kept.chain(lost.map(Garbage::fresh)).collect();
        let next = self.version.next().and_then(|v| {
            Self::with_parts(v, sealed, self.tail.clone(), Some(m.clone()), garbage).ok()
        });
        next.map_or(Publish::Abandoned, Publish::Next)
    }

    /// The chain one version later in which the wait of every item that had none starts at `at`;
    /// `None` if there is nothing to change. `at` must be the store's time on an answer that
    /// showed or wrote this chain. A time from before the items left the chain could end the wait
    /// while a server still trusts a chain that lists them.
    pub fn stamped(&self, at: WallTime) -> Option<Chain> {
        let waits = |g: &Garbage| g.since == NOT_STARTED && !g.deleting;
        let stamp = |g: &Garbage| {
            let since = if waits(g) { at } else { g.since };
            Garbage { since, ..g.clone() }
        };
        let garbage = self.garbage.iter().map(stamp).collect();
        self.garbage
            .iter()
            .any(waits)
            .then(|| self.with_garbage(garbage))?
    }

    /// The garbage whose deletion may start: waiting for `grace_ms` at store time `now`, or
    /// already marked as being deleted. An item whose wait has not started is never due.
    pub fn due(&self, now: WallTime, grace_ms: u64) -> Vec<&Garbage> {
        let ripe = |g: &&Garbage| {
            let end = g.since.get().saturating_add(grace_ms);
            g.deleting || (g.since != NOT_STARTED && end <= now.get())
        };
        self.garbage.iter().filter(ripe).collect()
    }

    /// The chain one version later with `items` marked as being deleted; `None` if there is
    /// nothing to change.
    pub fn marked(&self, items: &[GarbageItem]) -> Option<Chain> {
        let hit = |g: &Garbage| !g.deleting && items.contains(&g.item);
        let mark = |g: &Garbage| Garbage::new(g.item.clone(), g.since, g.deleting || hit(g));
        let garbage = self.garbage.iter().map(mark).collect();
        self.garbage
            .iter()
            .any(hit)
            .then(|| self.with_garbage(garbage))?
    }

    /// The chain one version later without `items`, which are deleted from storage; `None` if
    /// there is nothing to change.
    pub fn forgotten(&self, items: &[GarbageItem]) -> Option<Chain> {
        let keep = |g: &&Garbage| !items.contains(&g.item);
        let garbage: Vec<Garbage> = self.garbage.iter().filter(keep).cloned().collect();
        (garbage.len() < self.garbage.len()).then(|| self.with_garbage(garbage))?
    }

    /// The lowest position a reader can still read from this chain: the start of its first
    /// segment.
    pub fn first_readable(&self) -> LogPos {
        self.sealed.first().map_or(self.tail.start, |s| s.start)
    }

    /// True if the segment that follows `after` (the one with the next loglet id) uses
    /// `config`: some admin has already extended `after` to it.
    pub fn holds_extension(&self, after: LogletId, config: &LogletConfig) -> bool {
        let Some(next) = after.get().checked_add(1) else {
            return false;
        };
        self.segments()
            .any(|s| s.loglet().get() == next && s.config() == config)
    }
}

/// One segment of a chain, sealed or open.
#[derive(Clone, Copy, Debug)]
pub enum SegmentRef<'a> {
    Sealed(&'a SealedSegment),
    Open(&'a OpenSegment),
}

impl<'a> SegmentRef<'a> {
    pub fn loglet(self) -> LogletId {
        match self {
            Self::Sealed(s) => s.loglet,
            Self::Open(s) => s.loglet,
        }
    }
    pub fn config(self) -> &'a LogletConfig {
        match self {
            Self::Sealed(s) => &s.config,
            Self::Open(s) => &s.config,
        }
    }
    pub fn start(self) -> LogPos {
        match self {
            Self::Sealed(s) => s.start,
            Self::Open(s) => s.start,
        }
    }
    /// The end of a sealed segment; `None` for the open tail.
    pub fn end(self) -> Option<LogPos> {
        match self {
            Self::Sealed(s) => Some(s.end),
            Self::Open(_) => None,
        }
    }
}

#[cfg(test)]
#[allow(clippy::arithmetic_side_effects)]
mod tests {
    use super::*;

    fn cfg() -> LogletConfig {
        LogletConfig::Dynamo {
            table: TableName::try_from("log".to_string()).unwrap(),
        }
    }
    fn sealed(id: u64, start: u64, end: u64) -> SealedSegment {
        SealedSegment::new(
            LogletId::new(id),
            cfg(),
            LogPos::new(start),
            LogPos::new(end),
        )
        .unwrap()
    }
    fn tail(start: u64) -> OpenSegment {
        OpenSegment::new(LogletId::new(9), cfg(), LogPos::new(start))
    }
    fn chain(sealed: Vec<SealedSegment>, tail: OpenSegment) -> Result<Chain, ChainError> {
        Chain::new(ChainVersion::new(1), sealed, tail)
    }

    #[test]
    fn contiguous_chains_accepted() {
        assert!(chain(vec![], tail(0)).is_ok());
        assert!(chain(vec![sealed(1, 0, 5), sealed(2, 5, 8)], tail(8)).is_ok());
    }

    #[test]
    fn non_contiguous_chains_rejected() {
        assert_eq!(
            chain(vec![sealed(1, 0, 5), sealed(2, 6, 8)], tail(8)),
            Err(ChainError::Gap)
        );
        assert_eq!(chain(vec![sealed(1, 0, 5)], tail(6)), Err(ChainError::Gap));
        assert_eq!(chain(vec![sealed(1, 0, 5)], tail(4)), Err(ChainError::Gap));
    }

    #[test]
    fn extend_seals_the_tail_and_opens_a_new_one() {
        let c = Chain::genesis(cfg())
            .extended(cfg(), LogPos::new(5))
            .unwrap();
        assert_eq!(c.version(), ChainVersion::new(2));
        assert_eq!(c.sealed().len(), 1);
        assert_eq!(
            c.sealed().first().map(SealedSegment::end),
            Some(LogPos::new(5))
        );
        assert_eq!(c.tail().loglet(), LogletId::new(2));
        assert_eq!(c.tail().start(), LogPos::new(5));
    }

    #[test]
    fn extending_an_empty_tail_seals_an_empty_segment() {
        let c = Chain::genesis(cfg())
            .extended(cfg(), LogPos::new(0))
            .unwrap();
        assert_eq!(c.sealed().len(), 1);
        assert_eq!(c.tail().loglet(), LogletId::new(2));
        assert_eq!(c.tail().start(), LogPos::new(0));
        assert_eq!(
            c.locate(LogPos::new(0)).map(SegmentRef::loglet),
            Some(LogletId::new(2))
        );
    }

    #[test]
    fn locate_and_extension_lookup() {
        let c = Chain::genesis(cfg())
            .extended(cfg(), LogPos::new(5))
            .unwrap();
        let at = |p| c.locate(LogPos::new(p)).map(SegmentRef::loglet);
        assert_eq!(at(4), Some(LogletId::new(1)));
        assert_eq!(at(5), Some(LogletId::new(2)));
        assert!(c.holds_extension(LogletId::new(1), &cfg()));
        assert!(!c.holds_extension(LogletId::new(2), &cfg()));
    }

    fn dcfg() -> LogletConfig {
        LogletConfig::Dynamo {
            table: TableName::try_from("pulicat-log".to_string()).unwrap(),
        }
    }
    fn loc() -> SnapshotLocation {
        SnapshotLocation {
            bucket: BucketName::try_from("pulicat-snapshots".to_string()).unwrap(),
            prefix: KeyPrefix::try_from("pulicat".to_string()).unwrap(),
        }
    }
    const T10: WallTime = WallTime::new(1_796_378_400_000);
    const T1001: WallTime = WallTime::new(1_796_378_460_000);
    const GRACE: u64 = 86_400_000;

    fn seg(id: u64, start: u64, end: u64) -> SealedSegment {
        SealedSegment::new(
            LogletId::new(id),
            dcfg(),
            LogPos::new(start),
            LogPos::new(end),
        )
        .unwrap()
    }
    fn open_at(id: u64, start: u64) -> OpenSegment {
        OpenSegment::new(LogletId::new(id), dcfg(), LogPos::new(start))
    }
    fn manifest(id: u64, covers: u64) -> SnapshotManifest {
        SnapshotManifest::new(
            SnapshotId::new(id),
            LogPos::new(covers),
            loc(),
            734_003_200,
            88,
            SnapshotChecksum::new(0x9a3f_61c2_7d0e_5b14),
        )
    }
    fn m9() -> SnapshotManifest {
        manifest(9, 123)
    }
    fn loglet_garbage(s: SealedSegment, since: WallTime, deleting: bool) -> Garbage {
        Garbage::new(GarbageItem::Loglet(s), since, deleting)
    }
    fn attempt(id: u64, since: WallTime) -> Garbage {
        Garbage::new(
            GarbageItem::Snapshot {
                id: SnapshotId::new(id),
                at: loc(),
            },
            since,
            false,
        )
    }
    fn v7() -> Chain {
        Chain::with_parts(
            ChainVersion::new(7),
            vec![seg(1, 0, 40), seg(2, 40, 90)],
            open_at(3, 90),
            None,
            vec![],
        )
        .unwrap()
    }
    fn v8() -> Chain {
        v7().extended(dcfg(), LogPos::new(120)).unwrap()
    }
    fn v9() -> Chain {
        v8().with_attempt(loc()).unwrap().0
    }
    fn next(p: Publish) -> Chain {
        match p {
            Publish::Next(c) => c,
            _ => unreachable!("expected a chain to write"),
        }
    }
    fn v10() -> Chain {
        next(v9().published(&m9()))
    }
    /// The wait of the three loglets starts at `T1001`.
    fn v11() -> Chain {
        v10().stamped(T1001).unwrap()
    }
    fn l123() -> Vec<GarbageItem> {
        vec![
            GarbageItem::Loglet(seg(1, 0, 40)),
            GarbageItem::Loglet(seg(2, 40, 90)),
            GarbageItem::Loglet(seg(3, 90, 120)),
        ]
    }
    fn v12() -> Chain {
        v11().marked(&l123()).unwrap()
    }
    fn v13() -> Chain {
        v12().forgotten(&l123()).unwrap()
    }

    #[test]
    fn extending_a_chain_with_a_snapshot_keeps_it_and_its_garbage() {
        let c = v10().extended(dcfg(), LogPos::new(130)).unwrap();
        assert_eq!(c.version(), ChainVersion::new(11));
        assert_eq!(c.snapshot(), Some(&m9()));
        assert_eq!(c.garbage(), v10().garbage());
    }

    #[test]
    fn a_snapshot_attempt_is_recorded_as_garbage_under_the_next_version() {
        let (c, id) = v8().with_attempt(loc()).unwrap();
        assert_eq!(id, SnapshotId::new(9));
        assert_eq!(c.version(), ChainVersion::new(9));
        assert_eq!(c.sealed(), v8().sealed());
        assert_eq!(c.tail(), v8().tail());
        assert_eq!(c.snapshot(), None);
        assert_eq!(c.garbage(), &[attempt(9, NOT_STARTED)]);
    }

    #[test]
    fn an_attempt_at_the_last_version_is_exhausted() {
        let c = Chain::with_parts(
            ChainVersion::new(u64::MAX),
            vec![],
            open_at(1, 0),
            None,
            vec![],
        )
        .unwrap();
        assert_eq!(c.with_attempt(loc()).unwrap_err(), ChainError::Exhausted);
    }

    #[test]
    fn publishing_drops_covered_loglets_into_garbage_and_clears_the_attempt() {
        let c = v10();
        assert_eq!(c.version(), ChainVersion::new(10));
        assert!(c.sealed().is_empty());
        assert_eq!(c.tail(), &open_at(4, 120));
        assert_eq!(c.snapshot(), Some(&m9()));
        assert_eq!(
            c.garbage(),
            &[
                loglet_garbage(seg(1, 0, 40), NOT_STARTED, false),
                loglet_garbage(seg(2, 40, 90), NOT_STARTED, false),
                loglet_garbage(seg(3, 90, 120), NOT_STARTED, false),
            ]
        );
    }

    #[test]
    fn publishing_again_is_done() {
        assert_eq!(v10().published(&m9()), Publish::Done);
    }

    #[test]
    fn publishing_without_an_attempt_is_abandoned() {
        assert_eq!(v8().published(&m9()), Publish::Abandoned);
    }

    #[test]
    fn publishing_an_attempt_already_being_deleted_is_abandoned() {
        let mut gone = attempt(9, T10);
        gone = Garbage::new(gone.item().clone(), gone.since(), true);
        let c = Chain::with_parts(
            ChainVersion::new(9),
            v8().sealed().to_vec(),
            v8().tail().clone(),
            None,
            vec![gone],
        )
        .unwrap();
        assert_eq!(c.published(&m9()), Publish::Abandoned);
    }

    #[test]
    fn a_snapshot_covering_as_much_supersedes_the_new_one() {
        let (c, id) = v10().with_attempt(loc()).unwrap();
        assert_eq!(id, SnapshotId::new(11));
        let same = manifest(11, 123);
        assert_eq!(c.published(&same), Publish::Superseded);
        let less = manifest(11, 100);
        assert_eq!(c.published(&less), Publish::Superseded);
    }

    #[test]
    fn a_segment_is_dropped_when_it_ends_at_or_below_the_covered_position() {
        let chain = || {
            let c = v8().extended(dcfg(), LogPos::new(130)).unwrap();
            c.with_attempt(loc()).unwrap()
        };
        let sealed_after = |covers: u64| {
            let (c, id) = chain();
            next(c.published(&manifest(id.get(), covers)))
                .sealed()
                .iter()
                .map(|s| s.loglet().get())
                .collect::<Vec<_>>()
        };
        assert_eq!(sealed_after(119), vec![3, 4]);
        assert_eq!(sealed_after(120), vec![4]);
        assert_eq!(sealed_after(123), vec![4]);
        let (c, id) = chain();
        let published = next(c.published(&manifest(id.get(), 123)));
        assert_eq!(published.sealed(), &[seg(4, 120, 130)]);
    }

    #[test]
    fn nothing_is_due_before_the_grace_period_ends() {
        let soon = WallTime::new(T10.get() + 30 * 60 * 1000);
        assert!(v11().due(soon, GRACE).is_empty());
        let almost = WallTime::new(T1001.get() + GRACE - 1);
        assert!(v11().due(almost, GRACE).is_empty());
    }

    #[test]
    fn garbage_whose_wait_has_not_started_is_never_due() {
        let c = v10();
        for now in [T1001.get() + GRACE, NOT_STARTED.get(), u64::MAX] {
            assert!(c.due(WallTime::new(now), 0).is_empty(), "at {now}");
        }
    }

    #[test]
    fn stamping_starts_only_the_waits_that_have_not_started() {
        let later = WallTime::new(T1001.get() + 7_200_000);
        let (c, id) = v11().with_attempt(loc()).unwrap();
        let stamped = c.stamped(later).unwrap();
        assert_eq!(Some(stamped.version()), c.version().next());
        let mut want = v11().garbage().to_vec();
        want.push(attempt(id.get(), later));
        assert_eq!(stamped.garbage(), want);
        assert_eq!(stamped.stamped(later), None);
    }

    #[test]
    fn stamping_changes_nothing_when_no_item_waits_for_it() {
        assert_eq!(v8().stamped(T10), None);
        let deleting = v10().marked(&l123()).unwrap();
        assert_eq!(deleting.stamped(T10), None);
    }

    #[test]
    fn an_item_takes_no_more_room_before_its_wait_starts() {
        let size = |c: &Chain| crate::encode_chain(c).unwrap().len();
        assert!(size(&v10()) <= size(&v11()));
    }

    #[test]
    fn garbage_is_due_when_since_plus_grace_is_reached() {
        let at = WallTime::new(T1001.get() + GRACE);
        let c = v11();
        let due: Vec<&GarbageItem> = c.due(at, GRACE).into_iter().map(Garbage::item).collect();
        let want = l123();
        assert_eq!(due, want.iter().collect::<Vec<_>>());
    }

    #[test]
    fn garbage_already_being_deleted_is_due_at_any_time() {
        let c = v12();
        assert_eq!(c.due(T10, GRACE).len(), 3);
    }

    #[test]
    fn marking_sets_deleting_and_marking_again_changes_nothing() {
        let c = v12();
        assert_eq!(c.version(), ChainVersion::new(12));
        assert_eq!(c.garbage().len(), 3);
        assert!(c.garbage().iter().all(Garbage::deleting));
        assert!(c.garbage().iter().all(|g| g.since() == T1001));
        assert_eq!(c.marked(&l123()), None);
        assert_eq!(v11().marked(&[]), None);
    }

    #[test]
    fn forgetting_removes_the_items_and_forgetting_again_changes_nothing() {
        let c = v13();
        assert_eq!(c.version(), ChainVersion::new(13));
        assert!(c.garbage().is_empty());
        assert_eq!(c.snapshot(), Some(&m9()));
        assert_eq!(c.forgotten(&l123()), None);
    }

    #[test]
    fn a_second_snapshot_makes_the_first_one_garbage_ahead_of_dropped_loglets() {
        let c = v13().extended(dcfg(), LogPos::new(290)).unwrap();
        assert_eq!(c.tail(), &open_at(5, 290));
        assert_eq!(c.sealed(), &[seg(4, 120, 290)]);
        let (c, id) = c.with_attempt(loc()).unwrap();
        assert_eq!(id, SnapshotId::new(c.version().get()));
        let published = next(c.published(&manifest(id.get(), 300)));
        assert_eq!(published.snapshot(), Some(&manifest(id.get(), 300)));
        assert!(published.sealed().is_empty());
        assert_eq!(
            published.garbage(),
            &[
                attempt(9, NOT_STARTED),
                loglet_garbage(seg(4, 120, 290), NOT_STARTED, false),
            ]
        );
    }

    #[test]
    fn first_readable_is_the_start_of_the_first_segment() {
        assert_eq!(v7().first_readable(), LogPos::new(0));
        assert_eq!(v10().first_readable(), LogPos::new(120));
    }

    #[test]
    fn without_a_snapshot_the_first_segment_must_start_at_zero() {
        let r = Chain::with_parts(ChainVersion::new(1), vec![], open_at(1, 5), None, vec![]);
        assert_eq!(r, Err(ChainError::FirstNotAtZero));
        let r = Chain::with_parts(
            ChainVersion::new(1),
            vec![seg(1, 5, 8)],
            open_at(2, 8),
            None,
            vec![],
        );
        assert_eq!(r, Err(ChainError::FirstNotAtZero));
        assert_eq!(
            Chain::new(ChainVersion::new(1), vec![seg(1, 5, 8)], open_at(2, 8)),
            Err(ChainError::FirstNotAtZero)
        );
    }

    #[test]
    fn with_a_snapshot_the_first_segment_must_start_at_or_below_what_it_covers() {
        let with = |covers: u64, start: u64| {
            Chain::with_parts(
                ChainVersion::new(1),
                vec![],
                open_at(2, start),
                Some(manifest(1, covers)),
                vec![],
            )
        };
        assert_eq!(with(3, 5), Err(ChainError::FirstAfterSnapshot));
        assert!(with(5, 5).is_ok());
        assert!(with(9, 5).is_ok());
    }

    #[test]
    fn segment_ending_before_it_starts_rejected() {
        let r = SealedSegment::new(LogletId::new(1), cfg(), LogPos::new(4), LogPos::new(3));
        assert_eq!(r, Err(ChainError::EndBeforeStart));
        assert!(
            SealedSegment::new(LogletId::new(1), cfg(), LogPos::new(3), LogPos::new(3)).is_ok()
        );
    }
}
