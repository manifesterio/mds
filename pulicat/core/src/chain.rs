//! The chain: the meta-store record listing a virtual table's loglets.
use crate::{BucketName, ChainVersion, KeyPrefix, LogPos, LogletId, TableName};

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
}

/// Unvalidated wire form of [`Chain`]; decoding goes through [`Chain::new`].
#[derive(serde::Deserialize)]
struct ChainRaw {
    version: ChainVersion,
    sealed: Vec<SealedSegment>,
    tail: OpenSegment,
}

impl TryFrom<ChainRaw> for Chain {
    type Error = ChainError;
    fn try_from(raw: ChainRaw) -> Result<Self, ChainError> {
        Self::new(raw.version, raw.sealed, raw.tail)
    }
}

impl Chain {
    /// Fails with [`ChainError::Gap`] unless each segment starts where the previous one ended.
    pub fn new(
        version: ChainVersion,
        sealed: Vec<SealedSegment>,
        tail: OpenSegment,
    ) -> Result<Self, ChainError> {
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

    /// The first chain of a new virtual table: version 1, one open loglet with id 1 from
    /// position 0.
    pub fn genesis(config: LogletConfig) -> Self {
        Self {
            version: ChainVersion::new(1),
            sealed: Vec::new(),
            tail: OpenSegment::new(LogletId::new(1), config, LogPos::new(0)),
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
        Self::new(version, sealed, OpenSegment::new(id, config, end))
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

    #[test]
    fn segment_ending_before_it_starts_rejected() {
        let r = SealedSegment::new(LogletId::new(1), cfg(), LogPos::new(4), LogPos::new(3));
        assert_eq!(r, Err(ChainError::EndBeforeStart));
        assert!(
            SealedSegment::new(LogletId::new(1), cfg(), LogPos::new(3), LogPos::new(3)).is_ok()
        );
    }
}
