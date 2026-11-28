//! The chain: the meta-store record listing a virtual table's loglets.
use crate::{BucketName, ChainVersion, KeyPrefix, LogPos, LogletId, TableName};

/// Where one loglet lives. Exhaustive: a new backend is a compile error until handled.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
    /// A sealed segment must cover at least one data position.
    EmptySegment,
    /// A segment does not start where the previous one ended.
    Gap,
}

/// A closed loglet covering the data positions `start..end` (end exclusive).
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
        if start < end {
            Ok(Self {
                loglet,
                config,
                start,
                end,
            })
        } else {
            Err(ChainError::EmptySegment)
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
    fn empty_sealed_segment_rejected() {
        let r = SealedSegment::new(LogletId::new(1), cfg(), LogPos::new(3), LogPos::new(3));
        assert_eq!(r, Err(ChainError::EmptySegment));
    }
}
