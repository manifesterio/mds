//! The commit of a file: one Submit that gives every partition in it its offsets.
use crate::files::Slice;
use crate::keys;
use crate::kv::{AbortKind, Cond, Kv, StoreError, Submitted, append, check, corrupt, put};
use crate::values::{FileRecordValue, FileValue, OwnerValue};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, ProducerId, TopicNum, TopicPartition};
use prost::Message as _;
use pulicat_proto::v1::Version;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::time::sleep;

/// The pause before a commit whose outcome is unknown is sent again.
const RESEND_PAUSE: Duration = Duration::from_millis(200);

/// A file to commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileCommit {
    pub file: FileName,
    /// The size of its object.
    pub bytes: u64,
    /// The version of `pt/{run}` the run knows; `None` while it knows of no producer taken from
    /// it.
    pub taken: Option<Version>,
    /// The producers nobody owned, which this commit makes the run's.
    pub claims: Vec<ProducerId>,
    /// The batches stored, in file order. A partition may have several slices.
    pub slices: Vec<Slice>,
    /// The batches of the footer that are not stored, as `FileValue::refused` counts them.
    pub refused: Vec<u32>,
}

/// A file that is committed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedFile {
    pub ingest: IngestSeq,
    /// Each partition's high watermark just after it.
    pub ends: BTreeMap<TopicPartition, u64>,
}

/// Why a file was not committed.
#[derive(Debug)]
pub enum CommitError {
    /// This run is fenced: it must stop. Nothing was written.
    Fenced,
    /// Another run took one of this run's producers since `taken`. Nothing was written.
    Taken,
    /// Another run owns one of the producers claimed. Nothing was written.
    Claimed,
    /// The topic was deleted. Nothing was written; the rest of the file may be committed without
    /// it.
    TopicGone(TopicNum),
    /// The file was committed by an earlier attempt whose answer was lost; its offsets are not
    /// known.
    AlreadyCommitted,
    /// A stored value is corrupt, or pulicat refused the call.
    Store(StoreError),
}

/// The commits of one cluster. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Commits {
    kv: Kv,
}

impl Commits {
    pub fn new(kv: Kv) -> Self {
        Self { kv }
    }

    /// One Submit, its ops in this order: put `w/{run}/{seq}` if absent, check `f/{run}` absent,
    /// check `pt/{run}` at the version known, check each `t/{num}` exists, and the Append on `i`
    /// with the file record as its value, every partition's counter beside it, and a put of
    /// `po/{pid}` if absent for each producer claimed.
    ///
    /// While pulicat gives no definite answer the same ops are submitted again, after a short
    /// pause, as a new Submit. Because the put of `w/` comes first, the file is applied at most
    /// once however many copies arrive, and an abort there means an earlier copy committed it.
    pub async fn commit(&self, file: &FileCommit) -> Result<CommittedFile, CommitError> {
        let FileName { run, .. } = file.file;
        let mut counts: BTreeMap<TopicPartition, u64> = BTreeMap::new();
        for slice in &file.slices {
            *counts.entry(slice.at).or_default() += u64::from(slice.records);
        }
        let topics: BTreeSet<TopicNum> = counts.keys().map(|at| at.topic).collect();
        let created_ms = self.kv.now_ms();
        let written = FileValue {
            bytes: file.bytes,
            created_ms,
            dead_ms: None,
            refused: file.refused.clone(),
        };
        let taken = file.taken.map_or(Cond::Absent, Cond::Version);
        let mut ops = vec![
            put(keys::file(file.file), written.encode_to_vec(), Cond::Absent),
            check(keys::fence(run), Cond::Absent),
            check(keys::taken(run), taken),
        ];
        ops.extend(
            topics
                .iter()
                .map(|&num| check(keys::topic(num), Cond::Exists)),
        );
        let record = FileRecordValue::from_slices(file.file, created_ms, &file.slices);
        let also = counts.iter().map(|(&at, &n)| (keys::high_watermark(at), n));
        let claimed = OwnerValue {
            run: run.0,
            earlier: Vec::new(),
        }
        .encode_to_vec();
        let claims = file.claims.iter().map(|&producer| {
            let key = keys::producer_owner(producer);
            (key, claimed.clone(), Cond::Absent)
        });
        ops.push(append(
            keys::ingest(),
            record.encode_to_vec(),
            also.collect(),
            claims.collect(),
        ));
        let last = ops.len() - 1;
        let topics: Vec<TopicNum> = topics.into_iter().collect();
        loop {
            match self.kv.submit(ops.clone()).await {
                Ok(Submitted::Committed { counters, .. }) => {
                    let Some((&ingest, ends)) = counters.split_first() else {
                        return Err(CommitError::Store(corrupt(
                            b"i",
                            "a commit without counters",
                        )));
                    };
                    let ends = counts.keys().copied().zip(ends.iter().copied());
                    return Ok(CommittedFile {
                        ingest: IngestSeq(ingest),
                        ends: ends.collect(),
                    });
                }
                Ok(Submitted::Aborted { failed_op, kind }) => {
                    return Err(match failed_op {
                        0 => CommitError::AlreadyCommitted,
                        1 => CommitError::Fenced,
                        2 => CommitError::Taken,
                        n if n == last && kind == AbortKind::KeyExists => CommitError::Claimed,
                        n => match topics.get(n - 3) {
                            Some(&num) if kind == AbortKind::KeyMissing => {
                                CommitError::TopicGone(num)
                            }
                            _ => CommitError::Store(corrupt(
                                b"i",
                                format!("the commit aborted at op {n}: {kind:?}"),
                            )),
                        },
                    });
                }
                Err(StoreError::OutcomeUnknown | StoreError::Unavailable(_)) => {
                    sleep(RESEND_PAUSE).await;
                }
                Err(error) => return Err(CommitError::Store(error)),
            }
        }
    }
}
