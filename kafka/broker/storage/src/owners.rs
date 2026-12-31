//! Who owns each idempotent producer: `po/{pid}` names the run, and the runs that owned it before,
//! from the first one replaced within the producer history on; `pt/{run}` changes each time a
//! producer is taken from the run, so that the run's next commit aborts. The state of a producer
//! lives only in the memory of its owner.
use crate::files::Files;
use crate::keys;
use crate::kv::{Cond, Consistency, Entry, Kv, StoreError, Submitted, corrupt, delete, put};
use crate::values::{EarlierOwner, OwnerValue, TakenValue};
use mds_kafka_broker_core::ids::{ProducerId, RunId};
use prost::Message as _;
use pulicat_proto::v1::Version;
use std::collections::BTreeSet;
use std::time::Duration;

/// The most keys one transactional read or one Submit holds, and so the most owners deleted at
/// once.
pub const OWNERS_AT_ONCE: usize = 100;

/// The owner of a producer, as read.
#[derive(Clone, Debug, PartialEq)]
pub struct Owner {
    pub run: RunId,
    /// The runs that owned it before, oldest first, each with when it was replaced.
    pub earlier: Vec<(RunId, u64)>,
    pub version: Version,
}

/// The owners of the producers of one cluster, and the files their runs committed. Cheap to
/// clone.
#[derive(Clone, Debug)]
pub struct Owners {
    pub(crate) kv: Kv,
    pub(crate) files: Files,
    pub(crate) history: Duration,
}

impl Owners {
    /// `history`, the producer history, is how long a run stays at least among the earlier owners
    /// of a producer after it was replaced, and how far back the first file of a producer is
    /// looked for: at least as long as a producer retries, which is 2 minutes for a Java producer
    /// and 5 for librdkafka's. The objects of files that old must still exist.
    pub fn new(kv: Kv, files: Files, history: Duration) -> Self {
        Self { kv, files, history }
    }

    /// The time the producer history starts at, when it is `now_ms`.
    pub(crate) fn history_start(&self, now_ms: u64) -> u64 {
        let history_ms = u64::try_from(self.history.as_millis()).unwrap_or(u64::MAX);
        now_ms.saturating_sub(history_ms)
    }

    /// The owner of each of `producers`, in order, read linearizably a hundred at a time; `None`
    /// for a producer nobody owns.
    pub async fn read(&self, producers: &[ProducerId]) -> Result<Vec<Option<Owner>>, StoreError> {
        let mut owners = Vec::with_capacity(producers.len());
        for hundred in producers.chunks(OWNERS_AT_ONCE) {
            let keys: Vec<Vec<u8>> = hundred.iter().map(|&p| keys::producer_owner(p)).collect();
            for entry in self
                .kv
                .transact_get(&keys, Consistency::Linearizable)
                .await?
            {
                owners.push(entry.as_ref().map(owner_in).transpose()?);
            }
        }
        Ok(owners)
    }

    /// Makes run `by` the owner of each of `producers`, found owned by the runs given. Each
    /// Submit puts `po/{pid}` checked against the version read, and `pt/{old run}` for each run
    /// a producer is taken from, at most 100 ops in all. Its earlier owners are those from the
    /// first replaced within the producer history on, and the run it is taken from. When a Submit
    /// aborts or its outcome is unknown, its producers are read again, and those not owned by
    /// `by` are taken again; one found owned by nobody is put if absent.
    ///
    /// Returns, for each producer, its earlier owners as written.
    pub async fn take(
        &self,
        by: RunId,
        producers: Vec<(ProducerId, Option<Owner>)>,
    ) -> Result<Vec<(ProducerId, Vec<RunId>)>, StoreError> {
        let (mut pending, mut taken) = (producers, Vec::new());
        while !pending.is_empty() {
            let now_ms = self.kv.now_ms();
            let since_ms = self.history_start(now_ms);
            let mut next = Vec::new();
            while !pending.is_empty() {
                let (mut ops, mut runs, mut sent) = (Vec::new(), BTreeSet::new(), Vec::new());
                while let Some((producer, owner)) = pending.pop() {
                    let old_run = owner.as_ref().map(|o| o.run).filter(|&run| run != by);
                    let more = 1 + usize::from(old_run.is_some_and(|run| !runs.contains(&run)));
                    if ops.len() + runs.len() + more > OWNERS_AT_ONCE {
                        pending.push((producer, owner));
                        break;
                    }
                    let value = owned_by(by, owner.as_ref(), since_ms, now_ms);
                    let earlier: Vec<RunId> = value.earlier.iter().map(|e| RunId(e.run)).collect();
                    let cond = owner
                        .as_ref()
                        .map_or(Cond::Absent, |o| Cond::Version(o.version));
                    let key = keys::producer_owner(producer);
                    ops.push(put(key, value.encode_to_vec(), cond));
                    runs.extend(old_run);
                    sent.push((producer, earlier));
                }
                let taken_value = TakenValue {
                    taken_ms: now_ms,
                    by_run: by.0,
                }
                .encode_to_vec();
                for &run in &runs {
                    let key = keys::taken(run);
                    ops.push(put(key, taken_value.clone(), Cond::Unconditional));
                }
                match self.kv.submit(ops).await {
                    Ok(Submitted::Committed { .. }) => taken.extend(sent),
                    Ok(Submitted::Aborted { .. }) | Err(StoreError::OutcomeUnknown) => {
                        next.extend(sent.into_iter().map(|(producer, _)| producer));
                    }
                    Err(error) => return Err(error),
                }
            }
            let owners = self.read(&next).await?;
            for (producer, owner) in next.into_iter().zip(owners) {
                match owner {
                    Some(owner) if owner.run == by => {
                        let earlier = owner.earlier.iter().map(|&(run, _)| run).collect();
                        taken.push((producer, earlier));
                    }
                    other => pending.push((producer, other)),
                }
            }
        }
        Ok(taken)
    }

    /// The version of `pt/{run}`; `None` while no producer was ever taken from the run.
    pub async fn taken(&self, run: RunId) -> Result<Option<Version>, StoreError> {
        let entry = self
            .kv
            .get(&keys::taken(run), Consistency::Linearizable)
            .await?;
        Ok(entry.map(|entry| entry.version))
    }

    /// The producers that `run` owns, from a read of every `po/` record.
    pub async fn of_run(&self, run: RunId) -> Result<Vec<(ProducerId, Owner)>, StoreError> {
        let newest = Consistency::Linearizable;
        let entries = self.kv.scan_all(keys::PRODUCER_OWNERS_PREFIX, newest);
        let mut found = Vec::new();
        for entry in entries.await? {
            let producer = keys::owned_producer(&entry.key)
                .ok_or_else(|| corrupt(&entry.key, "not the key of a producer's owner"))?;
            let owner = owner_in(&entry)?;
            if owner.run == run {
                found.push((producer, owner));
            }
        }
        Ok(found)
    }

    /// Deletes the owners of up to [`OWNERS_AT_ONCE`] producers, each at the version read, in one
    /// Submit: of those that a live run has not used for a day, or of all that a fenced run still
    /// owns. A producer taken by another run since keeps its owner, and the others are sent again
    /// without it. Returns only once pulicat has answered, however long that takes: a delete still
    /// under way could undo what the run learns when it next reads the owner.
    pub async fn forget(&self, producers: &[(ProducerId, Owner)]) -> Result<(), StoreError> {
        let mut left = producers.to_vec();
        while !left.is_empty() {
            let ops = left.iter().map(|(producer, owner)| {
                let at_version = Cond::Version(owner.version);
                delete(keys::producer_owner(*producer), at_version)
            });
            let answered = self.kv.submit_until_answered(ops.collect()).await?;
            let Submitted::Aborted { failed_op, .. } = answered.outcome else {
                break;
            };
            left.remove(failed_op);
        }
        Ok(())
    }
}

/// The owner in a `po/` record.
fn owner_in(entry: &Entry) -> Result<Owner, StoreError> {
    let value = OwnerValue::decode(entry.value.as_slice()).map_err(|e| corrupt(&entry.key, e))?;
    let earlier = value.earlier.iter();
    Ok(Owner {
        run: RunId(value.run),
        earlier: earlier.map(|e| (RunId(e.run), e.replaced_ms)).collect(),
        version: entry.version,
    })
}

/// The record of a producer owned by `by`, taken from `owner` at `now_ms`, or claimed when nobody
/// owned it. Only the earlier owners replaced before `since_ms`, the start of the producer
/// history, and before the first one replaced after it are left out: each was replaced by the
/// clock of the run that took the producer, so a later one can look older.
fn owned_by(by: RunId, owner: Option<&Owner>, since_ms: u64, now_ms: u64) -> OwnerValue {
    let old = |&&(_, replaced_ms): &&(RunId, u64)| replaced_ms < since_ms;
    let mut earlier: Vec<EarlierOwner> = owner
        .iter()
        .flat_map(|owner| owner.earlier.iter().skip_while(old))
        .map(|&(run, replaced_ms)| EarlierOwner {
            run: run.0,
            replaced_ms,
        })
        .collect();
    earlier.extend(owner.map(|owner| EarlierOwner {
        run: owner.run.0,
        replaced_ms: now_ms,
    }));
    OwnerValue { run: by.0, earlier }
}
