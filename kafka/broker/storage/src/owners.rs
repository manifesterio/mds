//! Who owns each idempotent producer: `po/{pid}` names the run, and the runs that owned it before,
//! from the first one replaced in the last 5 minutes on; `pt/{run}` changes each time a producer is
//! taken from the run, so that the run's next commit aborts. The state of a producer lives only in
//! the memory of its owner.
use crate::files::Files;
use crate::keys;
use crate::kv::{Cond, Consistency, Kv, StoreError, Submitted, corrupt, put};
use crate::values::{EarlierOwner, OwnerValue, TakenValue};
use mds_kafka_broker_core::ids::{ProducerId, RunId};
use prost::Message as _;
use pulicat_proto::v1::Version;
use std::collections::BTreeSet;

/// How long a run stays at least among the earlier owners of a producer after it was replaced, and
/// how far back the first file of a producer is looked for: longer than the 2 minutes a Java
/// producer retries, and as long as librdkafka's.
pub const HISTORY_MS: u64 = 5 * 60 * 1000;

/// The most keys one transactional read or one Submit holds.
const AT_ONCE: usize = 100;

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
}

impl Owners {
    pub fn new(kv: Kv, files: Files) -> Self {
        Self { kv, files }
    }

    /// The owner of each of `producers`, in order, read linearizably a hundred at a time; `None`
    /// for a producer nobody owns.
    pub async fn read(&self, producers: &[ProducerId]) -> Result<Vec<Option<Owner>>, StoreError> {
        let mut owners = Vec::with_capacity(producers.len());
        for hundred in producers.chunks(AT_ONCE) {
            let keys: Vec<Vec<u8>> = hundred.iter().map(|&p| keys::producer_owner(p)).collect();
            for entry in self
                .kv
                .transact_get(&keys, Consistency::Linearizable)
                .await?
            {
                let owner = entry.map(|entry| {
                    let value = OwnerValue::decode(entry.value.as_slice())
                        .map_err(|e| corrupt(&entry.key, e))?;
                    let earlier = value.earlier.iter();
                    Ok::<_, StoreError>(Owner {
                        run: RunId(value.run),
                        earlier: earlier.map(|e| (RunId(e.run), e.replaced_ms)).collect(),
                        version: entry.version,
                    })
                });
                owners.push(owner.transpose()?);
            }
        }
        Ok(owners)
    }

    /// Makes run `by` the owner of each of `producers`, found owned by the runs given. Each
    /// Submit puts `po/{pid}` checked against the version read, and `pt/{old run}` for each run
    /// a producer is taken from, at most 100 ops in all. Its earlier owners are those from the
    /// first replaced in the last 5 minutes on, and the run it is taken from. When a Submit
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
            let mut next = Vec::new();
            while !pending.is_empty() {
                let (mut ops, mut runs, mut sent) = (Vec::new(), BTreeSet::new(), Vec::new());
                while let Some((producer, owner)) = pending.pop() {
                    let old_run = owner.as_ref().map(|o| o.run).filter(|&run| run != by);
                    let more = 1 + usize::from(old_run.is_some_and(|run| !runs.contains(&run)));
                    if ops.len() + runs.len() + more > AT_ONCE {
                        pending.push((producer, owner));
                        break;
                    }
                    let value = owned_by(by, owner.as_ref(), now_ms);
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
}

/// The record of a producer owned by `by`, taken from `owner` at `now_ms`, or claimed when nobody
/// owned it. Only the earlier owners replaced more than 5 minutes ago before the first one
/// replaced since are left out: each was replaced by the clock of the run that took the producer,
/// so a later one can look older.
pub(crate) fn owned_by(by: RunId, owner: Option<&Owner>, now_ms: u64) -> OwnerValue {
    let old = |&&(_, replaced_ms): &&(RunId, u64)| replaced_ms + HISTORY_MS < now_ms;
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
