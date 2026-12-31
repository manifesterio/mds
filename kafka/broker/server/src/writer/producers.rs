//! The idempotent producers a run owns, as its committer remembers them, and the verdicts on
//! their batches. A new run starts with none.
use super::{Closed, fix};
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::ids::{ProducerId, RunId, TopicPartition};
use mds_kafka_broker_core::producer::{ProducerState, Verdict};
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::owners::{OWNERS_AT_ONCE, Owners};
use mds_kafka_broker_storage::rebuild::Footers;
use mds_kafka_protocol::ErrorCode;
use pulicat_proto::v1::Version;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;
use tokio::time::Instant;

/// How long a producer not used is remembered, as Kafka's `producer.id.expiration.ms`.
const FORGOTTEN_AFTER: Duration = Duration::from_hours(24);

/// How often what is no longer used is dropped from memory.
const SWEEP_EVERY: Duration = Duration::from_mins(1);

/// Where a batch of a producer is, as the committer knows it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Place {
    /// Stored at this base offset.
    Offset(i64),
    /// Stored by the commit under way: the batch at this index of its file.
    InFile(usize),
}

#[derive(Debug)]
struct Remembered {
    /// Whether the run knows it still owns the producer: false once another run took one of its
    /// producers, until the producer's owner is read again.
    verified: bool,
    used: Instant,
    partitions: HashMap<TopicPartition, ProducerState<Place>>,
}

/// The producers the run owns and their states, the version of `pt/{run}` it knows, and the
/// footers it read to rebuild producers.
#[derive(Debug, Default)]
pub(super) struct Producers {
    remembered: HashMap<ProducerId, Remembered>,
    pub(super) taken: Option<Version>,
    footers: Footers,
    /// When unused producers and footers were last dropped.
    swept: Option<Instant>,
}

impl Producers {
    /// Makes sure that run `run` owns each producer of `file` and knows its state, for the
    /// batches not answered yet. The owners of the producers it does not know it owns are read:
    /// one nobody owns is left to be claimed by the commit; one this run owns but forgot is
    /// rebuilt from its files; one another run owns is taken and rebuilt, unless this run
    /// remembers it, which means it was taken from this run: its batches are answered
    /// NOT_LEADER_OR_FOLLOWER and it is forgotten. A producer whose owner or state could not be
    /// read is answered KAFKA_STORAGE_ERROR, and tried again at its next batch.
    pub(super) async fn own(
        &mut self,
        owners: &Owners,
        run: RunId,
        file: &Closed,
        fixed: &mut [Option<ErrorCode>],
    ) {
        let now = Instant::now();
        if self
            .swept
            .is_none_or(|swept| now.duration_since(swept) >= SWEEP_EVERY)
        {
            if let Err(error) = self.forget_idle(owners, run, now).await {
                tracing::warn!(%error, "could not delete the owners of idle producers");
            }
            self.footers.forget_unused(owners);
            self.swept = Some(now);
        }
        let unsure: BTreeSet<ProducerId> = (0..fixed.len())
            .filter(|&i| fixed[i].is_none())
            .filter_map(|i| file.sequenced[i].map(|batch| batch.producer))
            .filter(|p| !self.remembered.get(p).is_some_and(|r| r.verified))
            .collect();
        if unsure.is_empty() {
            return;
        }
        let unsure: Vec<ProducerId> = unsure.into_iter().collect();
        let read = match owners.read(&unsure).await {
            Ok(read) => read,
            Err(error) => {
                tracing::warn!(%error, "could not read the owners of producers");
                return answer(fixed, file, &unsure, ErrorCode::KafkaStorageError);
            }
        };
        let (mut takes, mut lost, mut rebuilt) = (Vec::new(), Vec::new(), BTreeMap::new());
        for (producer, owner) in unsure.into_iter().zip(read) {
            let ours = owner.as_ref().map(|owner| owner.run == run);
            match (ours, self.remembered.get_mut(&producer)) {
                (Some(true), Some(remembered)) => remembered.verified = true,
                (Some(true), None) => {
                    let earlier = owner.iter().flat_map(|o| &o.earlier);
                    let runs = earlier.map(|&(earlier, _)| earlier).chain([run]);
                    rebuilt.insert(producer, runs.collect());
                }
                (Some(false), None) => takes.push((producer, owner)),
                (Some(false), Some(_)) => lost.push(producer),
                (None, _) => {}
            }
            if ours != Some(true) {
                self.remembered.remove(&producer);
            }
        }
        answer(fixed, file, &lost, ErrorCode::NotLeaderOrFollower);
        if !takes.is_empty() {
            let taking: Vec<ProducerId> = takes.iter().map(|(producer, _)| *producer).collect();
            match owners.take(run, takes).await {
                Ok(owned) => {
                    for (producer, earlier) in owned {
                        rebuilt.insert(producer, earlier.into_iter().collect());
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "could not take producers");
                    answer(fixed, file, &taking, ErrorCode::KafkaStorageError);
                }
            }
        }
        if rebuilt.is_empty() {
            return;
        }
        match self.footers.rebuild(owners, &rebuilt).await {
            Ok(states) => {
                for &producer in rebuilt.keys() {
                    let remembered = Remembered {
                        verified: true,
                        used: now,
                        partitions: HashMap::new(),
                    };
                    self.remembered.insert(producer, remembered);
                }
                for ((producer, at), state) in states {
                    if let Some(remembered) = self.remembered.get_mut(&producer) {
                        remembered.partitions.insert(at, state);
                    }
                }
            }
            Err(error) => {
                tracing::warn!(?error, "could not rebuild producers");
                let rebuilt: Vec<ProducerId> = rebuilt.into_keys().collect();
                answer(fixed, file, &rebuilt, ErrorCode::KafkaStorageError);
            }
        }
    }

    /// Forgets the producers not used for a day, and deletes the owner of each that is still the
    /// run's, so that the next batch of one claims it anew. An owner that could not be deleted goes
    /// with the records of the run, once that is fenced.
    async fn forget_idle(
        &mut self,
        owners: &Owners,
        run: RunId,
        now: Instant,
    ) -> Result<(), StoreError> {
        let idle = self
            .remembered
            .extract_if(|_, producer| now.duration_since(producer.used) >= FORGOTTEN_AFTER);
        let idle: Vec<ProducerId> = idle.map(|(producer, _)| producer).collect();
        for page in idle.chunks(OWNERS_AT_ONCE) {
            let read = page.iter().copied().zip(owners.read(page).await?);
            let ours = read.filter_map(|(producer, owner)| {
                let owner = owner.filter(|owner| owner.run == run)?;
                Some((producer, owner))
            });
            owners.forget(&ours.collect::<Vec<_>>()).await?;
        }
        Ok(())
    }

    /// The verdict on each batch of `file`, in the order they came, on a copy of the states: a
    /// batch to store is noted in the copy at its index, so that a second copy of it is its
    /// duplicate. A batch without a producer is stored; one answered already is refused with
    /// its answer. A producer not remembered starts unknown.
    pub(super) fn verdicts(
        &self,
        file: &Closed,
        fixed: &[Option<ErrorCode>],
    ) -> Vec<Verdict<Place>> {
        let mut copy: HashMap<(ProducerId, TopicPartition), ProducerState<Place>> = HashMap::new();
        let batches = file.places.iter().zip(&file.sequenced).enumerate();
        batches
            .map(|(i, (place, sequenced))| match (fixed[i], sequenced) {
                (Some(code), _) => Verdict::Refuse(code),
                (None, None) => Verdict::Store,
                (None, Some(batch)) => {
                    let state = copy
                        .entry((batch.producer, place.at))
                        .or_insert_with(|| self.state(batch.producer, place.at));
                    let verdict = state.verdict(batch);
                    if verdict == Verdict::Store {
                        state.record(batch, Some(Place::InFile(i)));
                    }
                    verdict
                }
            })
            .collect()
    }

    /// The producers of the batches `kept` that the run does not remember: nobody owns them.
    pub(super) fn claims(&self, file: &Closed, kept: &[usize]) -> Vec<ProducerId> {
        let producers = kept.iter().filter_map(|&i| file.sequenced[i]);
        let new = producers
            .map(|batch| batch.producer)
            .filter(|producer| !self.remembered.contains_key(producer));
        new.collect::<BTreeSet<_>>().into_iter().collect()
    }

    /// Notes the batches `kept` as stored, in order, each at its base offset in `bases`. This
    /// gives the states the verdicts were given on, with the offsets now known.
    pub(super) fn stored(&mut self, file: &Closed, kept: &[usize], bases: &[Option<i64>]) {
        let now = Instant::now();
        for &i in kept {
            let Some(batch) = &file.sequenced[i] else {
                continue;
            };
            let remembered = self
                .remembered
                .entry(batch.producer)
                .or_insert_with(|| Remembered {
                    verified: true,
                    used: now,
                    partitions: HashMap::new(),
                });
            remembered.used = now;
            let state = remembered.partitions.entry(file.places[i].at).or_default();
            state.record(batch, bases[i].map(Place::Offset));
        }
    }

    /// Forgets the producers of `file`, so that their next use rebuilds them from the files.
    pub(super) fn forget(&mut self, file: &Closed) {
        for batch in file.sequenced.iter().flatten() {
            self.remembered.remove(&batch.producer);
        }
    }

    /// Notes that a producer was taken from the run, `pt/{run}` now at `taken`: which one is not
    /// known, so the owner of each remembered producer is read again before it is next used.
    pub(super) fn taken_from(&mut self, taken: Option<Version>) {
        self.taken = taken;
        for remembered in self.remembered.values_mut() {
            remembered.verified = false;
        }
    }

    fn state(&self, producer: ProducerId, at: TopicPartition) -> ProducerState<Place> {
        let remembered = self.remembered.get(&producer);
        let state = remembered.and_then(|r| r.partitions.get(&at));
        state.cloned().unwrap_or_default()
    }
}

/// Answers with `code` the batches of `file` not answered yet of each of `producers`.
fn answer(
    fixed: &mut [Option<ErrorCode>],
    file: &Closed,
    producers: &[ProducerId],
    code: ErrorCode,
) {
    let of = |batch: Option<Sequenced>| batch.is_some_and(|b| producers.contains(&b.producer));
    fix(fixed, file, |_, batch| of(batch), code);
}
