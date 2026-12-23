//! The topics produce requests name, and fetch requests by id, kept for a short time. A commit
//! checks that its topics still exist, so a topic kept too long can delay a change but never store
//! data for a deleted topic. An id never names another topic, so a fetch by id may take a topic
//! kept here; a name may, so a fetch by name may not.
use mds_kafka_broker_core::batch::ProduceConfigs;
use mds_kafka_broker_core::ids::{TopicId, TopicName, TopicNum};
use mds_kafka_broker_core::topic::Topic;
use mds_kafka_broker_storage::catalog::Catalog;
use mds_kafka_broker_storage::kv::StoreError;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::time::Instant;

/// How long a topic is used before it is read again: how late a config change may apply.
const KEPT_FOR: Duration = Duration::from_secs(2);

/// What a produce or a fetch needs of a topic.
#[derive(Debug, PartialEq, Eq)]
pub struct ProduceTopic {
    pub id: TopicId,
    pub num: TopicNum,
    pub partitions: u32,
    pub configs: ProduceConfigs,
}

/// The topics kept, by name, each with the time it was read.
type Known = HashMap<TopicName, (Arc<ProduceTopic>, Instant)>;

/// The topics of one run.
#[derive(Debug)]
pub struct ProduceTopics {
    catalog: Catalog,
    known: Mutex<Known>,
}

impl ProduceTopics {
    pub fn new(catalog: Catalog) -> Self {
        Self {
            catalog,
            known: Mutex::default(),
        }
    }

    /// The topics `wanted`, each a name with the highest partition asked of it, in that order,
    /// `None` for a topic that does not exist. A topic is read from the catalog when it was read
    /// 2 s ago or more, or when it has no such partition; all those are read together. Concurrent
    /// reads of one name may each go to the catalog.
    ///
    /// # Errors
    /// The catalog could not be read.
    pub async fn find(
        &self,
        wanted: &[(TopicName, u32)],
    ) -> Result<Vec<Option<Arc<ProduceTopic>>>, StoreError> {
        let read = Instant::now();
        let mut found: Vec<Option<Arc<ProduceTopic>>> = {
            let known = self.lock();
            let fresh = |(name, partition): &(TopicName, u32)| usable(known.get(name), *partition);
            wanted.iter().map(fresh).collect()
        };
        let missing: Vec<usize> = (0..wanted.len()).filter(|&i| found[i].is_none()).collect();
        if missing.is_empty() {
            return Ok(found);
        }
        let names: Vec<TopicName> = missing.iter().map(|&i| wanted[i].0.clone()).collect();
        let topics = self.catalog.by_names(&names).await?;
        let gone = |known: &mut Known, i: usize| {
            known.remove(&wanted[i].0);
        };
        self.remember(&mut found, read, missing.into_iter().zip(topics), gone);
        Ok(found)
    }

    /// The topics `wanted`, each an id with the highest partition asked of it, in that order,
    /// `None` for a topic that does not exist, kept and read as [`ProduceTopics::find`] does by
    /// name.
    ///
    /// # Errors
    /// The catalog could not be read.
    pub async fn by_ids(
        &self,
        wanted: &[(TopicId, u32)],
    ) -> Result<Vec<Option<Arc<ProduceTopic>>>, StoreError> {
        let read = Instant::now();
        let mut found: Vec<Option<Arc<ProduceTopic>>> = {
            let known = self.lock();
            let fresh = |(id, partition): &(TopicId, u32)| {
                usable(
                    known.values().find(|(topic, _)| topic.id == *id),
                    *partition,
                )
            };
            wanted.iter().map(fresh).collect()
        };
        let missing: Vec<usize> = (0..wanted.len()).filter(|&i| found[i].is_none()).collect();
        if missing.is_empty() {
            return Ok(found);
        }
        let ids: Vec<TopicId> = missing.iter().map(|&i| wanted[i].0).collect();
        let topics = self.catalog.by_ids(&ids).await?;
        let gone = |known: &mut Known, i: usize| {
            known.retain(|_, (topic, _)| topic.id != wanted[i].0);
        };
        self.remember(&mut found, read, missing.into_iter().zip(topics), gone);
        Ok(found)
    }

    /// Keeps the topics read from the catalog at `read`, and puts each in its place in `found`;
    /// `gone` forgets the one asked at an index when the catalog has no such topic.
    fn remember(
        &self,
        found: &mut [Option<Arc<ProduceTopic>>],
        read: Instant,
        topics: impl Iterator<Item = (usize, Option<Topic>)>,
        gone: impl Fn(&mut Known, usize),
    ) {
        let mut known = self.lock();
        for (i, topic) in topics {
            let Some(topic) = topic else {
                gone(&mut known, i);
                continue;
            };
            let kept = Arc::new(ProduceTopic {
                id: topic.id,
                num: topic.num,
                partitions: topic.partitions,
                configs: ProduceConfigs::of(&topic.configs),
            });
            known.insert(topic.name, (Arc::clone(&kept), read));
            found[i] = Some(kept);
        }
    }

    /// Forgets the topic numbered `num`, which a commit found deleted.
    pub fn forget(&self, num: TopicNum) {
        self.lock().retain(|_, (topic, _)| topic.num != num);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The topic kept, if it was read less than 2 s ago and has the partition.
fn usable(
    kept: Option<&(Arc<ProduceTopic>, Instant)>,
    partition: u32,
) -> Option<Arc<ProduceTopic>> {
    let (topic, at) = kept?;
    (at.elapsed() < KEPT_FOR && partition < topic.partitions).then(|| Arc::clone(topic))
}
