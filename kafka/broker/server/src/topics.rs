//! The topics produce requests name, kept for a short time. A commit checks that its topics still
//! exist, so a topic kept too long can delay a change but never store data for a deleted topic.
use mds_kafka_broker_core::batch::ProduceConfigs;
use mds_kafka_broker_core::ids::{TopicId, TopicName, TopicNum};
use mds_kafka_broker_storage::catalog::Catalog;
use mds_kafka_broker_storage::kv::StoreError;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::time::Instant;

/// How long a topic is used before it is read again: how late a config change may apply.
const KEPT_FOR: Duration = Duration::from_secs(2);

/// What a produce needs of a topic.
#[derive(Debug, PartialEq, Eq)]
pub struct ProduceTopic {
    pub num: TopicNum,
    pub partitions: u32,
    pub configs: ProduceConfigs,
}

/// The topics of one run.
#[derive(Debug)]
pub struct ProduceTopics {
    catalog: Catalog,
    known: Mutex<HashMap<TopicName, (Arc<ProduceTopic>, Instant)>>,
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
            let fresh = |(name, partition): &(TopicName, u32)| {
                let (topic, at) = known.get(name)?;
                (at.elapsed() < KEPT_FOR && *partition < topic.partitions)
                    .then(|| Arc::clone(topic))
            };
            wanted.iter().map(fresh).collect()
        };
        let missing: Vec<usize> = (0..wanted.len()).filter(|&i| found[i].is_none()).collect();
        if missing.is_empty() {
            return Ok(found);
        }
        let names: Vec<TopicName> = missing.iter().map(|&i| wanted[i].0.clone()).collect();
        let topics = self.catalog.by_names(&names).await?;
        let mut known = self.lock();
        for (i, topic) in missing.into_iter().zip(topics) {
            let name = &wanted[i].0;
            let Some(topic) = topic else {
                known.remove(name);
                continue;
            };
            let topic = Arc::new(ProduceTopic {
                num: topic.num,
                partitions: topic.partitions,
                configs: ProduceConfigs::of(&topic.configs),
            });
            known.insert(name.clone(), (Arc::clone(&topic), read));
            found[i] = Some(topic);
        }
        Ok(found)
    }

    /// The topics with these ids, in that order, `None` for a topic that does not exist, kept
    /// and read as [`ProduceTopics::find`] does by name.
    ///
    /// # Errors
    /// The catalog could not be read.
    pub async fn by_ids(
        &self,
        ids: &[TopicId],
    ) -> Result<Vec<Option<Arc<ProduceTopic>>>, StoreError> {
        todo!()
    }

    /// Forgets the topic numbered `num`, which a commit found deleted.
    pub fn forget(&self, num: TopicNum) {
        self.lock().retain(|_, (topic, _)| topic.num != num);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<TopicName, (Arc<ProduceTopic>, Instant)>> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
