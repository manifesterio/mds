//! The topics produce requests name, kept for a short time. A commit checks that its topics still
//! exist, so a topic kept too long can delay a change but never store data for a deleted topic.
use mds_kafka_broker_core::batch::ProduceConfigs;
use mds_kafka_broker_core::ids::{TopicName, TopicNum};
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

    /// The topic `name`, read from the catalog when it was read 2 s ago or more, or when it has
    /// no partition `partition`. `None` when it does not exist. Concurrent reads of one name may
    /// each go to the catalog.
    ///
    /// # Errors
    /// The catalog could not be read.
    pub async fn find(
        &self,
        name: &TopicName,
        partition: u32,
    ) -> Result<Option<Arc<ProduceTopic>>, StoreError> {
        let kept = self.lock().get(name).cloned();
        if let Some((topic, read)) = kept
            && read.elapsed() < KEPT_FOR
            && partition < topic.partitions
        {
            return Ok(Some(topic));
        }
        let read = Instant::now();
        let Some(topic) = self.catalog.by_name(name).await? else {
            self.lock().remove(name);
            return Ok(None);
        };
        let topic = Arc::new(ProduceTopic {
            num: topic.num,
            partitions: topic.partitions,
            configs: ProduceConfigs::of(&topic.configs),
        });
        self.lock().insert(name.clone(), (Arc::clone(&topic), read));
        Ok(Some(topic))
    }

    /// Forgets the topic numbered `num`, which a commit found deleted.
    pub fn forget(&self, num: TopicNum) {
        self.lock().retain(|_, (topic, _)| topic.num != num);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<TopicName, (Arc<ProduceTopic>, Instant)>> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
