//! The topic catalog in the `cluster` table. Every read is linearizable and nothing is cached,
//! so a topic created, deleted or grown through one broker is seen at once through every other.
use crate::keys;
use crate::kv::Consistency::Linearizable;
use crate::kv::{AbortKind, Cond, Entry, Kv, StoreError, Submitted, corrupt, delete, put};
use crate::values::{DeletedTopicValue, TopicValue, decode_counter, encode_counter};
use mds_kafka_broker_core::configs::{ConfigError, ConfigOverrides};
use mds_kafka_broker_core::ids::{TopicId, TopicName, TopicNum};
use mds_kafka_broker_core::topic::Topic;
use prost::Message as _;
use pulicat_proto::v1::Version;
use std::slice;

/// The largest value pulicat stores.
const MAX_VALUE: usize = 64 * 1024;

/// The most keys one transactional read takes.
const READ_BATCH: usize = 100;

/// The most keys of a deleted topic deleted in one Submit: each is one of the 100 ops it holds.
const CLEARED_AT_ONCE: u32 = 100;

/// A topic to create.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewTopic {
    pub name: TopicName,
    pub partitions: u32,
    pub replication_factor: i16,
    pub configs: ConfigOverrides,
}

/// Why a create failed.
#[derive(Debug)]
pub enum CreateError {
    /// A topic with this name exists.
    AlreadyExists,
    /// The topic record would pass the 64 KiB value limit.
    TooLarge,
    Store(StoreError),
}

/// Why a delete failed.
#[derive(Debug)]
pub enum DeleteError {
    /// No topic has this number any more, for example because another broker deleted it first.
    NotFound,
    Store(StoreError),
}

/// Why growing a topic failed.
#[derive(Debug)]
pub enum GrowError {
    NotFound,
    /// The new count is not above the topic's partition count, which is `current`.
    NotAGrowth {
        current: u32,
    },
    Store(StoreError),
}

/// Why changing a topic's configs failed.
#[derive(Debug)]
pub enum AlterError {
    NotFound,
    Config(ConfigError),
    /// The topic record would pass the 64 KiB value limit.
    TooLarge,
    Store(StoreError),
}

impl From<StoreError> for CreateError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<StoreError> for DeleteError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<StoreError> for GrowError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<StoreError> for AlterError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

/// The catalog of one cluster. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Catalog {
    kv: Kv,
}

impl Catalog {
    pub fn new(kv: Kv) -> Self {
        Self { kv }
    }

    /// Creates a topic: reads the topic counter, then makes one Submit that raises the counter
    /// (checked against the version read), and puts the name key, the id key and the topic record
    /// only if each is absent. A counter that moved is read again and the Submit repeated. The
    /// name key being present answers `AlreadyExists`. The topic number and a random topic id are
    /// chosen here, and the creation time is the store's wall clock. All of it commits or none.
    /// After `StoreError::OutcomeUnknown`, which also answers a Submit that pulicat may have
    /// applied but no longer remembers, the caller may conclude nothing: the topic may or may not
    /// exist, and it reads the name again to find out.
    ///
    /// With `validate_only` it checks that the name is free and makes no Submit, and the topic it
    /// returns has number 0, which no topic is given.
    pub async fn create(&self, new: NewTopic, validate_only: bool) -> Result<Topic, CreateError> {
        if validate_only {
            let taken = self.by_name(&new.name).await?.is_some();
            return if taken {
                Err(CreateError::AlreadyExists)
            } else {
                self.proposed(new, TopicNum(0)).map(|(topic, _)| topic)
            };
        }
        let counter = keys::topics();
        loop {
            let read = self.kv.get(&counter, Linearizable).await?;
            let last = read.as_ref().map(|e| decode_counter(&e.value)).transpose();
            let num = TopicNum(last.map_err(|e| corrupt(&counter, e))?.unwrap_or(0) + 1);
            let (topic, record) = self.proposed(new.clone(), num)?;
            let at = num.0.to_string().into_bytes();
            let ops = vec![
                put(
                    counter.clone(),
                    encode_counter(num.0),
                    checked(read.map(|e| e.version)),
                ),
                put(keys::topic_name(&topic.name), at.clone(), Cond::Absent),
                put(keys::topic_id(topic.id), at, Cond::Absent),
                put(keys::topic(num), record, Cond::Absent),
            ];
            match self.kv.submit(ops).await? {
                Submitted::Committed { .. } => return Ok(topic),
                Submitted::Aborted { failed_op: 1, .. } => return Err(CreateError::AlreadyExists),
                // The counter moved, or the random id is taken.
                Submitted::Aborted {
                    failed_op: 0 | 2, ..
                } => {}
                Submitted::Aborted { .. } => {
                    let problem = "the record exists, past the topic counter";
                    return Err(corrupt(&keys::topic(num), problem).into());
                }
            }
        }
    }

    /// The topic `new` would be as number `num`, with a random id that is not zero, and its
    /// record. `TooLarge` when the record, or the deleted-topic record made of it later, would
    /// pass the value limit.
    fn proposed(&self, new: NewTopic, num: TopicNum) -> Result<(Topic, Vec<u8>), CreateError> {
        let mut id = [0; 16];
        while id == [0; 16] {
            self.kv.random(&mut id);
        }
        let topic = Topic {
            num,
            name: new.name,
            id: TopicId(id),
            partitions: new.partitions,
            replication_factor: new.replication_factor,
            configs: new.configs,
            created_ms: self.kv.now_ms(),
        };
        let record = TopicValue::from_topic(&topic);
        if !fits(&record) {
            return Err(CreateError::TooLarge);
        }
        Ok((topic, record.encode_to_vec()))
    }

    /// Deletes a topic: one Submit that removes the name key, the id key and the topic record,
    /// each checked against the version read, and puts the deleted-topic record if absent. A
    /// topic that is already gone answers `NotFound`. The topic's data is cleared later, and the
    /// number is not given out again.
    pub async fn delete(&self, num: TopicNum) -> Result<(), DeleteError> {
        let key = keys::topic(num);
        loop {
            let Some(entry) = self.kv.get(&key, Linearizable).await? else {
                return Err(DeleteError::NotFound);
            };
            let topic = topic_of(&entry, num)?;
            let index = [
                keys::topic_name(&topic.name),
                keys::topic_id(topic.id),
                key.clone(),
            ];
            let read = self.kv.transact_get(&index, Linearizable).await?;
            // A record gone since the first read is looked for again, and then not found.
            let Ok([by_name, by_id, Some(record)]) = <[_; 3]>::try_from(read) else {
                continue;
            };
            let pointers = by_name
                .zip(by_id)
                .filter(|(n, i)| [n, i].iter().all(|p| num_of(p).ok() == Some(num)));
            let Some((by_name, by_id)) = pointers else {
                return Err(corrupt(&key, "its name or id key does not point at it").into());
            };
            let deleted = DeletedTopicValue {
                topic: Some(
                    TopicValue::decode(record.value.as_slice()).map_err(|e| corrupt(&key, e))?,
                ),
                deleted_ms: self.kv.now_ms(),
            };
            let ops = vec![
                delete(by_name.key, Cond::Version(by_name.version)),
                delete(by_id.key, Cond::Version(by_id.version)),
                delete(key.clone(), Cond::Version(record.version)),
                put(
                    keys::deleted_topic(num),
                    deleted.encode_to_vec(),
                    Cond::Absent,
                ),
            ];
            match self.kv.submit(ops).await? {
                Submitted::Committed { .. } => return Ok(()),
                Submitted::Aborted {
                    kind: AbortKind::KeyExists,
                    ..
                } => {
                    let problem = "the topic is deleted and still has its record";
                    return Err(corrupt(&keys::deleted_topic(num), problem).into());
                }
                // A grow or a config change moved the record, or another delete won.
                Submitted::Aborted { .. } => {}
            }
        }
    }

    /// Raises a topic's partition count to `partitions`: reads the topic record, then makes one
    /// Submit that puts the record checked against the version read, and repeats from the read if
    /// the version moved. With `validate_only` it checks and makes no Submit. Returns the topic as
    /// it is, or would be, afterwards.
    pub async fn grow(
        &self,
        name: &TopicName,
        partitions: u32,
        validate_only: bool,
    ) -> Result<Topic, GrowError> {
        let grown = self.rewrite(name, validate_only, |topic| match topic.partitions {
            current if partitions <= current => Err(GrowError::NotAGrowth { current }),
            _ => Ok(Topic {
                partitions,
                ..topic
            }),
        });
        grown.await?.ok_or(GrowError::NotFound)
    }

    /// Reads the record of `name`, makes it what `change` returns, and puts that checked against
    /// the version read, reading again while the version moves. With `validate_only` it makes no
    /// Submit. `None` when there is no such topic.
    async fn rewrite<E: From<StoreError>>(
        &self,
        name: &TopicName,
        validate_only: bool,
        change: impl Fn(Topic) -> Result<Topic, E>,
    ) -> Result<Option<Topic>, E> {
        loop {
            let Some((topic, version)) = self.named(slice::from_ref(name)).await?.pop().flatten()
            else {
                return Ok(None);
            };
            let changed = change(topic)?;
            if validate_only {
                return Ok(Some(changed));
            }
            let record = TopicValue::from_topic(&changed).encode_to_vec();
            let ops = vec![put(
                keys::topic(changed.num),
                record,
                Cond::Version(version),
            )];
            if let Submitted::Committed { .. } = self.kv.submit(ops).await? {
                return Ok(Some(changed));
            }
        }
    }

    /// Changes a topic's configs: reads the topic record, applies `change` to its overrides, and
    /// makes one Submit that puts the record checked against the version read. If the version
    /// moved, the record is read again and `change` applied again. With `validate_only` it
    /// checks the change and makes no Submit. Returns the topic as it is, or would be,
    /// afterwards.
    ///
    /// For a topic that does not exist, `change` is still checked, on no overrides, and its
    /// refusal answered before `NotFound`, as Kafka 3.9.1 answers.
    pub async fn alter_configs(
        &self,
        name: &TopicName,
        change: impl Fn(&ConfigOverrides) -> Result<ConfigOverrides, ConfigError>,
        validate_only: bool,
    ) -> Result<Topic, AlterError> {
        let altered = self.rewrite(name, validate_only, |topic| {
            let configs = change(&topic.configs).map_err(AlterError::Config)?;
            let altered = Topic { configs, ..topic };
            if fits(&TopicValue::from_topic(&altered)) {
                Ok(altered)
            } else {
                Err(AlterError::TooLarge)
            }
        });
        match altered.await? {
            Some(topic) => Ok(topic),
            None => Err(change(&ConfigOverrides::default())
                .map_or_else(AlterError::Config, |_| AlterError::NotFound)),
        }
    }

    /// The topic with this name: one linearizable read of the name key and one of the record.
    pub async fn by_name(&self, name: &TopicName) -> Result<Option<Topic>, StoreError> {
        Ok(self.by_names(slice::from_ref(name)).await?.pop().flatten())
    }

    /// The topics with these names, in the order asked, `None` for a name that does not exist:
    /// one transactional read of the name keys and one of the records.
    pub async fn by_names(&self, names: &[TopicName]) -> Result<Vec<Option<Topic>>, StoreError> {
        let found = self.named(names).await?.into_iter();
        Ok(found.map(|found| found.map(|(topic, _)| topic)).collect())
    }

    /// The topics `names` point at, with the versions of their records.
    async fn named(
        &self,
        names: &[TopicName],
    ) -> Result<Vec<Option<(Topic, Version)>>, StoreError> {
        let index: Vec<Vec<u8>> = names.iter().map(keys::topic_name).collect();
        let found = self.through(&index).await?;
        for (name, found) in names.iter().zip(&found) {
            if let Some((topic, _)) = found.as_ref().filter(|(topic, _)| topic.name != *name) {
                return Err(corrupt(
                    &keys::topic(topic.num),
                    format!("it is not the topic {name}"),
                ));
            }
        }
        Ok(found)
    }

    /// The topics the name or id keys `index` point at, with the versions of their records: the
    /// keys are read first, then the records, each in batches. A key whose record is gone by the
    /// second read counts as absent.
    async fn through(
        &self,
        index: &[Vec<u8>],
    ) -> Result<Vec<Option<(Topic, Version)>>, StoreError> {
        let pointers = self.read(index).await?;
        let nums = pointers.iter().map(|p| p.as_ref().map(num_of).transpose());
        let nums = nums.collect::<Result<Vec<_>, _>>()?;
        let records: Vec<Vec<u8>> = nums.iter().flatten().map(|num| keys::topic(*num)).collect();
        let mut records = self.read(&records).await?.into_iter();
        let found = nums.into_iter().map(|num| {
            let Some(num) = num else { return Ok(None) };
            let record = records.next().flatten();
            record
                .map(|e| Ok((topic_of(&e, num)?, e.version)))
                .transpose()
        });
        found.collect()
    }

    /// `keys` read in batches that pulicat takes, each at one position.
    async fn read(&self, keys: &[Vec<u8>]) -> Result<Vec<Option<Entry>>, StoreError> {
        let mut found = Vec::with_capacity(keys.len());
        for batch in keys.chunks(READ_BATCH) {
            found.extend(self.kv.transact_get(batch, Linearizable).await?);
        }
        Ok(found)
    }

    /// The topic with this id.
    pub async fn by_id(&self, id: TopicId) -> Result<Option<Topic>, StoreError> {
        Ok(self.by_ids(&[id]).await?.pop().flatten())
    }

    /// The topics with these ids, in the order asked, `None` for an id that does not exist: one
    /// transactional read of the id keys and one of the records.
    pub async fn by_ids(&self, ids: &[TopicId]) -> Result<Vec<Option<Topic>>, StoreError> {
        let index: Vec<Vec<u8>> = ids.iter().map(|&id| keys::topic_id(id)).collect();
        let found = self.through(&index).await?;
        for (id, found) in ids.iter().zip(&found) {
            if let Some((topic, _)) = found.as_ref().filter(|(topic, _)| topic.id != *id) {
                return Err(corrupt(
                    &keys::topic(topic.num),
                    format!("its id is not {id}"),
                ));
            }
        }
        Ok(found
            .into_iter()
            .map(|found| found.map(|(topic, _)| topic))
            .collect())
    }

    /// Every topic, sorted by number, read in pages of the topic records.
    pub async fn all(&self) -> Result<Vec<Topic>, StoreError> {
        let entries = self.kv.scan_all(keys::TOPICS_PREFIX, Linearizable).await?;
        let topics = entries.iter().map(|entry| {
            let num = keys::topic_num(&entry.key);
            topic_of(
                entry,
                num.ok_or_else(|| corrupt(&entry.key, "no topic number"))?,
            )
        });
        let mut topics = topics.collect::<Result<Vec<_>, _>>()?;
        topics.sort_by_key(|topic| topic.num);
        Ok(topics)
    }

    /// The topics deleted before `before_ms` whose data is not all cleared yet.
    pub async fn deleted(&self, before_ms: u64) -> Result<Vec<TopicNum>, StoreError> {
        let marks = self
            .kv
            .scan_all(keys::DELETED_TOPICS_PREFIX, Linearizable)
            .await?;
        let mut found = Vec::new();
        for mark in marks {
            let num = keys::deleted_topic_num(&mark.key)
                .ok_or_else(|| corrupt(&mark.key, "not a deleted topic"))?;
            let deleted = DeletedTopicValue::decode(mark.value.as_slice())
                .map_err(|e| corrupt(&mark.key, e))?;
            if deleted.deleted_ms < before_ms {
                found.push(num);
            }
        }
        Ok(found)
    }

    /// Clears what is left of a deleted topic, one Submit a call: up to 100 of the keys of its
    /// partitions, then up to 100 of the lanes of its partitions, and with the last of those its
    /// deleted-topic record. Whether that record is left; the caller calls again until it is
    /// not. Nothing is checked: a commit and a move of a log start both require the topic's
    /// record, and the number is not given out again, so the keys of its partitions never come
    /// back.
    pub async fn clear_deleted(&self, num: TopicNum) -> Result<bool, StoreError> {
        let data = keys::topic_data(num);
        let mut page = self.kv.first(&data, CLEARED_AT_ONCE, Linearizable).await?;
        let mut cleared = page.is_empty();
        if cleared {
            let lanes = keys::lanes_of_topic(num);
            page = self.kv.first(&lanes, CLEARED_AT_ONCE, Linearizable).await?;
            // A full page leaves no room for the record.
            cleared = page.len() < CLEARED_AT_ONCE as usize;
        }
        let mut gone: Vec<Vec<u8>> = page.into_iter().map(|entry| entry.key).collect();
        if cleared {
            gone.push(keys::deleted_topic(num));
        }
        let deletes = gone.into_iter().map(|key| delete(key, Cond::Unconditional));
        self.kv.submit(deletes.collect()).await?;
        Ok(!cleared)
    }
}

/// Whether `record`, and the deleted-topic record made of it later, fit the value limit.
fn fits(record: &TopicValue) -> bool {
    let deleted = DeletedTopicValue {
        topic: Some(record.clone()),
        deleted_ms: u64::MAX,
    };
    deleted.encoded_len() <= MAX_VALUE
}

/// A put checked against `version`, or if absent when there is none.
fn checked(version: Option<Version>) -> Cond {
    version.map_or(Cond::Absent, Cond::Version)
}

/// The topic number a name or id key holds, as plain decimal.
fn num_of(entry: &Entry) -> Result<TopicNum, StoreError> {
    let num = std::str::from_utf8(&entry.value)
        .ok()
        .and_then(|n| n.parse().ok());
    num.map(TopicNum)
        .ok_or_else(|| corrupt(&entry.key, "not a topic number"))
}

/// The topic in the record of topic `num`.
fn topic_of(entry: &Entry, num: TopicNum) -> Result<Topic, StoreError> {
    let value = TopicValue::decode(entry.value.as_slice()).map_err(|e| corrupt(&entry.key, e))?;
    value.into_topic(num).map_err(|e| corrupt(&entry.key, e))
}
