//! One handler per API served. Each takes the broker state, the request context and the typed
//! request, and returns the typed response. Errors are in the response, never a closed
//! connection.
pub mod alter_configs;
pub mod api_versions;
pub mod create_partitions;
pub mod create_topics;
pub mod delete_groups;
pub mod delete_topics;
pub mod describe_cluster;
pub mod describe_configs;
pub mod describe_groups;
pub mod fetch;
pub mod find_coordinator;
pub mod heartbeat;
pub mod incremental_alter_configs;
pub mod init_producer_id;
pub mod join_group;
pub mod leave_group;
pub mod list_groups;
pub mod list_offsets;
pub mod metadata;
pub mod offset_commit;
pub mod offset_delete;
pub mod offset_fetch;
pub mod produce;
pub mod sync_group;

use crate::gate::Held;
use crate::groups::Reply;
use crate::reader::ReadError;
use crate::state::BrokerState;
use mds_kafka_broker_core::group::Request;
use mds_kafka_broker_core::ids::{TopicName, TopicPartition};
use mds_kafka_broker_core::topic::Topic;
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_protocol::{Body, ErrorCode};
use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::pin::Pin;

/// The longest group id a request may name, in bytes.
const MAX_GROUP_ID_BYTES: usize = 1_000;

/// Hands `request` to the group `name`, or refuses it when the id is empty or too long.
async fn ask_group(state: &BrokerState, name: &str, request: Request) -> Reply {
    if name.is_empty() {
        return Reply::refused(ErrorCode::InvalidGroupId);
    }
    ask_named(state, name, request).await
}

/// Hands `request` to the group `name`, which may be empty, or refuses it when the id is too long.
async fn ask_named(state: &BrokerState, name: &str, request: Request) -> Reply {
    if name.len() > MAX_GROUP_ID_BYTES {
        return Reply::refused(ErrorCode::InvalidGroupId);
    }
    state.groups().ask(&state.live(), name, request).await
}

/// The topics the catalog has under these names, in order, `None` for a name it does not have;
/// or the code a read that failed is answered with.
async fn topics_named(
    state: &BrokerState,
    names: &[&str],
) -> Result<Vec<Option<Topic>>, ErrorCode> {
    let parsed: Vec<Option<TopicName>> = names
        .iter()
        .map(|name| TopicName::parse(name).ok())
        .collect();
    let valid: Vec<TopicName> = parsed.iter().flatten().cloned().collect();
    let found = state.catalog().by_names(&valid).await;
    let mut found = found
        .map_err(|error| store_failure(&error, ErrorCode::CoordinatorNotAvailable))?
        .into_iter();
    let topic = |name: &Option<TopicName>| name.as_ref().and_then(|_| found.next().flatten());
    Ok(parsed.iter().map(topic).collect())
}

/// Where partition `index` of `topic` is, or UNKNOWN_TOPIC_OR_PARTITION when there is no such
/// topic or partition.
fn locate(topic: Option<&Topic>, index: i32) -> Result<TopicPartition, ErrorCode> {
    let found = topic.and_then(|topic| {
        let partition = u32::try_from(index)
            .ok()
            .filter(|&p| p < topic.partitions)?;
        Some(TopicPartition {
            topic: topic.num,
            partition,
        })
    });
    found.ok_or(ErrorCode::UnknownTopicOrPartition)
}

/// A response that is not ready yet, with the room it holds once it is: given back when the
/// response has been sent.
pub struct Later(Pin<Box<dyn Future<Output = (Body, Option<Held>)> + Send>>);

impl Later {
    pub fn new(response: impl Future<Output = Body> + Send + 'static) -> Self {
        Self(Box::pin(async move { (response.await, None) }))
    }

    /// A response that holds room in the fetch gate until it is sent.
    pub fn holding(response: impl Future<Output = (Body, Option<Held>)> + Send + 'static) -> Self {
        Self(Box::pin(response))
    }

    /// Waits for the response and its room.
    pub async fn ready(self) -> (Body, Option<Held>) {
        self.0.await
    }
}

impl fmt::Debug for Later {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Later")
    }
}

/// What the connection does with a request.
#[derive(Debug)]
pub enum Answer {
    /// Send this response, encoded at the request's version.
    Respond(Body),
    /// Send this response encoded at `api_version`, not the request's.
    RespondAt { api_version: i16, body: Body },
    /// Handle the connection's next request now, and send this response in its turn.
    Later(Later),
    /// Send nothing: a produce with `acks=0`.
    Nothing,
    /// Close the connection: for an API that is not advertised or that has no handler, and for a
    /// produce with `acks=0` that found an error.
    Close,
}

/// What a client may do with the cluster, as Kafka 3.9.1 answers without an authorizer: CREATE,
/// ALTER, DESCRIBE, CLUSTER_ACTION, DESCRIBE_CONFIGS, ALTER_CONFIGS and IDEMPOTENT_WRITE, one bit
/// per operation code.
const CLUSTER_OPERATIONS: i32 = 0b1_1111_1010_0000;

/// What a client may do with a topic, likewise: READ, WRITE, CREATE, DELETE, ALTER, DESCRIBE,
/// DESCRIBE_CONFIGS and ALTER_CONFIGS.
const TOPIC_OPERATIONS: i32 = 0b1101_1111_1000;

/// What a client may do with a group, likewise: READ, DELETE and DESCRIBE.
const GROUP_OPERATIONS: i32 = 0b1_0100_1000;

/// An authorized-operations field: `operations` when the client `asked`, else Kafka's default.
fn authorized(asked: bool, operations: i32) -> i32 {
    if asked { operations } else { i32::MIN }
}

/// Each item once, in order, with whether another item has its key: Kafka 3.9.1 answers a topic
/// named twice in one request once, with INVALID_REQUEST, and does not act on it.
fn once<T, K: Ord>(items: Vec<T>, key: impl Fn(&T) -> K) -> Vec<(T, bool)> {
    let repeated = repeated(&items, &key);
    let mut seen = BTreeSet::new();
    let first = items.into_iter().filter(|item| seen.insert(key(item)));
    first
        .map(|item| {
            let twice = repeated.contains(&key(&item));
            (item, twice)
        })
        .collect()
}

/// The keys that more than one of `items` has.
fn repeated<T, K: Ord>(items: &[T], key: impl Fn(&T) -> K) -> BTreeSet<K> {
    let (mut seen, mut repeated) = (BTreeSet::new(), BTreeSet::new());
    for key in items.iter().map(key) {
        if seen.contains(&key) {
            repeated.insert(key);
        } else {
            seen.insert(key);
        }
    }
    repeated
}

/// The code for a call to pulicat that did not complete. `retriable`, which clients retry,
/// when pulicat could not be reached or a write's outcome is unknown; UNKNOWN_SERVER_ERROR, which
/// they do not retry, when a stored value is corrupt or pulicat refused the call.
fn store_failure(error: &StoreError, retriable: ErrorCode) -> ErrorCode {
    match error {
        StoreError::Unavailable(_) | StoreError::OutcomeUnknown => {
            tracing::warn!(%error, "a call to pulicat did not complete");
            retriable
        }
        StoreError::Corrupt { .. } | StoreError::Rejected(_) => {
            tracing::error!(%error, "a call to pulicat failed");
            ErrorCode::UnknownServerError
        }
    }
}

/// The code a partition is answered with when its bytes could not be read.
fn read_failure(error: ReadError) -> ErrorCode {
    match error {
        ReadError::Store(error) => store_failure(&error, ErrorCode::KafkaStorageError),
        ReadError::File(error) => {
            tracing::warn!(?error, "a file could not be read");
            ErrorCode::KafkaStorageError
        }
    }
}
