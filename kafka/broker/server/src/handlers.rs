//! One handler per API served. Each takes the broker state, the request context and the typed
//! request, and returns the typed response. Errors are in the response, never a closed
//! connection.
pub mod alter_configs;
pub mod api_versions;
pub mod create_partitions;
pub mod create_topics;
pub mod delete_records;
pub mod delete_topics;
pub mod describe_cluster;
pub mod describe_configs;
pub mod fetch;
pub mod groups;
pub mod incremental_alter_configs;
pub mod init_producer_id;
pub mod list_offsets;
pub mod metadata;
pub mod produce;

use crate::gate::Held;
use crate::reader::ReadError;
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_protocol::{Body, ErrorCode};
use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::pin::Pin;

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

/// The code a partition is answered with when its bytes could not be read. A partition of a topic
/// deleted after the request found it is answered as Kafka 3.9.1 answers one it no longer has.
fn read_failure(error: ReadError) -> ErrorCode {
    match error {
        ReadError::Trimmed(_) => ErrorCode::OffsetOutOfRange,
        ReadError::Deleted => ErrorCode::UnknownTopicOrPartition,
        ReadError::Store(error) => store_failure(&error, ErrorCode::KafkaStorageError),
        ReadError::File(error) => {
            tracing::warn!(?error, "a file could not be read");
            ErrorCode::KafkaStorageError
        }
    }
}
