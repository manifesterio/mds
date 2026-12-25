//! The group APIs: join, sync, heartbeat and leave, describe and list groups, delete groups,
//! offset commit, fetch and delete, and find the coordinator.
pub mod delete_groups;
pub mod describe_groups;
pub mod find_coordinator;
pub mod heartbeat;
pub mod join_group;
pub mod leave_group;
pub mod list_groups;
pub mod offset_commit;
pub mod offset_delete;
pub mod offset_fetch;
pub mod sync_group;

use crate::groups::Reply;
use crate::handlers::store_failure;
use crate::state::BrokerState;
use mds_kafka_broker_core::group::Request;
use mds_kafka_broker_core::ids::{TopicName, TopicPartition};
use mds_kafka_broker_core::topic::Topic;
use mds_kafka_protocol::ErrorCode;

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

/// What a client may do with a group, likewise: READ, DELETE and DESCRIBE.
const GROUP_OPERATIONS: i32 = 0b1_0100_1000;
