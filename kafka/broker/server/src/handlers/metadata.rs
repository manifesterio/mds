//! Metadata.
use crate::handlers::{CLUSTER_OPERATIONS, TOPIC_OPERATIONS, authorized, once, store_failure};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::cluster::client_zone;
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::ids::{NodeId, TopicId, TopicName};
use mds_kafka_broker_core::topic::Topic;
use mds_kafka_broker_storage::catalog::{Catalog, CreateError, NewTopic};
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_protocol::metadata_request::MetadataRequestTopic;
use mds_kafka_protocol::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use mds_kafka_protocol::{ErrorCode, MetadataRequest, MetadataResponse};
use std::collections::BTreeSet;
use std::time::Duration;
use tokio::time::sleep;

const ZERO: [u8; 16] = [0; 16];

/// A topic as a request asks for it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Asked {
    Id([u8; 16]),
    Name(String),
    /// Neither a name nor an id the version allows.
    Nothing,
}

/// Lists the live brokers with their zones, the cluster id and, as the controller, the broker
/// this client is told to use (see `BrokerState::broker_for`), and the topics asked: all of them
/// when the list is null (at version 0, also when it is empty), else each once, by id from
/// version 12 and otherwise by name. Every partition names that same broker as its leader and
/// only replica, with leader epoch -1.
///
/// A client that names no zone while the live brokers are in more than one zone is logged as a
/// warning on each Metadata it sends: about every 5 minutes for a client at its defaults.
///
/// A missing topic is created when the request, the cluster and its name allow it; as Kafka
/// 3.9.1, the request that creates it answers UNKNOWN_TOPIC_OR_PARTITION. A lookup that cannot
/// reach pulicat answers LEADER_NOT_AVAILABLE, which clients retry; a list of all topics is read
/// again until it can be answered whole.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: MetadataRequest,
) -> MetadataResponse {
    let live = state.live();
    let leader = state.broker_for(&live, &ctx.client);
    let client_id = ctx.client.client_id.as_deref();
    if client_zone(client_id).is_none() && live.zones() > 1 {
        tracing::warn!(
            client_id,
            "the client names no zone, so it may be sent to another zone"
        );
    }
    let topics = match request.topics {
        Some(asked) if !asked.is_empty() || ctx.api_version > 0 => {
            let allowed = request.allow_auto_topic_creation.unwrap_or(true);
            let auto_create = allowed && state.cluster().auto_create;
            lookup(state, asked, ctx.api_version, auto_create, leader).await
        }
        _ => every_topic(state.catalog())
            .await
            .iter()
            .map(|t| listed(t, leader))
            .collect(),
    };
    let operations = request.include_topic_authorized_operations == Some(true);
    let topics = topics.into_iter().map(|topic| {
        topic.topic_authorized_operations(Some(authorized(operations, TOPIC_OPERATIONS)))
    });
    let brokers = live.iter().map(|broker| {
        MetadataResponseBroker::default()
            .node_id(broker.node_id.0)
            .host(broker.host.clone())
            .port(i32::from(broker.port))
            .rack(broker.zone.as_ref().map(ToString::to_string))
    });
    let cluster_operations = request.include_cluster_authorized_operations == Some(true);
    MetadataResponse::default()
        .throttle_time_ms(Some(0))
        .brokers(Some(brokers.collect()))
        .cluster_id(Some(state.cluster().cluster_id.clone()))
        .controller_id(Some(leader.0))
        .topics(Some(topics.collect()))
        .cluster_authorized_operations(Some(authorized(cluster_operations, CLUSTER_OPERATIONS)))
}

async fn lookup(
    state: &BrokerState,
    asked: Vec<MetadataRequestTopic>,
    version: i16,
    auto_create: bool,
    leader: NodeId,
) -> Vec<MetadataResponseTopic> {
    let catalog = state.catalog();
    let asked = asked.into_iter().map(|t| {
        match (t.topic_id.filter(|id| *id != ZERO && version >= 12), t.name) {
            (Some(id), _) => Asked::Id(id),
            (None, Some(name)) => Asked::Name(name),
            (None, None) => Asked::Nothing,
        }
    });
    let asked: Vec<Asked> = once(asked.collect(), Clone::clone)
        .into_iter()
        .map(|a| a.0)
        .collect();
    let names = asked.iter().filter_map(|a| match a {
        Asked::Name(name) => TopicName::parse(name).ok(),
        _ => None,
    });
    let names: Vec<TopicName> = names.collect();
    let mut found = catalog.by_names(&names).await.map(Vec::into_iter);
    let mut topics = Vec::with_capacity(asked.len());
    let mut listed_names = BTreeSet::new();
    for asked in asked {
        let topic = match asked {
            Asked::Nothing => missing(None, ZERO, ErrorCode::InvalidRequest),
            Asked::Id(id) => match catalog.by_id(TopicId(id)).await {
                Ok(Some(topic)) => listed(&topic, leader),
                Ok(None) => missing(None, id, ErrorCode::UnknownTopicId),
                Err(error) => missing(None, id, lookup_failed(&error)),
            },
            Asked::Name(text) => match (TopicName::parse(&text), found.as_mut()) {
                (Err(_), _) => missing(Some(text), ZERO, ErrorCode::InvalidTopicException),
                (Ok(name), Ok(found)) => match found.next().flatten() {
                    Some(topic) => listed(&topic, leader),
                    None if auto_create && !name.is_internal() => {
                        missing(Some(text), ZERO, create(state, name).await)
                    }
                    None => missing(Some(text), ZERO, ErrorCode::UnknownTopicOrPartition),
                },
                (Ok(_), Err(error)) => missing(Some(text), ZERO, lookup_failed(error)),
            },
        };
        // A topic asked by name and by id is listed once.
        if topic.error_code != 0 || listed_names.insert(topic.name.clone()) {
            topics.push(topic);
        }
    }
    topics
}

/// Creates a missing topic for Metadata. Its answer is Kafka 3.9.1's for the request that
/// creates a topic, also when another broker created it first.
async fn create(state: &BrokerState, name: TopicName) -> ErrorCode {
    let new = NewTopic {
        name,
        partitions: state.cluster().num_partitions,
        replication_factor: 1,
        configs: ConfigOverrides::default(),
    };
    match state.catalog().create(new, false).await {
        Ok(_) | Err(CreateError::AlreadyExists) => ErrorCode::UnknownTopicOrPartition,
        Err(CreateError::Store(error)) => lookup_failed(&error),
        Err(CreateError::TooLarge) => ErrorCode::UnknownServerError,
    }
}

/// Every topic. A list without some of them would tell clients those are gone, so the list is
/// read again until it can be answered; a broker cut off from pulicat for 9 s closes its
/// connections anyway.
async fn every_topic(catalog: &Catalog) -> Vec<Topic> {
    loop {
        match catalog.all().await {
            Ok(topics) => return topics,
            Err(StoreError::Unavailable(why)) => {
                tracing::warn!(why, "could not list the topics; reading them again");
            }
            Err(error) => {
                tracing::error!(%error, "could not list the topics; reading them again in 1 s");
                sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

/// LEADER_NOT_AVAILABLE, which clients retry, never UNKNOWN_TOPIC_OR_PARTITION, which would tell
/// them the topic is gone.
fn lookup_failed(error: &StoreError) -> ErrorCode {
    store_failure(error, ErrorCode::LeaderNotAvailable)
}

fn listed(topic: &Topic, leader: NodeId) -> MetadataResponseTopic {
    let count = i32::try_from(topic.partitions).unwrap_or(i32::MAX);
    let partitions = (0..count).map(|index| {
        MetadataResponsePartition::default()
            .error_code(0)
            .partition_index(index)
            .leader_id(leader.0)
            .leader_epoch(Some(-1))
            .replica_nodes(Some(vec![leader.0]))
            .isr_nodes(Some(vec![leader.0]))
            .offline_replicas(Some(Vec::new()))
    });
    MetadataResponseTopic::default()
        .error_code(0)
        .name(Some(topic.name.to_string()))
        .topic_id(Some(topic.id.0))
        .is_internal(Some(false))
        .partitions(Some(partitions.collect()))
}

fn missing(name: Option<String>, id: [u8; 16], code: ErrorCode) -> MetadataResponseTopic {
    // Kafka 3.9.1 marks the group and transaction topics internal, but not the metadata log.
    let internal = name.as_deref().is_some_and(|name| {
        name != "__cluster_metadata" && TopicName::parse(name).is_ok_and(|n| n.is_internal())
    });
    MetadataResponseTopic::default()
        .error_code(code.into())
        .name(name)
        .topic_id(Some(id))
        .is_internal(Some(internal))
        .partitions(Some(Vec::new()))
}
