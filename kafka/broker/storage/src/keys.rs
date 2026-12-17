//! The keys of the `cluster` table. Numbers are plain decimal. Every scan prefix ends with `/`.
use mds_kafka_broker_core::ids::{NodeId, RunId, TopicId, TopicName, TopicNum};

/// The prefix of every topic record, for listing all topics.
pub const TOPICS_PREFIX: &[u8] = b"t/";

/// The prefix of every broker record, for listing the registered brokers.
pub const BROKERS_PREFIX: &[u8] = b"b/";

/// The cluster-wide settings.
pub fn cluster() -> Vec<u8> {
    b"cluster".to_vec()
}

/// The last topic number given out, as a 20-digit counter.
pub fn topics() -> Vec<u8> {
    b"topics".to_vec()
}

/// The topic with this number.
pub fn topic(num: TopicNum) -> Vec<u8> {
    format!("t/{}", num.0).into_bytes()
}

/// The number in the key of a topic record; `None` when the key is not one.
pub fn topic_num(key: &[u8]) -> Option<TopicNum> {
    let num = std::str::from_utf8(key.strip_prefix(TOPICS_PREFIX)?).ok()?;
    num.parse().ok().map(TopicNum)
}

/// The number of the topic with this name.
pub fn topic_name(name: &TopicName) -> Vec<u8> {
    format!("tn/{name}").into_bytes()
}

/// The number of the topic with this id, the id as 32 hexadecimal characters.
pub fn topic_id(id: TopicId) -> Vec<u8> {
    format!("ti/{id}").into_bytes()
}

/// A topic that is being deleted, until its data is cleared.
pub fn deleted_topic(num: TopicNum) -> Vec<u8> {
    format!("td/{}", num.0).into_bytes()
}

/// The last run number given out, as a 20-digit counter.
pub fn runs() -> Vec<u8> {
    b"runs".to_vec()
}

/// One run of a broker.
pub fn run(run: RunId) -> Vec<u8> {
    format!("r/{}", run.0).into_bytes()
}

/// The run that currently holds a node id, with its last heartbeat.
pub fn broker(node: NodeId) -> Vec<u8> {
    format!("b/{}", node.0).into_bytes()
}

/// The node id in the key of a broker record; `None` when the key is not one.
pub fn broker_node(key: &[u8]) -> Option<NodeId> {
    let id = std::str::from_utf8(key.strip_prefix(BROKERS_PREFIX)?).ok()?;
    id.parse().ok().map(NodeId)
}

/// Present once a run is fenced.
pub fn fence(run: RunId) -> Vec<u8> {
    format!("f/{}", run.0).into_bytes()
}
