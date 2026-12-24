//! Helpers shared by the case files. They return a [`Failure`] instead of panicking, because a
//! case is an `async` function and `#[track_caller]` does nothing on one; the `step` of a table
//! row says which row failed.

use std::fmt::Debug;

pub mod config;
pub mod group;
pub mod local;

use crate::list_offsets::{LATEST, Query, list_all};
use bytes::Bytes;
use mds_kafka_conformance::{Client, Ctx, Failure, Target, TargetKind};
use mds_kafka_protocol::{
    ErrorCode, InitProducerIdRequest, InitProducerIdResponse, ProduceRequest, Request,
    create_topics_request::{CreatableTopic, CreatableTopicConfig, CreateTopicsRequest},
    create_topics_response::CreatableTopicResult,
    metadata_request::{MetadataRequest, MetadataRequestTopic},
    metadata_response::{MetadataResponse, MetadataResponseTopic},
    produce_request::{PartitionProduceData, TopicProduceData},
    produce_response::PartitionProduceResponse,
    record::{Record, deflated, inflated},
};

/// A value of a protocol type whose fields `set` fills in: the generated types cannot be built
/// with a struct expression.
pub fn make<T: Default>(set: impl FnOnce(&mut T)) -> T {
    let mut value = T::default();
    set(&mut value);
    value
}

/// Opens a connection to the target.
pub async fn connect(ctx: &Ctx) -> Result<Client, Failure> {
    Client::connect(&ctx.target.bootstrap).await.map_err(|e| {
        Failure::new(
            "connect",
            format!("a connection to {}", ctx.target.bootstrap),
            e.to_string(),
        )
    })
}

/// Calls the broker; a transport or decoding error is a failure of `step`.
pub async fn send<Q: Request>(
    client: &mut Client,
    step: &'static str,
    version: i16,
    request: Q,
) -> Result<Q::Response, Failure> {
    client
        .call(version, request)
        .await
        .map_err(|e| Failure::new(step, "an answer", e.to_string()))
}

pub fn missing(step: &'static str, what: &str) -> Failure {
    Failure::new(step, format!("{what} present"), "absent")
}

pub fn expect_eq<T: Debug + PartialEq>(
    step: &'static str,
    expected: T,
    actual: T,
) -> Result<(), Failure> {
    if expected == actual {
        Ok(())
    } else {
        Err(Failure::new(step, expected, actual))
    }
}

/// Compares an error code, shown by name.
pub fn expect_code(step: &'static str, expected: ErrorCode, actual: i16) -> Result<(), Failure> {
    let actual = ErrorCode::try_from(actual).map_or_else(
        |_| format!("unknown code {actual}"),
        |code| format!("{code:?}"),
    );
    expect_eq(step, format!("{expected:?}"), actual)
}

/// Asks for the metadata of `topics`, with auto-creation on or off.
pub async fn metadata(
    client: &mut Client,
    step: &'static str,
    version: i16,
    topics: &[&str],
    auto_create: bool,
) -> Result<MetadataResponse, Failure> {
    let topics = topics
        .iter()
        .map(|name| {
            let mut topic = MetadataRequestTopic::default();
            topic.name = Some((*name).to_owned());
            topic.topic_id = Some([0; 16]);
            topic
        })
        .collect();
    let request = MetadataRequest::default()
        .topics(Some(topics))
        .allow_auto_topic_creation(Some(auto_create))
        .include_cluster_authorized_operations(Some(false))
        .include_topic_authorized_operations(Some(false));
    send(client, step, version, request).await
}

/// The entry for `name` in a metadata answer.
pub fn topic_of<'a>(
    step: &'static str,
    response: &'a MetadataResponse,
    name: &str,
) -> Result<&'a MetadataResponseTopic, Failure> {
    let Some(topics) = response.topics.as_ref() else {
        return Err(missing(step, "topics"));
    };
    topics
        .iter()
        .find(|t| t.name.as_deref() == Some(name))
        .ok_or_else(|| missing(step, name))
}

/// Creates a topic and expects success, then waits until every partition has a leader. Kafka names
/// a leader a moment before that leader takes requests (KAFKA-14313), so on the reference this also
/// waits until every leader answers. On `manifester` it does not: a new topic must work at once.
pub async fn create_topic(
    client: &mut Client,
    step: &'static str,
    name: &str,
    partitions_wanted: i32,
) -> Result<(), Failure> {
    let answer = create_topic_result(
        client,
        step,
        7,
        create_topics_request(name, (partitions_wanted, 1), &[], false),
    )
    .await?;
    expect_code(step, ErrorCode::None, answer.error_code)?;
    crate::until!(step, {
        let answer = metadata(client, step, 12, &[name], false).await?;
        let topic = topic_of(step, &answer, name)?;
        let partitions = topic.partitions.as_deref().unwrap_or_default();
        topic.error_code == 0
            && usize::try_from(partitions_wanted).is_ok_and(|n| partitions.len() == n)
            && partitions
                .iter()
                .all(|p| p.error_code == 0 && p.leader_id >= 0)
    });
    if Target::from_env().is_ok_and(|target| target.kind == TargetKind::Reference) {
        let partitions: Vec<_> = (0..partitions_wanted).map(|p| (p, LATEST)).collect();
        let query = Query {
            topic: name,
            partitions: &partitions,
            max_num_offsets: 1,
            isolation: 0,
        };
        crate::until!(step, {
            let answers = list_all(client, step, 9, &query).await?;
            answers.iter().all(|answer| answer.error_code == 0)
        });
    }
    Ok(())
}

pub fn create_topics_request(
    name: &str,
    (partitions, replication): (i32, i16),
    configs: &[(&str, &str)],
    validate_only: bool,
) -> CreateTopicsRequest {
    let mut topic = CreatableTopic::default();
    name.clone_into(&mut topic.name);
    topic.num_partitions = partitions;
    topic.replication_factor = replication;
    topic.configs = Some(
        configs
            .iter()
            .map(|(name, value)| {
                let mut config = CreatableTopicConfig::default();
                (*name).clone_into(&mut config.name);
                config.value = Some((*value).to_owned());
                config
            })
            .collect(),
    );
    let mut request = CreateTopicsRequest::default().topics(Some(vec![topic]));
    request.timeout_ms = 30_000;
    request.validate_only = Some(validate_only);
    request
}

/// Creates a topic with `version` and returns its result.
pub async fn create_topic_result(
    client: &mut Client,
    step: &'static str,
    version: i16,
    request: CreateTopicsRequest,
) -> Result<CreatableTopicResult, Failure> {
    let answer = send(client, step, version, request).await?;
    answer
        .topics
        .and_then(|topics| topics.into_iter().next())
        .ok_or_else(|| missing(step, "a topic result"))
}

/// Evaluates `ok` (an expression that may `.await` and use `?`) until it is true, for at most
/// 10 s, and returns a failure of `step` from the calling function otherwise: Kafka makes some
/// changes visible a moment after it answers.
#[macro_export]
macro_rules! until {
    ($step:expr, $ok:expr) => {{
        let mut polls = 0;
        while !$ok {
            polls += 1;
            if polls >= 50 {
                return Err(mds_kafka_conformance::Failure::new(
                    $step,
                    "the change within 10 s",
                    "no change",
                ));
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }};
}

/// The topic ID of a topic, from a metadata answer that lists it.
pub async fn topic_id(
    client: &mut Client,
    step: &'static str,
    name: &str,
) -> Result<[u8; 16], Failure> {
    let answer = metadata(client, step, 12, &[name], false).await?;
    topic_of(step, &answer, name)?
        .topic_id
        .ok_or_else(|| missing(step, "topic_id"))
}

/// A record batch of `count` records, each with a value of `size` bytes, as a producer with
/// `producer_id`, `epoch` and `sequence` sends it. A producer id of -1 makes a plain batch.
pub fn batch(
    step: &'static str,
    (producer_id, epoch, sequence): (i64, i16, i32),
    count: i32,
    timestamp: i64,
    size: usize,
) -> Result<deflated::Batch, Failure> {
    let mut builder = inflated::Batch::builder()
        .producer_id(producer_id)
        .producer_epoch(epoch)
        .base_sequence(sequence)
        .base_timestamp(timestamp)
        .max_timestamp(timestamp)
        .last_offset_delta(count - 1);
    for offset in 0..count {
        builder = builder.record(
            Record::builder()
                .offset_delta(offset)
                .value(Some(Bytes::from(vec![b'x'; size]))),
        );
    }
    builder
        .build()
        .and_then(deflated::Batch::try_from)
        .map_err(|e| Failure::new(step, "a record batch", e.to_string()))
}

/// A produce request that sends `batch` to every `(topic, partition)` of `targets`.
pub fn produce_request(
    acks: i16,
    targets: &[(&str, i32)],
    batch: &deflated::Batch,
) -> ProduceRequest {
    let mut topics: Vec<TopicProduceData> = Vec::new();
    for &(topic, partition) in targets {
        let data = PartitionProduceData::default()
            .index(partition)
            .records(Some(deflated::Frame {
                batches: vec![batch.clone()],
            }));
        match topics.iter_mut().find(|t| t.name == topic) {
            Some(existing) => existing
                .partition_data
                .get_or_insert_with(Vec::new)
                .push(data),
            None => topics.push(
                TopicProduceData::default()
                    .name(topic.to_owned())
                    .partition_data(Some(vec![data])),
            ),
        }
    }
    ProduceRequest::default()
        .acks(acks)
        .timeout_ms(30_000)
        .topic_data(Some(topics))
}

/// Produces one batch to one partition and returns that partition's answer. A partition that was
/// just created answers NOT_LEADER_OR_FOLLOWER for a moment, so this asks again for up to 10 s.
pub async fn produce(
    client: &mut Client,
    step: &'static str,
    version: i16,
    (topic, partition): (&str, i32),
    acks: i16,
    batch: &deflated::Batch,
) -> Result<PartitionProduceResponse, Failure> {
    let mut last = None;
    for _ in 0..50 {
        let answer = send(
            client,
            step,
            version,
            produce_request(acks, &[(topic, partition)], batch),
        )
        .await?;
        let result = answer
            .responses
            .and_then(|topics| topics.into_iter().next())
            .and_then(|t| t.partition_responses)
            .and_then(|partitions| partitions.into_iter().next())
            .ok_or_else(|| missing(step, "a partition answer"))?;
        if result.error_code != i16::from(ErrorCode::NotLeaderOrFollower) {
            return Ok(result);
        }
        last = Some(result);
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    last.ok_or_else(|| missing(step, "an answer"))
}

/// Calls InitProducerId, again while the broker is still loading its transaction state, which
/// Kafka 3.9.1 does for a moment after it creates that state, even without a transactional id.
pub async fn init_producer_id_answer(
    client: &mut Client,
    step: &'static str,
    version: i16,
    transactional_id: Option<String>,
) -> Result<InitProducerIdResponse, Failure> {
    let loading = [
        i16::from(ErrorCode::CoordinatorLoadInProgress),
        i16::from(ErrorCode::CoordinatorNotAvailable),
    ];
    for _ in 0..50 {
        let mut request = InitProducerIdRequest::default();
        request.transactional_id = transactional_id.clone();
        request.transaction_timeout_ms = 60_000;
        request.producer_id = Some(-1);
        request.producer_epoch = Some(-1);
        let answer = send(client, step, version, request).await?;
        if !loading.contains(&answer.error_code) {
            return Ok(answer);
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    Err(Failure::new(
        step,
        "a producer id within 10 s",
        "the coordinator kept loading",
    ))
}

/// A producer id and epoch for an idempotent producer.
pub async fn init_producer_id(
    client: &mut Client,
    step: &'static str,
) -> Result<(i64, i16), Failure> {
    let answer = init_producer_id_answer(client, step, 5, None).await?;
    expect_code(step, ErrorCode::None, answer.error_code)?;
    Ok((answer.producer_id, answer.producer_epoch))
}

/// The current time in milliseconds, for a batch's timestamp: a batch stamped long ago is deleted
/// by Kafka's retention check, which runs every 5 minutes.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(0))
}
