//! OffsetFetch.
use super::topics_named;
use crate::groups::{Fetch, Found};
use crate::handlers::{Answer, Later, store_failure};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::group::CommittedOffset;
use mds_kafka_broker_core::ids::{TopicNum, TopicPartition};
use mds_kafka_protocol::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions,
    OffsetFetchResponseTopic, OffsetFetchResponseTopics,
};
use mds_kafka_protocol::{ErrorCode, OffsetFetchRequest, OffsetFetchResponse};
use std::collections::BTreeMap;

/// A topic a request asks for, with the partitions asked.
type Asked = (String, Vec<i32>);

/// A group a request asks for: its id and its topics, `None` for every topic that has an offset.
struct Group {
    id: String,
    topics: Option<Vec<Asked>>,
}

/// How one group is asked: the partitions that are in the catalog, where they are, or why the
/// group was not asked.
struct Fetching {
    group: Group,
    /// The topic numbers of the topics named, in order; `None` for a topic the catalog lacks.
    nums: Vec<Option<TopicNum>>,
    fetch: Result<Fetch, ErrorCode>,
}

/// Versions 1 to 9; version 0 answers UNSUPPORTED_VERSION for every partition asked.
/// Versions 1 to 7 name one group; later ones list groups, each with its own topics and its own
/// error. The group id may be empty. Reads the offsets from pulicat, not from memory, and skips
/// topics that are no longer in the catalog. From version 7 a client may ask for stable offsets
/// only, so a partition with a commit in flight answers UNSTABLE_OFFSET_COMMIT. While the group is
/// loading it answers COORDINATOR_LOAD_IN_PROGRESS.
///
/// Answers `Answer::Later`, so that the connection handles its next request while the group
/// loads, a join waits for the others, or a write is on its way.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: OffsetFetchRequest,
) -> Answer {
    let version = ctx.api_version;
    let stable = request.require_stable.unwrap_or_default();
    let groups = groups_of(version, request);
    if version == 0 {
        return Answer::Respond(refused_v0(&groups).into());
    }
    let live = state.live();
    let mut fetching = Vec::new();
    for group in groups {
        let (nums, fetch) = if group.id.len() > super::MAX_GROUP_ID_BYTES {
            (Vec::new(), Err(ErrorCode::InvalidGroupId))
        } else {
            match places(state, group.topics.as_deref()).await {
                Err(error) => (Vec::new(), Err(error)),
                Ok((nums, asked)) => {
                    let fetch = state.groups().offsets(&live, &group.id, asked, stable);
                    (nums, Ok(fetch.await))
                }
            }
        };
        fetching.push(Fetching { group, nums, fetch });
    }
    let catalog = state.catalog().clone();
    Answer::Later(Later::new(async move {
        let mut answered = Vec::new();
        for Fetching { group, nums, fetch } in fetching {
            let found = match fetch {
                Ok(fetch) => fetch.wait().await,
                Err(error) => Err(error),
            };
            let names = match (&group.topics, &found) {
                (None, Ok(_)) => catalog.all().await.map(|all| {
                    all.into_iter()
                        .map(|topic| (topic.num, topic.name.to_string()))
                        .collect::<BTreeMap<_, _>>()
                }),
                _ => Ok(BTreeMap::new()),
            };
            let found = match names {
                Ok(names) => found.map(|found| rows(&group, &nums, found, &names)),
                Err(error) => Err(store_failure(&error, ErrorCode::CoordinatorNotAvailable)),
            };
            let found = match found {
                Err(error) if version == 1 => Ok(failed(&group, error)),
                found => found,
            };
            answered.push((group.id, found));
        }
        respond(version, answered).into()
    }))
}

/// The groups a request asks for: the one of versions up to 7, or the list of later ones.
fn groups_of(version: i16, request: OffsetFetchRequest) -> Vec<Group> {
    if version >= 8 {
        let groups = request.groups.unwrap_or_default().into_iter();
        return groups
            .map(|group| Group {
                id: group.group_id,
                topics: group.topics.map(|topics| {
                    let named = topics.into_iter();
                    let named = named.map(|t| (t.name, t.partition_indexes.unwrap_or_default()));
                    named.collect()
                }),
            })
            .collect();
    }
    let topics = request.topics.map(|topics| {
        let named = topics.into_iter();
        let named = named.map(|t| (t.name, t.partition_indexes.unwrap_or_default()));
        named.collect()
    });
    vec![Group {
        id: request.group_id.unwrap_or_default(),
        topics,
    }]
}

/// The topic numbers of the topics named and the partitions to ask the group for, in the order of
/// the request; `None` to ask for every partition.
async fn places(
    state: &BrokerState,
    topics: Option<&[Asked]>,
) -> Result<(Vec<Option<TopicNum>>, Option<Vec<TopicPartition>>), ErrorCode> {
    let Some(topics) = topics else {
        return Ok((Vec::new(), None));
    };
    let names: Vec<&str> = topics.iter().map(|(name, _)| name.as_str()).collect();
    let found = topics_named(state, &names).await?;
    let nums: Vec<Option<TopicNum>> = found.iter().map(|t| t.as_ref().map(|t| t.num)).collect();
    let mut asked = Vec::new();
    for ((_, partitions), num) in topics.iter().zip(&nums) {
        for index in partitions {
            let partition = u32::try_from(*index).ok();
            if let (Some(topic), Some(partition)) = (num, partition) {
                asked.push(TopicPartition {
                    topic: *topic,
                    partition,
                });
            }
        }
    }
    Ok((nums, Some(asked)))
}

/// An answered partition: its offset, and the code it carries.
type Row = (i32, Result<Option<CommittedOffset>, ErrorCode>);

/// The topics of a group's answer: the partitions asked, each with what the group found, or every
/// partition found, for the topics the catalog still has.
fn rows(
    group: &Group,
    nums: &[Option<TopicNum>],
    found: Vec<Found>,
    names: &BTreeMap<TopicNum, String>,
) -> Vec<(String, Vec<Row>)> {
    let found: BTreeMap<TopicPartition, _> = found.into_iter().collect();
    let Some(topics) = &group.topics else {
        let mut by_topic: Vec<(String, Vec<Row>)> = Vec::new();
        for (at, offset) in found {
            let Some(name) = names.get(&at.topic) else {
                continue;
            };
            let row = (i32::try_from(at.partition).unwrap_or(i32::MAX), offset);
            match by_topic.last_mut() {
                Some((last, rows)) if last == name => rows.push(row),
                _ => by_topic.push((name.clone(), vec![row])),
            }
        }
        return by_topic;
    };
    let asked = topics.iter().zip(nums);
    let answer = asked.map(|((name, partitions), num)| {
        let rows = partitions.iter().map(|&index| {
            let at = num.zip(u32::try_from(index).ok());
            let at = at.map(|(topic, partition)| TopicPartition { topic, partition });
            let offset = at.and_then(|at| found.get(&at).cloned());
            (index, offset.unwrap_or(Ok(None)))
        });
        (name.clone(), rows.collect())
    });
    answer.collect()
}

/// Each partition asked, answered with the error that failed the whole request.
fn failed(group: &Group, error: ErrorCode) -> Vec<(String, Vec<Row>)> {
    let topics = group.topics.iter().flatten();
    let named = topics.map(|(name, partitions)| {
        let rows = partitions.iter().map(|&index| (index, Err(error)));
        (name.clone(), rows.collect())
    });
    named.collect()
}

/// The answer of version 0, which no broker of Kafka 3.9.1 serves: every partition asked is
/// refused.
fn refused_v0(groups: &[Group]) -> OffsetFetchResponse {
    let asked = groups
        .iter()
        .flat_map(|group| group.topics.iter().flatten());
    let topics = asked.map(|(name, partitions)| {
        let partitions = partitions.iter().map(|&index| {
            let missing: Row = (index, Err(ErrorCode::UnsupportedVersion));
            partition(0, &missing)
        });
        OffsetFetchResponseTopic::default()
            .name(name.clone())
            .partitions(Some(partitions.collect()))
    });
    OffsetFetchResponse::default().topics(Some(topics.collect()))
}

/// A partition of the answer of a version up to 7.
fn partition(version: i16, (index, offset): &Row) -> OffsetFetchResponsePartition {
    let (found, code) = match offset {
        Ok(Some(found)) => (Some(found), ErrorCode::None),
        Ok(None) => (None, ErrorCode::None),
        Err(code) => (None, *code),
    };
    OffsetFetchResponsePartition::default()
        .partition_index(*index)
        .committed_offset(found.map_or(-1, |o| o.offset))
        .committed_leader_epoch(
            (version >= 5).then(|| found.and_then(|o| o.leader_epoch).unwrap_or(-1)),
        )
        .metadata(Some(found.map(|o| o.metadata.clone()).unwrap_or_default()))
        .error_code(code.into())
}

/// A partition of the answer of version 8 or later.
fn partition_of_group(row: &Row) -> OffsetFetchResponsePartitions {
    let (index, offset) = row;
    let (found, code) = match offset {
        Ok(Some(found)) => (Some(found), ErrorCode::None),
        Ok(None) => (None, ErrorCode::None),
        Err(code) => (None, *code),
    };
    OffsetFetchResponsePartitions::default()
        .partition_index(*index)
        .committed_offset(found.map_or(-1, |o| o.offset))
        .committed_leader_epoch(found.and_then(|o| o.leader_epoch).unwrap_or(-1))
        .metadata(Some(found.map(|o| o.metadata.clone()).unwrap_or_default()))
        .error_code(code.into())
}

type Answered = Vec<(String, Result<Vec<(String, Vec<Row>)>, ErrorCode>)>;

/// The answer at `version`. Up to version 7 the group's error is the answer's, and at version 1,
/// which has none, each partition's; from version 8 each group has its own.
fn respond(version: i16, answered: Answered) -> OffsetFetchResponse {
    let response = OffsetFetchResponse::default().throttle_time_ms(Some(0));
    if version >= 8 {
        let groups = answered.into_iter().map(|(id, found)| {
            let group = OffsetFetchResponseGroup::default().group_id(id);
            match found {
                Ok(topics) => {
                    let topics = topics.iter().map(|(name, rows)| {
                        OffsetFetchResponseTopics::default()
                            .name(name.clone())
                            .partitions(Some(rows.iter().map(partition_of_group).collect()))
                    });
                    group
                        .topics(Some(topics.collect()))
                        .error_code(ErrorCode::None.into())
                }
                Err(error) => group.topics(Some(Vec::new())).error_code(error.into()),
            }
        });
        return response.groups(Some(groups.collect()));
    }
    let found = answered
        .into_iter()
        .next()
        .map_or(Ok(Vec::new()), |(_, found)| found);
    let (topics, error) = match found {
        Ok(topics) => (topics, ErrorCode::None),
        Err(error) => (Vec::new(), error),
    };
    let topics = topics.iter().map(|(name, rows)| {
        let rows = rows.iter().map(|row| partition(version, row));
        OffsetFetchResponseTopic::default()
            .name(name.clone())
            .partitions(Some(rows.collect()))
    });
    response
        .topics(Some(topics.collect()))
        .error_code((version >= 2).then_some(error.into()))
}
