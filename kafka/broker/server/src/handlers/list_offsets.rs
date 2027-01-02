//! ListOffsets.
use super::{read_failure, repeated, store_failure};
use crate::reader::{ReadError, Reader};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::fetch::{Hit, first_since, largest_above};
use mds_kafka_broker_core::ids::{TopicName, TopicPartition};
use mds_kafka_broker_storage::log::Bounds;
use mds_kafka_protocol::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use mds_kafka_protocol::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use mds_kafka_protocol::{ErrorCode, ListOffsetsRequest, ListOffsetsResponse};

/// What a request asks of a partition, from its timestamp.
#[derive(Clone, Copy)]
enum Want {
    Earliest,
    Latest,
    /// The record with the largest timestamp.
    Largest,
    /// The first record at or after a time.
    Since(i64),
    /// What a log with no tiered storage has none of.
    Nothing,
}

/// A partition's answer: the offsets of version 0, newest first, or an offset and its timestamp.
enum Listed {
    Old(Vec<i64>),
    Found { offset: i64, timestamp: i64 },
}

impl Listed {
    /// The answer to an offset that has no timestamp.
    fn at(offset: u64) -> Self {
        Self::Found {
            offset: signed(offset),
            timestamp: -1,
        }
    }

    /// What a partition with an error is answered with.
    fn none(version: i16) -> Self {
        if version == 0 {
            Self::Old(Vec::new())
        } else {
            Self::Found {
                offset: -1,
                timestamp: -1,
            }
        }
    }
}

fn signed(offset: u64) -> i64 {
    i64::try_from(offset).unwrap_or(i64::MAX)
}

/// Answers versions 0 to 9, reading at the newest state of pulicat (`Consistency::Linearizable`):
/// the earliest offset of a partition, its latest, or the first offset whose timestamp is at or
/// after the one asked.
///
/// As Kafka 3.9.1 answers, a timestamp before -1 is UNSUPPORTED_VERSION unless it is -2, or -3,
/// -4 or -5 at the version that added it (7, 8 and 9), even on a topic that does not exist; a
/// partition asked twice answers INVALID_REQUEST each time; the leader epoch is 0 for an answer
/// that names an offset and -1 for one that does not. Version 0 lists the latest offset and the
/// earliest, up to `max_num_offsets`, for a time not yet reached, and none for a time passed;
/// Kafka lists the offsets of its segments that were last written before the time.
///
/// A timestamp is searched from the start of the partition, batch by batch, and a batch whose
/// header says that none of its records is at that time is not read; neither is a row of old
/// data that says so. One partition's error never changes another's answer.
pub async fn handle(
    state: &BrokerState,
    ctx: &RequestContext,
    request: ListOffsetsRequest,
) -> ListOffsetsResponse {
    let version = ctx.api_version;
    let now_ms = signed(state.wall().now_ms());
    let topics = request.topics.unwrap_or_default();
    let mut placed = place(state, version, &topics).await.into_iter();
    let mut answers = Vec::with_capacity(topics.len());
    for topic in topics {
        let mut partitions = Vec::new();
        for ask in topic.partitions.iter().flatten() {
            let listed = match placed.next() {
                Some(Ok((at, bounds))) => {
                    list(state.reader(), (version, now_ms), ask, (at, bounds)).await
                }
                Some(Err(code)) => Err(code),
                None => Err(ErrorCode::UnknownServerError),
            };
            partitions.push(partition(version, ask.partition_index, listed));
        }
        answers.push(
            ListOffsetsTopicResponse::default()
                .name(topic.name)
                .partitions(Some(partitions)),
        );
    }
    ListOffsetsResponse::default()
        .throttle_time_ms(Some(0))
        .topics(Some(answers))
}

/// Where each partition of a request of `version` is, in the order of the request, or the code it
/// is answered with: a timestamp the version does not have is refused before its topic is looked
/// up. The topics are read from the catalog and the bounds from the logs, each in one call at the
/// newest state.
async fn place(
    state: &BrokerState,
    version: i16,
    topics: &[ListOffsetsTopic],
) -> Vec<Result<(TopicPartition, Bounds), ErrorCode>> {
    let names: Vec<Option<TopicName>> = topics
        .iter()
        .map(|topic| TopicName::parse(&topic.name).ok())
        .collect();
    let wanted: Vec<TopicName> = names.iter().flatten().cloned().collect();
    let found = state.catalog().by_names(&wanted).await;
    let mut found = found
        .map(Vec::into_iter)
        .map_err(|error| store_failure(&error, ErrorCode::KafkaStorageError));
    let asked: Vec<(&str, i32)> = topics
        .iter()
        .flat_map(|topic| {
            let partitions = topic.partitions.iter().flatten();
            partitions.map(|ask| (topic.name.as_str(), ask.partition_index))
        })
        .collect();
    let twice = repeated(&asked, |&key| key);
    let mut places = Vec::with_capacity(asked.len());
    for (topic, name) in topics.iter().zip(&names) {
        let this = match (&mut found, name) {
            (Ok(found), Some(_)) => Ok(found.next().flatten()),
            (Ok(_), None) => Ok(None),
            (Err(code), _) => Err(*code),
        };
        for ask in topic.partitions.iter().flatten() {
            let index = ask.partition_index;
            let place = if twice.contains(&(topic.name.as_str(), index)) {
                Err(ErrorCode::InvalidRequest)
            } else if let Err(code) = want(version, ask.timestamp) {
                Err(code)
            } else {
                let unknown = ErrorCode::UnknownTopicOrPartition;
                let topic = this.as_ref().map_err(|&code| code);
                topic.and_then(|topic| {
                    let topic = topic.as_ref().ok_or(unknown)?;
                    let partition = u32::try_from(index).ok().filter(|&p| p < topic.partitions);
                    Ok(TopicPartition {
                        topic: topic.num,
                        partition: partition.ok_or(unknown)?,
                    })
                })
            };
            places.push(place);
        }
    }
    let at: Vec<TopicPartition> = places.iter().flatten().copied().collect();
    let mut bounds = match state.reader().newest_bounds(&at).await {
        Ok(bounds) => Ok(bounds.into_iter()),
        Err(error) => Err(store_failure(&error, ErrorCode::KafkaStorageError)),
    };
    places
        .into_iter()
        .map(|place| {
            let at = place?;
            match &mut bounds {
                Ok(bounds) => Ok((at, bounds.next().ok_or(ErrorCode::UnknownServerError)?)),
                Err(code) => Err(*code),
            }
        })
        .collect()
}

/// The answer for one partition asked, for a request of `version` made at `now_ms`.
async fn list(
    reader: &Reader,
    (version, now_ms): (i16, i64),
    ask: &ListOffsetsPartition,
    (at, bounds): (TopicPartition, Bounds),
) -> Result<Listed, ErrorCode> {
    let want = want(version, ask.timestamp)?;
    if version == 0 {
        let room = usize::try_from(ask.max_num_offsets.unwrap_or(1));
        let room = room.map_err(|_| ErrorCode::UnknownServerError)?;
        return Ok(Listed::Old(old_offsets(want, bounds, now_ms, room)));
    }
    match want {
        Want::Earliest => Ok(Listed::at(bounds.start)),
        Want::Latest => Ok(Listed::at(bounds.end)),
        Want::Nothing => Ok(Listed::none(version)),
        Want::Largest | Want::Since(_) => {
            let hit = search(reader, at, bounds, want).await?;
            Ok(hit.map_or_else(
                || Listed::none(version),
                |hit| Listed::Found {
                    offset: signed(hit.offset),
                    timestamp: hit.timestamp,
                },
            ))
        }
    }
}

/// What `timestamp` asks at `version`.
fn want(version: i16, timestamp: i64) -> Result<Want, ErrorCode> {
    match timestamp {
        -2 => Ok(Want::Earliest),
        -1 => Ok(Want::Latest),
        -4 if version >= 8 => Ok(Want::Earliest),
        -3 if version >= 7 => Ok(Want::Largest),
        -5 if version >= 9 => Ok(Want::Nothing),
        time if time >= 0 => Ok(Want::Since(time)),
        _ => Err(ErrorCode::UnsupportedVersion),
    }
}

/// The offsets of version 0, newest first and at most `room`: the end and the start of the log,
/// or only the start when it is empty.
fn old_offsets(want: Want, bounds: Bounds, now_ms: i64, room: usize) -> Vec<i64> {
    let latest = if bounds.end > bounds.start {
        vec![signed(bounds.end), signed(bounds.start)]
    } else {
        vec![signed(bounds.start)]
    };
    let offsets = match want {
        Want::Earliest => vec![signed(bounds.start)],
        Want::Latest => latest,
        Want::Since(time) if time >= now_ms => latest,
        _ => Vec::new(),
    };
    offsets.into_iter().take(room).collect()
}

/// The record `want` asks for, found by going through the partition from its start, a stretch
/// at a time. When the log's start passes the search, it goes on from the new start.
///
/// A search by time scans the partition's rows once and steps through them: a row, or a range of
/// a window record, that says it is older than the time is passed without a GET, and the others
/// are read without looking them up again. What no row holds is data not yet split, which says
/// no time and is read. The largest timestamp is searched in every stretch.
async fn search(
    reader: &Reader,
    at: TopicPartition,
    mut bounds: Bounds,
    want: Want,
) -> Result<Option<Hit>, ErrorCode> {
    let (rows, since) = match want {
        Want::Since(time) => (reader.rows(at, bounds.start).await, time),
        _ => (Ok(Vec::new()), i64::MIN),
    };
    let rows = rows.map_err(|e| store_failure(&e, ErrorCode::KafkaStorageError))?;
    let (mut found, mut next) = (None, bounds.start);
    while next < bounds.end {
        // As a fetch finds it: the first row that ends past the offset, when it begins at or
        // before it. The pages of the scan are not one snapshot, so a row may begin before
        // those passed; it still holds every offset from its base to its end.
        let row = rows.get(rows.partition_point(|row| row.end <= next));
        let read = match row.filter(|row| row.base <= next) {
            Some(row) => reader.through(at, next, row, since).await,
            None => reader.read(at, next, bounds).await,
        };
        let stretch = match read {
            Err(ReadError::Trimmed(now)) => {
                // What was found lies before `next`, so it is gone too.
                (bounds, found, next) = (now, None, now.start);
                continue;
            }
            read => read.map_err(read_failure)?,
        };
        let hit = if let Want::Since(time) = want {
            first_since(&stretch.bytes, stretch.base, next, time)
        } else {
            let floor = found.map_or(-1, |hit: Hit| hit.timestamp);
            largest_above(&stretch.bytes, stretch.base, next, floor)
        };
        let hit = hit.map_err(|_| ErrorCode::UnknownServerError)?;
        found = hit.or(found);
        if hit.is_some() && matches!(want, Want::Since(_)) {
            break;
        }
        let end = stretch.base + u64::from(stretch.records);
        if end <= next {
            return Err(ErrorCode::UnknownServerError);
        }
        next = end;
    }
    Ok(found)
}

fn partition(
    version: i16,
    index: i32,
    listed: Result<Listed, ErrorCode>,
) -> ListOffsetsPartitionResponse {
    let (code, listed) = match listed {
        Ok(listed) => (ErrorCode::None, listed),
        Err(code) => (code, Listed::none(version)),
    };
    let answer = ListOffsetsPartitionResponse::default()
        .partition_index(index)
        .error_code(code.into());
    match listed {
        Listed::Old(offsets) => answer.old_style_offsets(Some(offsets)),
        Listed::Found { offset, timestamp } => answer
            .offset(Some(offset))
            .timestamp(Some(timestamp))
            .leader_epoch((version >= 4).then_some(if offset >= 0 { 0 } else { -1 })),
    }
}
