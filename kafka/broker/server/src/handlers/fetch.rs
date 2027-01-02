//! Fetch.
use super::{Answer, Later, read_failure, store_failure};
use crate::ranges::Served;
use crate::reader::Reader;
use crate::state::{BrokerState, RequestContext};
use futures::future::join_all;
use mds_kafka_broker_core::fetch::pick;
use mds_kafka_broker_core::ids::{TopicId, TopicName, TopicNum, TopicPartition};
use mds_kafka_broker_storage::log::Bounds;
use mds_kafka_protocol::fetch_request::FetchTopic;
use mds_kafka_protocol::fetch_response::{FetchableTopicResponse, PartitionData};
use mds_kafka_protocol::record::deflated::{BATCH_OVERHEAD, Batch, Frame};
use mds_kafka_protocol::{Body, ErrorCode, FetchRequest, FetchResponse};
use std::time::Duration;
use tokio::time::{Instant, sleep_until, timeout_at};

/// The first version that names topics by id.
const FIRST_BY_ID: i16 = 13;

/// The isolation level that reads only committed records.
const READ_COMMITTED: i8 = 1;

/// A partition of the request.
struct Ask {
    index: i32,
    offset: i64,
    max_bytes: usize,
    place: Result<TopicPartition, ErrorCode>,
}

/// A topic of the request, as the answer names it.
struct Asked {
    name: Option<String>,
    id: Option<[u8; 16]>,
    asks: Vec<Ask>,
}

/// What was read of a partition.
struct Read {
    at: TopicPartition,
    bounds: Bounds,
    batches: Vec<Batch>,
    /// What served the batches, in their order: each source, and how many batches it gave.
    served: Vec<(Served, usize)>,
    bytes: usize,
    /// Whether the batches reach the end of the partition.
    at_end: bool,
    /// The bytes there from the offset asked to the end, at most the partition's limit, as Kafka
    /// 3.9.1 counts them toward `min_bytes`.
    there: usize,
}

impl Read {
    /// Keeps the batches that fit `limit`, and the first whatever its size when `may_pass`.
    fn cut(&mut self, limit: usize, may_pass: bool) {
        let (mut bytes, mut kept) = (0, 0);
        for batch in &self.batches {
            let size = BATCH_OVERHEAD + batch.record_data.len();
            if bytes + size > limit && !(may_pass && kept == 0) {
                break;
            }
            bytes += size;
            kept += 1;
        }
        if kept < self.batches.len() {
            self.batches.truncate(kept);
            self.at_end = false;
        }
        self.bytes = bytes;
    }

    /// Counts the bytes of the batches, which are those that are sent, by what served each.
    fn count(&self) {
        let mut batches = self.batches.iter();
        for &(served, taken) in &self.served {
            let sizes = batches.by_ref().take(taken);
            let bytes: usize = sizes.map(|b| BATCH_OVERHEAD + b.record_data.len()).sum();
            served.count(0, bytes as u64);
        }
    }
}

/// The answer for each partition of a request, in order: its index and what was read.
type Got = Vec<Vec<(i32, Result<Read, ErrorCode>)>>;

/// When an answer is due: the room it has, the bytes it waits for, and the time it waits to.
#[derive(Clone, Copy)]
struct Due {
    room: usize,
    min_bytes: usize,
    by: Instant,
}

/// Answers the partitions of the request in the order it names them, as Kafka 3.9.1 does for
/// versions 4 to 17: topics are named by name up to version 12 and by id from 13. A fetch at an
/// offset inside a batch returns the whole batch. Only the first partition that has data may pass
/// the request's `max_bytes`, and each partition stops at its `partition_max_bytes` the same way.
///
/// The answer comes at once when `min_bytes` are there, else when they arrive or `max_wait_ms`
/// passes. As in Kafka 3.9.1, `min_bytes` is at most `max_bytes`, and the bytes there are those
/// read, or those up to the end of each partition, at most its `partition_max_bytes`. An offset
/// outside `start..=end` answers OFFSET_OUT_OF_RANGE, after a new read of the bounds when it is
/// past the end held; an unknown topic or partition answers UNKNOWN_TOPIC_OR_PARTITION, and an
/// unknown topic id UNKNOWN_TOPIC_ID. A partition whose file cannot be read answers
/// KAFKA_STORAGE_ERROR and the others are answered as usual; the partitions are read at once, so
/// files that hang cost one GET timeout in all. No sessions are kept: the session id is always 0.
/// `read_committed` reads like `read_uncommitted`.
///
/// Old data is read through the partition's rows. A row whose bytes do not hold the records it
/// says answers KAFKA_STORAGE_ERROR too, and a row of a lane file whose first batch stores
/// another offset than the row's base answers UNKNOWN_SERVER_ERROR: no batch of either is sent.
/// When a row holds records past the end held, the bounds are read again, so that the high
/// watermark of an answer is never below a batch in it; an offset that is below the start read
/// then is answered OFFSET_OUT_OF_RANGE. The bytes of the batches that the answer holds are
/// counted by what served them, once the answer is gathered.
///
/// The error of a partition is that of the first stretch a fetch reads of it. When batches were
/// read before a stretch that cannot be read, or that is refused, they are sent with no error,
/// and the fetch that starts at that stretch is answered its error.
///
/// Once gathered, an answer with records takes room for their bytes in the fetch gate, waiting in
/// order while there is not enough, and holds it until it is sent; an answer with none takes none.
///
/// The answer is `Answer::Later`, so the connection handles its next request meanwhile.
pub async fn handle(state: &BrokerState, ctx: &RequestContext, request: FetchRequest) -> Answer {
    let topics = request.topics.unwrap_or_default();
    let found = lookup(state, &topics, ctx.api_version >= FIRST_BY_ID).await;
    let asked: Vec<Asked> = topics.into_iter().zip(found).map(asked).collect();
    let size = |bytes: i32| usize::try_from(bytes).unwrap_or(0);
    let wait = Duration::from_millis(u64::try_from(request.max_wait_ms).unwrap_or(0));
    let room = request.max_bytes.map_or(usize::MAX, size);
    let due = Due {
        room,
        min_bytes: size(request.min_bytes).min(room),
        by: Instant::now() + wait,
    };
    let committed = request.isolation_level == Some(READ_COMMITTED);
    let (reader, gate) = (state.reader().clone(), state.fetch_gate().clone());
    Answer::Later(Later::holding(async move {
        let got = gather_until_due(&reader, &asked, due).await;
        let reads = got.iter().flatten();
        let reads = || reads.clone().filter_map(|(_, read)| read.as_ref().ok());
        // Once an answer, after it was cut to its room: a gather that is read again counts nothing.
        reads().for_each(Read::count);
        let bytes = reads().map(|read| read.bytes).sum::<usize>();
        let room = if bytes == 0 {
            None
        } else {
            gate.admit(bytes).await
        };
        (Body::from(response(asked, got, committed)), room)
    }))
}

/// The number and partition count of each requested topic, or the code it is answered with. A
/// topic named by name is read from the catalog at its newest state, since the name may now be
/// another topic's; one named by id is taken from the topics kept, since an id names one topic.
async fn lookup(
    state: &BrokerState,
    topics: &[FetchTopic],
    by_id: bool,
) -> Vec<Result<(TopicNum, u32), ErrorCode>> {
    let found: Result<Vec<_>, _> = if by_id {
        let highest = |topic: &FetchTopic| {
            let partitions = topic.partitions.iter().flatten();
            let highest = partitions.map(|p| p.partition).max().unwrap_or(0);
            u32::try_from(highest).unwrap_or(0)
        };
        let wanted: Vec<(TopicId, u32)> = topics
            .iter()
            .map(|t| (TopicId(t.topic_id.unwrap_or_default()), highest(t)))
            .collect();
        let found = state.topics().by_ids(&wanted).await;
        found.map(|found| {
            let found = found.into_iter();
            found.map(|t| t.map(|t| (t.num, t.partitions))).collect()
        })
    } else {
        let wanted: Vec<Option<TopicName>> = topics
            .iter()
            .map(|t| TopicName::parse(t.topic.as_ref()?).ok())
            .collect();
        let asked: Vec<TopicName> = wanted.iter().flatten().cloned().collect();
        state.catalog().by_names(&asked).await.map(|found| {
            let mut found = found.into_iter();
            wanted
                .iter()
                .map(|w| w.as_ref().and_then(|_| found.next().flatten()))
                .map(|t| t.map(|t| (t.num, t.partitions)))
                .collect()
        })
    };
    let unknown = if by_id {
        ErrorCode::UnknownTopicId
    } else {
        ErrorCode::UnknownTopicOrPartition
    };
    match found {
        Ok(found) => found.into_iter().map(|t| t.ok_or(unknown)).collect(),
        Err(error) => {
            let code = store_failure(&error, ErrorCode::KafkaStorageError);
            topics.iter().map(|_| Err(code)).collect()
        }
    }
}

/// The partitions of a requested topic, each with where it is or the code it is answered with.
fn asked((topic, found): (FetchTopic, Result<(TopicNum, u32), ErrorCode>)) -> Asked {
    let place = |index: i32| {
        let (num, partitions) = found?;
        let partition = u32::try_from(index).ok().filter(|&p| p < partitions);
        let partition = partition.ok_or(ErrorCode::UnknownTopicOrPartition)?;
        Ok(TopicPartition {
            topic: num,
            partition,
        })
    };
    let asks = topic.partitions.iter().flatten().map(|p| Ask {
        index: p.partition,
        offset: p.fetch_offset,
        max_bytes: usize::try_from(p.partition_max_bytes).unwrap_or(0),
        place: place(p.partition),
    });
    Asked {
        name: topic.topic.clone(),
        id: topic.topic_id,
        asks: asks.collect(),
    }
}

/// Reads the partitions, and again after the ends move until the answer is due: when a partition
/// has an error, when `min_bytes` are there, or at the time it waits to.
async fn gather_until_due(reader: &Reader, topics: &[Asked], due: Due) -> Got {
    loop {
        let got = gather(reader, topics, due.room).await;
        let reads = || {
            got.iter()
                .flatten()
                .filter_map(|(_, read)| read.as_ref().ok())
        };
        let failed = got.iter().flatten().any(|(_, read)| read.is_err());
        let ends: Vec<(TopicPartition, u64)> = reads()
            .filter(|read| read.at_end)
            .map(|read| (read.at, read.bounds.end))
            .collect();
        // A fetch that reached the end of a partition says so, whether it waits or not.
        let at_end: Vec<TopicPartition> = ends.iter().map(|&(at, _)| at).collect();
        reader.reached(&at_end);
        if failed
            || reads().map(|r| r.bytes).sum::<usize>() >= due.min_bytes
            || reads().map(|r| r.there).sum::<usize>() >= due.min_bytes
            || Instant::now() >= due.by
        {
            return got;
        }
        if ends.is_empty() {
            sleep_until(due.by).await;
        } else {
            let _ = timeout_at(due.by, reader.moved(&ends)).await;
        }
    }
}

/// One read of every partition, sharing `room` in order. The partitions are read at once, each
/// as if it came first, so that files that hang make them all wait only once; each is then cut to
/// the room the partitions before it left.
async fn gather(reader: &Reader, topics: &[Asked], mut room: usize) -> Got {
    let places: Vec<TopicPartition> = topics
        .iter()
        .flat_map(|topic| &topic.asks)
        .filter_map(|ask| ask.place.ok())
        .collect();
    let mut bounds = match reader.bounds(&places).await {
        Ok(found) => found.into_iter().map(Ok).collect(),
        Err(error) => {
            let code = store_failure(&error, ErrorCode::KafkaStorageError);
            places.iter().map(|_| Err(code)).collect::<Vec<_>>()
        }
    }
    .into_iter();
    let asks = topics.iter().flat_map(|topic| &topic.asks);
    let reads: Vec<_> = asks
        .map(|ask| {
            let found = ask.place.map(|at| {
                let found = bounds.next().unwrap_or(Err(ErrorCode::UnknownServerError));
                (at, found)
            });
            async move { read_partition(reader, ask, found?, room).await }
        })
        .collect();
    let mut reads = join_all(reads).await.into_iter();
    let mut first = true;
    let mut got = Vec::with_capacity(topics.len());
    for topic in topics {
        let mut partitions = Vec::with_capacity(topic.asks.len());
        for ask in &topic.asks {
            let mut read = reads.next().unwrap_or(Err(ErrorCode::UnknownServerError));
            if let Ok(read) = &mut read {
                read.cut(room.min(ask.max_bytes), first);
                room = room.saturating_sub(read.bytes);
                first &= read.bytes == 0;
            }
            partitions.push((ask.index, read));
        }
        got.push(partitions);
    }
    got
}

/// Reads one partition from its offset, over as many stretches as there is room for, and its
/// first batch whatever its size. A stretch that fails ends the read when batches were read
/// before it, and is the partition's error when none were.
async fn read_partition(
    reader: &Reader,
    ask: &Ask,
    (at, found): (TopicPartition, Result<Bounds, ErrorCode>),
    room: usize,
) -> Result<Read, ErrorCode> {
    let mut bounds = found?;
    let offset = u64::try_from(ask.offset).map_err(|_| ErrorCode::OffsetOutOfRange)?;
    if offset > bounds.end {
        // The bounds held may be old, and a consumer told OFFSET_OUT_OF_RANGE resets its position.
        let fresh = reader.fresh(at).await;
        bounds = fresh.map_err(|e| store_failure(&e, ErrorCode::KafkaStorageError))?;
    }
    if offset < bounds.start || offset > bounds.end {
        return Err(ErrorCode::OffsetOutOfRange);
    }
    let limit = room.min(ask.max_bytes);
    let (mut batches, mut served, mut bytes, mut next) = (Vec::new(), Vec::new(), 0, offset);
    while next < bounds.end {
        let left = limit.saturating_sub(bytes);
        if left == 0 && bytes > 0 {
            break;
        }
        let read = async {
            let stretch = reader.read(at, next, bounds).await.map_err(read_failure)?;
            let row = stretch.served != Served::Unsplit;
            let end = stretch.base + u64::from(stretch.records);
            if row && end > bounds.end {
                // A row can hold records committed since the bounds held were read, and the answer
                // names no end before a batch in it. The start may have moved past the offset
                // meanwhile too, and no batch is sent from below the start that the answer names.
                let fresh = reader.fresh(at).await;
                let fresh = fresh.map_err(|e| store_failure(&e, ErrorCode::KafkaStorageError))?;
                if next < fresh.start {
                    return Err(ErrorCode::OffsetOutOfRange);
                }
                bounds = fresh;
            }
            let (storage, fault) = (ErrorCode::KafkaStorageError, ErrorCode::UnknownServerError);
            let unfit = |code: ErrorCode| {
                tracing::error!(?at, next, "the bytes of a row are not what the row says");
                code
            };
            // The batches of a lane file carry their offsets: a row that leads to other batches is
            // a fault of what is stored, and none is sent with an offset written over its own.
            if stretch.numbered && stretch.bytes.get(..8) != Some(&stretch.base.to_be_bytes()[..]) {
                return Err(unfit(fault));
            }
            let picked = pick(&stretch.bytes, stretch.base, next, left, bytes == 0);
            let picked = picked.map_err(|_| if row { storage } else { fault })?;
            // A row of a lane file whose bytes are not whole batches, hold more records than it
            // says, or hold none at an offset of its own is answered as an object that cannot be
            // read. No batch is missing for want of room when the whole stretch fits. The records
            // of the other rows were counted when their bytes were read.
            let none = picked.batches.is_empty() && (bytes == 0 || left >= stretch.bytes.len());
            if stretch.numbered && (none || picked.next_offset > end) {
                return Err(unfit(storage));
            }
            Ok((stretch.served, picked))
        };
        let (source, picked) = match read.await {
            Ok(read) => read,
            // What was read before a stretch that fails is sent without its error: the next
            // fetch starts at that stretch, and is answered the error.
            Err(_) if bytes > 0 => break,
            Err(code) => return Err(code),
        };
        if picked.batches.is_empty() {
            break;
        }
        bytes += picked.bytes;
        next = picked.next_offset;
        served.push((source, picked.batches.len()));
        batches.extend(picked.batches);
    }
    let at_end = next >= bounds.end;
    // Short of the end, what is left did not fit within the limit, or cannot be read: either
    // way the answer does not wait for it.
    let there = if at_end {
        bytes.min(ask.max_bytes)
    } else {
        ask.max_bytes
    };
    Ok(Read {
        at,
        bounds,
        batches,
        served,
        bytes,
        at_end,
        there,
    })
}

fn response(topics: Vec<Asked>, got: Got, committed: bool) -> FetchResponse {
    let responses = topics.into_iter().zip(got).map(|(topic, got)| {
        let partitions = got
            .into_iter()
            .map(|(index, read)| partition(index, read, committed));
        FetchableTopicResponse::default()
            .topic(topic.name)
            .topic_id(topic.id)
            .partitions(Some(partitions.collect()))
    });
    FetchResponse::default()
        .throttle_time_ms(Some(0))
        .error_code(Some(0))
        .session_id(Some(0))
        .responses(Some(responses.collect()))
}

/// A partition's answer. An error has no records and offsets of -1, as Kafka 3.9.1 sends it, and
/// so has a partition that has nothing to return. A topic or partition that is not there lists no
/// aborted transactions, an empty list; one that is out of range lists none, null.
fn partition(index: i32, read: Result<Read, ErrorCode>, committed: bool) -> PartitionData {
    let answer = PartitionData::default()
        .partition_index(index)
        .preferred_read_replica(Some(-1));
    match read {
        Ok(read) => {
            let (start, end) = (read.bounds.start, read.bounds.end);
            let offset = |offset: u64| i64::try_from(offset).unwrap_or(i64::MAX);
            let records = (!read.batches.is_empty()).then_some(Frame {
                batches: read.batches,
            });
            answer
                .error_code(ErrorCode::None.into())
                .high_watermark(offset(end))
                .last_stable_offset(Some(offset(end)))
                .log_start_offset(Some(offset(start)))
                .aborted_transactions(committed.then(Vec::new))
                .records(records)
        }
        Err(code) => {
            let missing = matches!(
                code,
                ErrorCode::UnknownTopicOrPartition | ErrorCode::UnknownTopicId
            );
            answer
                .error_code(code.into())
                .high_watermark(-1)
                .last_stable_offset(Some(-1))
                .log_start_offset(Some(-1))
                .aborted_transactions(missing.then(Vec::new))
        }
    }
}
