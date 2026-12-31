//! What consumers read: the answers to fetches and `ListOffsets` calls, read against the log the
//! commits and the stored objects give.
//!
//! A call is read against every topic number its name or id may have meant while it lasted. A
//! fetch by name and a `ListOffsets` call look their topics up at the newest state once they
//! arrive, so a topic deleted before such a fetch was sent is never served for it. A fetch by id
//! takes its topic from those a broker keeps, so the topic of an id may be served for
//! [`TOPIC_KEPT_MS`] after it was deleted.
use super::MOST;
use super::load::SETTLE_MS;
use super::removal::{sent_by, start_after};
use super::stored::{Entry, Log, TOPIC_KEPT_MS};
use crate::history::{
    Answer, Event, Fetch, FetchedBatch, History, Listed, Moment, Op, Violation, Write,
};
use mds_kafka_broker_core::ids::{NodeId, TopicNum, TopicPartition};
use std::collections::{BTreeMap, BTreeSet};

/// How long past its wait, and the time the network takes, a fetch may take to be answered.
pub const WAIT_SLACK_MS: u64 = 1_500;

/// How long after a commit, at most, a fetch waiting for it is answered: one poll, one wait for a
/// file, and the time the network takes.
pub const COMMIT_TO_FETCH_MS: u64 = 2_000;

/// How long after its commit a record may take to be read before a consumer that is still
/// reading is expected to have read it.
pub const READ_ALL_BY_MS: u64 = 10_000;

/// How long before a fetch was answered a failed read may have been the cause of its error: a
/// read of a file takes 5 s at most.
pub const STORAGE_ERROR_LOOKBACK_MS: u64 = 6_000;

const FETCHED: &str = "acknowledged_records_are_fetched";
const STORED: &str = "fetched_batches_are_the_stored_ones";
const BOUNDS: &str = "fetches_stay_below_the_high_watermark";
const STORAGE: &str = "storage_errors_come_from_failed_reads";
const FALL: &str = "latest_offsets_never_fall";
const COVER: &str = "latest_offsets_cover_answered_produces";
const WAITING: &str = "waiting_fetches_answer_in_time";
const WAKE: &str = "records_are_fetched_soon_after_their_commit";
const MEMORY: &str = "held_fetch_bytes_stay_within_the_limit";
const RANGE: &str = "out_of_range_answers_are_true";

const NONE: i16 = 0;
const OFFSET_OUT_OF_RANGE: i16 = 1;
const KAFKA_STORAGE_ERROR: i16 = 56;
const DUPLICATE_SEQUENCE_NUMBER: i16 = 46;

/// One topic number, its name and id, and when it may have existed.
struct Life {
    num: TopicNum,
    name: String,
    id: [u8; 16],
    /// No earlier than this the topic existed: its creation was sent then.
    created_ms: u64,
    /// No later than this the topic was deleted, when it was.
    gone_ms: u64,
}

/// Every topic number of the history.
fn lives(history: &History) -> Vec<Life> {
    let mut found: BTreeMap<TopicNum, Life> = BTreeMap::new();
    for commit in &history.commits {
        for write in &commit.writes {
            match write {
                Write::Topic {
                    num,
                    topic: Some(topic),
                } => {
                    found.entry(*num).or_insert_with(|| Life {
                        num: *num,
                        name: topic.name.clone(),
                        id: topic.topic_id,
                        created_ms: commit.sent_ms,
                        gone_ms: u64::MAX,
                    });
                }
                Write::Topic { num, topic: None } => {
                    if let Some(life) = found.get_mut(num) {
                        life.gone_ms = commit.seen_ms.unwrap_or(u64::MAX);
                    }
                }
                _ => {}
            }
        }
    }
    found.into_values().collect()
}

/// The topic numbers a fetch by this name or id may have been served for.
fn candidates(lives: &[Life], event: &Event, ask: &Fetch) -> Vec<TopicNum> {
    match ask.topic_id {
        Some(id) => may_have_meant(lives, event, TOPIC_KEPT_MS, |life| life.id == id),
        None => may_have_meant(lives, event, 0, |life| life.name == ask.topic),
    }
}

/// The topics `named` that existed while the call lasted, or were deleted no more than `kept_ms`
/// before it was sent.
fn may_have_meant(
    lives: &[Life],
    event: &Event,
    kept_ms: u64,
    named: impl Fn(&&Life) -> bool,
) -> Vec<TopicNum> {
    let lasted = |life: &&Life| {
        life.created_ms <= event.end_ms && event.start_ms <= life.gone_ms.saturating_add(kept_ms)
    };
    let found = lives.iter().filter(named).filter(lasted);
    found.map(|life| life.num).collect()
}

/// The topic numbers a `ListOffsets` call by this name may have been answered for.
fn listed_candidates(lives: &[Life], event: &Event, topic: &str) -> Vec<TopicNum> {
    may_have_meant(lives, event, 0, |life| life.name == topic)
}

/// The entries of the log by partition, each by its offset.
fn by_partition(log: &Log) -> BTreeMap<TopicPartition, BTreeMap<u64, &Entry>> {
    let mut found: BTreeMap<TopicPartition, BTreeMap<u64, &Entry>> = BTreeMap::new();
    for entry in &log.entries {
        found
            .entry(entry.at)
            .or_default()
            .insert(entry.offset, entry);
    }
    found
}

/// The partition of a call as the log numbers it, if the call names a valid one.
fn place(num: TopicNum, partition: i32) -> Option<TopicPartition> {
    Some(TopicPartition {
        topic: num,
        partition: u32::try_from(partition).ok()?,
    })
}

/// A fetch with its answer, when the answer is one of a partition.
fn answered_fetches(
    history: &History,
) -> impl Iterator<Item = (&Event, &Fetch, &crate::history::Fetched)> {
    history
        .events
        .iter()
        .filter_map(|event| match (&event.op, &event.answer) {
            (Op::Fetch(ask), Answer::Fetched(got)) => Some((event, ask, got)),
            _ => None,
        })
}

/// Why `batch` is not the one of `entry`, if it is not.
fn differs(entry: Option<&&Entry>, batch: &FetchedBatch) -> Option<String> {
    let Some(entry) = entry else {
        return Some(format!(
            "the log holds no batch at {}, where the answer has one",
            batch.base_offset
        ));
    };
    let stored = &entry.batch;
    if stored.crc != batch.crc || stored.records != batch.records {
        return Some(format!(
            "the log holds {} records with CRC {:#x} at {}, the answer {} with CRC {:#x}",
            stored.records, stored.crc, batch.base_offset, batch.records, batch.crc
        ));
    }
    let tagged = stored
        .tag
        .is_none_or(|tag| batch.tags.iter().all(|t| *t == tag));
    let counted = u32::try_from(batch.tags.len()) == Ok(batch.records);
    if !tagged || !counted {
        return Some(format!(
            "the records at {} carry tags {:?}, the log's batch {:?}",
            batch.base_offset, batch.tags, stored.tag
        ));
    }
    None
}

/// Every batch of an answered fetch is the batch the log has at its offset, with the same
/// records and CRC and tags, in some partition the name may have meant.
pub fn fetched_batches_are_the_stored_ones(history: &History) -> Vec<Violation> {
    let log = Log::of(history);
    let log = by_partition(&log);
    let lives = lives(history);
    let mut found = Vec::new();
    for (event, ask, got) in answered_fetches(history) {
        if got.error_code != NONE || got.batches.is_empty() {
            continue;
        }
        let nums = candidates(&lives, event, ask);
        let mut why = vec!["no topic of that name or id existed".to_owned()];
        let fits = nums.iter().any(|num| {
            let entries = place(*num, ask.partition).and_then(|at| log.get(&at));
            let wrong = got.batches.iter().find_map(|b| {
                let offset = u64::try_from(b.base_offset).ok();
                differs(entries.zip(offset).and_then(|(e, at)| e.get(&at)), b)
            });
            why = wrong.into_iter().collect();
            why.is_empty()
        });
        if !fits {
            found.push(Violation::new(
                STORED,
                format!(
                    "client {} fetched {}/{} from {} through node {} at {}..{} ms: {}",
                    event.client,
                    ask.topic,
                    ask.partition,
                    ask.offset,
                    event.broker.0,
                    event.start_ms,
                    event.end_ms,
                    why.join("; ")
                ),
            ));
        }
        if found.len() >= MOST {
            break;
        }
    }
    found
}

/// A fetch answered without an error returns whole batches in order, none after another with a
/// gap, the first holding the offset asked, each with a CRC that holds, and none holding an
/// offset at or past the high watermark the answer reports.
pub fn fetches_stay_below_the_high_watermark(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    for (event, ask, got) in answered_fetches(history) {
        if got.error_code != NONE {
            continue;
        }
        if let Some(problem) = unbounded(ask, got) {
            found.push(Violation::new(
                BOUNDS,
                format!(
                    "client {} fetched {}/{} from {} through node {} at {}..{} ms: {problem}",
                    event.client,
                    ask.topic,
                    ask.partition,
                    ask.offset,
                    event.broker.0,
                    event.start_ms,
                    event.end_ms
                ),
            ));
        }
        if found.len() >= MOST {
            break;
        }
    }
    found
}

fn unbounded(ask: &Fetch, got: &crate::history::Fetched) -> Option<String> {
    if ask.offset < got.log_start || ask.offset > got.high_watermark {
        return Some(format!(
            "the offset asked is outside {}..={}, the bounds reported",
            got.log_start, got.high_watermark
        ));
    }
    let mut next: Option<i64> = None;
    for (i, batch) in got.batches.iter().enumerate() {
        let end = batch.base_offset + i64::from(batch.records);
        let starts = match next {
            None => batch.base_offset <= ask.offset && ask.offset < end,
            Some(next) => batch.base_offset == next,
        };
        if !starts {
            return Some(format!(
                "batch {i} starts at {} and holds {} records, after {next:?}",
                batch.base_offset, batch.records
            ));
        }
        if end > got.high_watermark {
            return Some(format!(
                "batch {i} holds the offsets up to {}, past the high watermark {}",
                end - 1,
                got.high_watermark
            ));
        }
        if !batch.crc_holds {
            return Some(format!(
                "the CRC of batch {i} at {} does not hold",
                batch.base_offset
            ));
        }
        next = Some(end);
    }
    None
}

/// The clients that joined a group.
fn group_members(history: &History) -> BTreeSet<usize> {
    let joins = history
        .events
        .iter()
        .filter(|e| matches!(e.op, Op::JoinGroup { .. }));
    joins.map(|e| e.client).collect()
}

/// The final name of each topic number that exists once the log ends.
fn alive_at_the_end(history: &History) -> BTreeMap<TopicNum, String> {
    let mut alive = BTreeMap::new();
    for write in history.commits.iter().flat_map(|c| &c.writes) {
        match write {
            Write::Topic {
                num,
                topic: Some(topic),
            } => {
                alive.insert(*num, topic.name.clone());
            }
            Write::Topic { num, topic: None } => {
                alive.remove(num);
            }
            _ => {}
        }
    }
    alive
}

/// Every batch stored for a produce that was answered without an error, in a topic that exists at
/// the end, is read by a consumer of its partition, as stored, once the consumers had
/// [`READ_ALL_BY_MS`] since its commit. A partition no consumer fetched from is not judged, and
/// neither is what was committed too near the last answer a consumer got, nor a batch that lay
/// wholly before the start of its log by then. A member of a group reads what the group assigns it
/// and from where its offsets say, which can be late and in pieces after a rebalance; its fetches
/// are not counted.
pub fn acknowledged_records_are_fetched(history: &History) -> Vec<Violation> {
    let unread = completeness(history).unread.into_iter().take(MOST);
    unread.map(|why| Violation::new(FETCHED, why)).collect()
}

/// What [`acknowledged_records_are_fetched`] makes of the batches stored for a produce that was
/// answered without an error.
struct Completeness {
    /// How many there are.
    acknowledged: u64,
    /// How many of them it judges: those a consumer should have read.
    judged: u64,
    /// Those it judges that no consumer read, each in words.
    unread: Vec<String>,
}

fn completeness(history: &History) -> Completeness {
    let members = group_members(history);
    let mut deadline: BTreeMap<(&str, i32), u64> = BTreeMap::new();
    let mut read: BTreeSet<(&str, i32, i64, u32, u32)> = BTreeSet::new();
    for event in &history.events {
        let Op::Fetch(ask) = &event.op else { continue };
        if members.contains(&event.client) {
            continue;
        }
        let key = (ask.topic.as_str(), ask.partition);
        if let Answer::Fetched(got) = &event.answer {
            let last = deadline.entry(key).or_default();
            *last = (*last).max(event.end_ms);
            if got.error_code == NONE {
                let batches = got.batches.iter();
                read.extend(batches.map(|b| (key.0, key.1, b.base_offset, b.crc, b.records)));
            }
        }
    }
    let acknowledged: BTreeSet<u64> = history
        .events
        .iter()
        .filter_map(|event| match (&event.op, &event.answer) {
            (
                Op::Produce { batch, .. },
                Answer::Produced {
                    error_code: NONE | DUPLICATE_SEQUENCE_NUMBER,
                    ..
                },
            ) => Some(batch.tag),
            _ => None,
        })
        .collect();
    let alive = alive_at_the_end(history);
    let log = Log::of(history);
    let mut starts = BTreeMap::new();
    let mut found = Completeness {
        acknowledged: 0,
        judged: 0,
        unread: Vec::new(),
    };
    for entry in &log.entries {
        let Some(tag) = entry.batch.tag.filter(|tag| acknowledged.contains(tag)) else {
            continue;
        };
        found.acknowledged += 1;
        let (Some(name), Ok(partition)) = (
            alive.get(&entry.at.topic),
            i32::try_from(entry.at.partition),
        ) else {
            continue;
        };
        let Some(&until) = deadline.get(&(name.as_str(), partition)) else {
            continue;
        };
        let commit = &history.commits[entry.commit];
        let committed = commit.seen_ms.unwrap_or(commit.sent_ms);
        if committed + READ_ALL_BY_MS > until {
            continue;
        }
        let start = *(starts.entry(entry.at))
            .or_insert_with(|| start_after(history, entry.at, sent_by(history, until)));
        if entry.offset + u64::from(entry.batch.records) <= start {
            continue;
        }
        found.judged += 1;
        let offset = i64::try_from(entry.offset).unwrap_or(i64::MAX);
        let was_read = read.contains(&(
            name.as_str(),
            partition,
            offset,
            entry.batch.crc,
            entry.batch.records,
        ));
        if !was_read {
            found.unread.push(format!(
                "the batch {tag:#x} of {} records at {offset} of {name}/{partition}, \
                 committed by {committed} ms, was not read by {until} ms",
                entry.batch.records
            ));
        }
    }
    found
}

/// A call is answered `KAFKA_STORAGE_ERROR` only when, within [`STORAGE_ERROR_LOOKBACK_MS`]
/// before its answer, a read of S3 failed or was held up for its broker, or a call of its broker
/// to pulicat met a fault.
pub fn storage_errors_come_from_failed_reads(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    for event in &history.events {
        let error_code = match &event.answer {
            Answer::Fetched(got) => got.error_code,
            Answer::Listed(listed) => listed.error_code,
            _ => continue,
        };
        if error_code != KAFKA_STORAGE_ERROR {
            continue;
        }
        let from = event.start_ms.saturating_sub(STORAGE_ERROR_LOOKBACK_MS);
        let blamed = |(node, at): &(NodeId, u64)| {
            *node == event.broker && (from..=event.end_ms).contains(at)
        };
        if history.read_faults.iter().any(blamed) || history.link_faults.iter().any(blamed) {
            continue;
        }
        found.push(Violation::new(
            STORAGE,
            format!(
                "client {} was answered KAFKA_STORAGE_ERROR by node {} at {}..{} ms to {:?}, and no \
                 read of S3 or pulicat failed for that node since {from} ms",
                event.client, event.broker.0, event.start_ms, event.end_ms, event.op
            ),
        ));
        if found.len() >= MOST {
            break;
        }
    }
    found
}

/// A `ListOffsets` call for the latest offset that was answered, with the partition it answers for
/// when its name means one topic only.
struct Latest<'a> {
    event: &'a Event,
    at: TopicPartition,
    offset: i64,
}

fn latest_answers<'a>(history: &'a History, lives: &[Life]) -> Vec<Latest<'a>> {
    let mut found = Vec::new();
    for event in &history.events {
        let (
            Op::ListOffsets {
                topic,
                partition,
                moment: Moment::Latest,
                ..
            },
            Answer::Listed(Listed {
                error_code: NONE,
                offset,
                ..
            }),
        ) = (&event.op, &event.answer)
        else {
            continue;
        };
        let nums = listed_candidates(lives, event, topic);
        if let [num] = nums.as_slice()
            && *offset >= 0
            && let Some(at) = place(*num, *partition)
        {
            found.push(Latest {
                event,
                at,
                offset: *offset,
            });
        }
    }
    found
}

/// The latest offset of a partition never falls from one call to a call sent after it was
/// answered.
pub fn latest_offsets_never_fall(history: &History) -> Vec<Violation> {
    let lives = lives(history);
    let answers = latest_answers(history, &lives);
    let mut found = Vec::new();
    for later in &answers {
        let before = answers.iter().filter(|earlier| {
            earlier.at == later.at && earlier.event.end_ms < later.event.start_ms
        });
        let Some(highest) = before.max_by_key(|earlier| earlier.offset) else {
            continue;
        };
        if later.offset < highest.offset {
            found.push(Violation::new(
                FALL,
                format!(
                    "the latest offset of {}/{} was {} at {}..{} ms through node {}, and {} at \
                     {}..{} ms through node {} after it",
                    later.at.topic.0,
                    later.at.partition,
                    highest.offset,
                    highest.event.start_ms,
                    highest.event.end_ms,
                    highest.event.broker.0,
                    later.offset,
                    later.event.start_ms,
                    later.event.end_ms,
                    later.event.broker.0
                ),
            ));
        }
        if found.len() >= MOST {
            break;
        }
    }
    found
}

/// The latest offset of a partition covers every batch a produce was answered for before the call
/// was sent.
pub fn latest_offsets_cover_answered_produces(history: &History) -> Vec<Violation> {
    let lives = lives(history);
    let answers = latest_answers(history, &lives);
    if answers.is_empty() {
        return Vec::new();
    }
    let log = Log::of(history);
    let mut ends: BTreeMap<(u64, i64), (TopicPartition, i64, u64)> = BTreeMap::new();
    let by_tag: BTreeMap<u64, Vec<&Entry>> = {
        let mut by_tag: BTreeMap<u64, Vec<&Entry>> = BTreeMap::new();
        for entry in &log.entries {
            if let Some(tag) = entry.batch.tag {
                by_tag.entry(tag).or_default().push(entry);
            }
        }
        by_tag
    };
    for event in &history.events {
        let (
            Op::Produce { batch, .. },
            Answer::Produced {
                error_code: NONE,
                base_offset,
            },
        ) = (&event.op, &event.answer)
        else {
            continue;
        };
        let stored = by_tag
            .get(&batch.tag)
            .into_iter()
            .flatten()
            .find(|e| i64::try_from(e.offset) == Ok(*base_offset));
        if let Some(entry) = stored {
            let end = *base_offset + i64::from(entry.batch.records);
            ends.insert((batch.tag, *base_offset), (entry.at, end, event.end_ms));
        }
    }
    let mut found = Vec::new();
    for answer in &answers {
        let missed = ends.iter().find(|(_, (at, end, answered))| {
            *at == answer.at && *answered < answer.event.start_ms && *end > answer.offset
        });
        if let Some((_, (_, end, answered))) = missed {
            found.push(Violation::new(
                COVER,
                format!(
                    "the latest offset of {}/{} was {} at {}..{} ms through node {}, and a produce \
                     answered at {answered} ms before it stored up to {end}",
                    answer.at.topic.0,
                    answer.at.partition,
                    answer.offset,
                    answer.event.start_ms,
                    answer.event.end_ms,
                    answer.event.broker.0
                ),
            ));
        }
        if found.len() >= MOST {
            break;
        }
    }
    found
}

/// Once the faults have ended and settled, a fetch is answered within its wait and
/// [`WAIT_SLACK_MS`]; one that gets no answer fails only to connect.
pub fn waiting_fetches_answer_in_time(history: &History) -> Vec<Violation> {
    let Some(settled) = history.healed_ms.map(|at| at + SETTLE_MS) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for event in &history.events {
        let Op::Fetch(ask) = &event.op else { continue };
        if event.start_ms < settled {
            continue;
        }
        let allowed = u64::try_from(ask.max_wait_ms).unwrap_or(0) + WAIT_SLACK_MS;
        let late = match &event.answer {
            Answer::Fetched(_) => event.end_ms - event.start_ms > allowed,
            Answer::None(why) => !why.starts_with("connect:"),
            _ => false,
        };
        if late {
            found.push(Violation::new(
                WAITING,
                format!(
                    "client {} fetched {}/{} from {} through node {} at {} ms, after the heal \
                     settled at {settled} ms, waiting {} ms at most, and got {:?} at {} ms",
                    event.client,
                    ask.topic,
                    ask.partition,
                    ask.offset,
                    event.broker.0,
                    event.start_ms,
                    ask.max_wait_ms,
                    event.answer,
                    event.end_ms
                ),
            ));
        }
        if found.len() >= MOST {
            break;
        }
    }
    found
}

/// Once the faults have ended and settled, a fetch at the offset of a batch that was committed at
/// least [`COMMIT_TO_FETCH_MS`] before returns it, unless it wants more bytes than the batch holds; and one that was sent before the batch was
/// committed, and would still be waiting, is answered within [`COMMIT_TO_FETCH_MS`] after the
/// commit was seen.
pub fn records_are_fetched_soon_after_their_commit(history: &History) -> Vec<Violation> {
    let Some(settled) = history.healed_ms.map(|at| at + SETTLE_MS) else {
        return Vec::new();
    };
    let lives = lives(history);
    let log = Log::of(history);
    let log = by_partition(&log);
    let mut found = Vec::new();
    for event in &history.events {
        let (Op::Fetch(ask), Answer::Fetched(got)) = (&event.op, &event.answer) else {
            continue;
        };
        if event.start_ms < settled || got.error_code != NONE {
            continue;
        }
        let nums = candidates(&lives, event, ask);
        let [num] = nums.as_slice() else {
            continue;
        };
        let stored = place(*num, ask.partition)
            .and_then(|at| log.get(&at))
            .zip(u64::try_from(ask.offset).ok())
            .and_then(|(entries, offset)| entries.get(&offset));
        let Some(entry) = stored else { continue };
        let commit = &history.commits[entry.commit];
        let Some(seen) = commit.seen_ms else { continue };
        let wanted = u64::try_from(ask.min_bytes).is_ok_and(|n| n <= entry.batch.len);
        let due = seen + COMMIT_TO_FETCH_MS;
        let waits_until = event.start_ms + u64::try_from(ask.max_wait_ms).unwrap_or(0);
        let problem = if !wanted {
            None
        } else if event.start_ms >= due {
            let returned = got
                .batches
                .first()
                .is_some_and(|b| b.base_offset == ask.offset);
            (!returned).then(|| {
                format!(
                    "it was committed at {}..{seen} ms and not returned",
                    commit.sent_ms
                )
            })
        } else if event.start_ms <= commit.sent_ms && commit.sent_ms >= settled && waits_until > due
        {
            (event.end_ms > due).then(|| {
                format!(
                    "it was committed at {}..{seen} ms and the fetch was not answered by {due} ms",
                    commit.sent_ms
                )
            })
        } else {
            None
        };
        if let Some(problem) = problem {
            found.push(Violation::new(
                WAKE,
                format!(
                    "client {} fetched {}/{} from {} through node {} at {}..{} ms: the batch at \
                     the offset asked: {problem}",
                    event.client,
                    ask.topic,
                    ask.partition,
                    ask.offset,
                    event.broker.0,
                    event.start_ms,
                    event.end_ms
                ),
            ));
        }
        if found.len() >= MOST {
            break;
        }
    }
    found
}

/// No broker process holds more bytes of fetched records than it is told it may, counted in
/// whole KiB.
pub fn held_fetch_bytes_stay_within_the_limit(history: &History) -> Vec<Violation> {
    let limit = history.fetch_memory.div_ceil(1024) * 1024;
    let over = history
        .fetch_held_bytes
        .iter()
        .filter(|(_, _, bytes)| *bytes > limit);
    over.map(|(node, at, bytes)| {
        Violation::new(
            MEMORY,
            format!(
                "node {} held {bytes} bytes of fetched records at {at} ms, past {limit}",
                node.0
            ),
        )
    })
    .collect()
}

/// The records a partition held at least at `at_ms`: its high watermark after the commits seen
/// by then.
fn held_by(history: &History, at: TopicPartition, at_ms: u64) -> i64 {
    let writes = history
        .commits
        .iter()
        .filter(|c| c.seen_ms.is_some_and(|seen| seen <= at_ms))
        .flat_map(|c| &c.writes);
    let mut marks = writes.filter_map(|w| match w {
        Write::HighWatermark {
            at: mark,
            value: Some(value),
        } if *mark == at => Some(*value),
        _ => None,
    });
    marks
        .next_back()
        .map_or(0, |v| i64::try_from(v).unwrap_or(i64::MAX))
}

/// An `OFFSET_OUT_OF_RANGE` answer is true: the offset was past the end of the log when the call
/// was sent, or before its start by the time the call was answered, for one of the topics its name
/// may have meant. Both only rise, so the end was the lowest and the start the highest then.
pub fn out_of_range_answers_are_true(history: &History) -> Vec<Violation> {
    let lives = lives(history);
    let mut found = Vec::new();
    for (event, ask, got) in answered_fetches(history) {
        if got.error_code != OFFSET_OUT_OF_RANGE {
            continue;
        }
        let nums = candidates(&lives, event, ask);
        let commits = sent_by(history, event.end_ms);
        let true_for = |num: &TopicNum| match place(*num, ask.partition) {
            Some(at) => {
                let start = i64::try_from(start_after(history, at, commits)).unwrap_or(i64::MAX);
                ask.offset < start || ask.offset > held_by(history, at, event.start_ms)
            }
            None => true,
        };
        if !nums.is_empty() && !nums.iter().any(true_for) {
            found.push(Violation::new(
                RANGE,
                format!(
                    "client {} was answered OFFSET_OUT_OF_RANGE by node {} at {}..{} ms for \
                     {}/{} at {}, which the log held when the call was sent",
                    event.client,
                    event.broker.0,
                    event.start_ms,
                    event.end_ms,
                    ask.topic,
                    ask.partition,
                    ask.offset
                ),
            ));
        }
        if found.len() >= MOST {
            break;
        }
    }
    found
}

/// How often each path of reading shows in the history: fetches that returned records, that
/// waited for a commit, that returned a file another broker wrote, that were answered
/// `KAFKA_STORAGE_ERROR` after a failed read, or `OFFSET_OUT_OF_RANGE`, `ListOffsets` calls by
/// time, and the acknowledged batches with those that consumers are judged to have read.
pub(crate) fn paths(history: &History) -> BTreeMap<&'static str, u64> {
    let lives = lives(history);
    let log = Log::of(history);
    let log = by_partition(&log);
    let nodes: BTreeMap<_, _> = history.runs.iter().map(|r| (r.run, r.node)).collect();
    let mut counts: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut bump = |name: &'static str| *counts.entry(name).or_default() += 1;
    for event in &history.events {
        match (&event.op, &event.answer) {
            (Op::Fetch(ask), Answer::Fetched(got)) => match got.error_code {
                NONE => {
                    let Some(first) = got.batches.first() else {
                        continue;
                    };
                    bump("fetch.answered_with_records");
                    let offset = u64::try_from(first.base_offset).ok();
                    let nums = candidates(&lives, event, ask);
                    let stored = nums.iter().find_map(|num| {
                        let entries = log.get(&place(*num, ask.partition)?)?;
                        entries.get(&offset?)
                    });
                    let Some(stored) = stored else { continue };
                    let commit = &history.commits[stored.commit];
                    if commit.sent_ms > event.start_ms {
                        bump("fetch.woken_by_commit");
                    }
                    if nodes
                        .get(&stored.file.run)
                        .is_some_and(|node| *node != event.broker)
                    {
                        bump("fetch.through_other_broker");
                    }
                }
                OFFSET_OUT_OF_RANGE => bump("fetch.out_of_range"),
                KAFKA_STORAGE_ERROR => {
                    let from = event.start_ms.saturating_sub(STORAGE_ERROR_LOOKBACK_MS);
                    let failed = history.read_faults.iter().any(|(node, at)| {
                        *node == event.broker && (from..=event.end_ms).contains(at)
                    });
                    if failed {
                        bump("fetch.storage_error_after_failed_get");
                    }
                }
                _ => {}
            },
            (
                Op::ListOffsets {
                    moment: Moment::At(_),
                    ..
                },
                Answer::Listed(Listed {
                    error_code: NONE, ..
                }),
            ) => bump("list_offsets.by_time"),
            _ => {}
        }
    }
    let batches = completeness(history);
    counts.insert("fetch.batches_acknowledged", batches.acknowledged);
    counts.insert("fetch.batches_judged", batches.judged);
    counts
}
