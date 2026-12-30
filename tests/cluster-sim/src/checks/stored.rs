//! What the log stores: the committed file records, read against the objects S3 held and the
//! answers clients got.
use crate::history::{
    Answer, Commit, Event, History, Op, StoredBatch, StoredObject, Violation, Write,
};
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::ids::{FileName, ProducerId, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_storage::files::Slice;
use std::collections::{BTreeMap, BTreeSet};

const DENSE: &str = "offsets_are_dense";
const TWICE: &str = "no_batch_is_stored_twice";
const ACKNOWLEDGED: &str = "acknowledged_batches_are_stored";
const BYTES: &str = "records_point_at_stored_bytes";
const RISING: &str = "high_watermarks_never_fall";
const ONCE: &str = "files_commit_once";
const FENCED: &str = "fenced_runs_commit_nothing";
const DELETED: &str = "deleted_topics_take_no_batches";
const ORDER: &str = "producers_find_their_batches_in_order";
const OUT_OF_ORDER: &str = "out_of_order_refusals_are_true";

const NONE: i16 = 0;
const OUT_OF_ORDER_SEQUENCE_NUMBER: i16 = 45;
const DUPLICATE_SEQUENCE_NUMBER: i16 = 46;

/// A batch the log stores: the commit that stored it, its partition and offset, and the batch.
pub(super) struct Entry {
    pub(super) commit: usize,
    pub(super) file: FileName,
    pub(super) at: TopicPartition,
    pub(super) offset: u64,
    pub(super) batch: StoredBatch,
}

/// The log as the commits and the objects give it: every batch stored, in the order of the log of
/// each partition, offsets counted from 0; and each slice that does not cover whole batches of its
/// object, with why.
pub(super) struct Log {
    pub(super) entries: Vec<Entry>,
    broken: Vec<String>,
}

/// The file records of `history`, in commit order, with their commit's index.
fn file_records(history: &History) -> impl Iterator<Item = (usize, FileName, &[Slice])> {
    history.commits.iter().enumerate().flat_map(|(i, commit)| {
        commit.writes.iter().filter_map(move |write| match write {
            Write::FileRecord { file, slices, .. } => Some((i, *file, slices.as_slice())),
            _ => None,
        })
    })
}

impl Log {
    pub(super) fn of(history: &History) -> Self {
        let mut next: BTreeMap<TopicPartition, u64> = BTreeMap::new();
        let (mut entries, mut broken) = (Vec::new(), Vec::new());
        for (commit, file, slices) in file_records(history) {
            for slice in slices {
                let offset = next.entry(slice.at).or_default();
                match covered(history.objects.get(&file), slice) {
                    Ok(batches) => {
                        let mut at = *offset;
                        for batch in batches {
                            entries.push(Entry {
                                commit,
                                file,
                                at: slice.at,
                                offset: at,
                                batch,
                            });
                            at += u64::from(batch.records);
                        }
                    }
                    Err(why) => broken.push(format!(
                        "file {}/{} of commit {commit}: {why}",
                        file.run.0, file.seq
                    )),
                }
                *offset += u64::from(slice.records);
            }
        }
        Self { entries, broken }
    }
}

/// The batches of `object` that `slice` covers, or why it does not cover whole batches with its
/// count of records.
fn covered(object: Option<&StoredObject>, slice: &Slice) -> Result<Vec<StoredBatch>, String> {
    let Some(object) = object else {
        return Err("S3 holds no object for it".to_owned());
    };
    let end = slice.start + slice.len;
    let first = object.batches.iter().position(|b| b.start == slice.start);
    let Some(first) = first else {
        return Err(format!("no batch starts at byte {}", slice.start));
    };
    let mut batches = Vec::new();
    let mut reached = slice.start;
    for batch in &object.batches[first..] {
        if reached >= end || batch.start != reached {
            break;
        }
        reached += batch.len;
        batches.push(*batch);
    }
    if reached != end {
        return Err(format!(
            "the batches from byte {} end at {reached}, not at {end}",
            slice.start
        ));
    }
    let records: u32 = batches.iter().map(|b| b.records).sum();
    if records != slice.records {
        return Err(format!(
            "the slice of {}/{} counts {} records, its batches hold {records}",
            slice.at.topic.0, slice.at.partition, slice.records
        ));
    }
    Ok(batches)
}

/// After each commit, each partition's high watermark is the number of records its slices hold
/// so far: offsets are given out without gaps or overlaps. It is deleted only once its topic is.
pub fn offsets_are_dense(history: &History) -> Vec<Violation> {
    let mut stored: BTreeMap<TopicPartition, u64> = BTreeMap::new();
    let mut deleted: BTreeSet<TopicNum> = BTreeSet::new();
    let mut found = Vec::new();
    for (i, commit) in history.commits.iter().enumerate() {
        let mut added = BTreeSet::new();
        for write in &commit.writes {
            match write {
                Write::FileRecord { slices, .. } => {
                    for slice in slices {
                        *stored.entry(slice.at).or_default() += u64::from(slice.records);
                        added.insert(slice.at);
                    }
                }
                Write::Topic { num, topic: None } => {
                    deleted.insert(*num);
                }
                _ => {}
            }
        }
        for write in &commit.writes {
            let Write::HighWatermark { at, value } = write else {
                continue;
            };
            if value.is_none() && deleted.contains(&at.topic) {
                continue;
            }
            added.remove(at);
            let records = stored.get(at).copied().unwrap_or(0);
            if *value != Some(records) {
                found.push(Violation::new(
                    DENSE,
                    format!(
                        "commit {i} set the high watermark of {}/{} to {value:?}; its slices \
                         hold {records} records",
                        at.topic.0, at.partition
                    ),
                ));
            }
        }
        for at in added {
            found.push(Violation::new(
                DENSE,
                format!(
                    "commit {i} stored records of {}/{} without its high watermark",
                    at.topic.0, at.partition
                ),
            ));
        }
    }
    found
}

/// No batch of an idempotent producer is stored twice in a partition, however often it was sent
/// and to however many brokers. A batch sent again after its topic was deleted and created again
/// may be stored in the new topic too: the new topic knows nothing of the producer.
pub fn no_batch_is_stored_twice(history: &History) -> Vec<Violation> {
    let mut first: BTreeMap<(u64, TopicPartition), &Entry> = BTreeMap::new();
    let mut found = Vec::new();
    let log = Log::of(history);
    for entry in &log.entries {
        let (Some(tag), Some(_)) = (entry.batch.tag, entry.batch.producer) else {
            continue;
        };
        if let Some(earlier) = first.insert((tag, entry.at), entry) {
            found.push(Violation::new(
                TWICE,
                format!(
                    "batch {tag:#x} is stored in {}/{} at {} by file {}/{} and at {} by file \
                     {}/{}",
                    entry.at.topic.0,
                    entry.at.partition,
                    earlier.offset,
                    earlier.file.run.0,
                    earlier.file.seq,
                    entry.offset,
                    entry.file.run.0,
                    entry.file.seq
                ),
            ));
        }
    }
    found
}

/// The name of each topic number.
fn names(history: &History) -> BTreeMap<TopicNum, &str> {
    let writes = history.commits.iter().flat_map(|c| &c.writes);
    writes
        .filter_map(|write| match write {
            Write::Topic {
                num,
                topic: Some(topic),
            } => Some((*num, topic.name.as_str())),
            _ => None,
        })
        .collect()
}

/// A batch answered without an error is stored at the base offset the answer gave; one answered
/// `DUPLICATE_SEQUENCE_NUMBER` is stored.
pub fn acknowledged_batches_are_stored(history: &History) -> Vec<Violation> {
    let log = Log::of(history);
    let names = names(history);
    let mut by_tag: BTreeMap<u64, Vec<&Entry>> = BTreeMap::new();
    for entry in &log.entries {
        if let Some(tag) = entry.batch.tag {
            by_tag.entry(tag).or_default().push(entry);
        }
    }
    let mut found = Vec::new();
    for event in &history.events {
        let (
            Op::Produce {
                topic,
                partition,
                batch,
                ..
            },
            Answer::Produced {
                error_code,
                base_offset,
            },
        ) = (&event.op, &event.answer)
        else {
            continue;
        };
        let copies = by_tag.get(&batch.tag).map_or(&[][..], Vec::as_slice);
        let stored = match *error_code {
            NONE => copies.iter().any(|entry| {
                i64::try_from(entry.offset) == Ok(*base_offset)
                    && i64::from(entry.at.partition) == i64::from(*partition)
                    && names.get(&entry.at.topic) == Some(&topic.as_str())
            }),
            DUPLICATE_SEQUENCE_NUMBER => !copies.is_empty(),
            _ => continue,
        };
        if !stored {
            let places: Vec<(u64, u32, u64)> = copies
                .iter()
                .map(|e| (e.at.topic.0, e.at.partition, e.offset))
                .collect();
            found.push(Violation::new(
                ACKNOWLEDGED,
                format!(
                    "client {} was answered {error_code} at {base_offset} by node {} at {} ms \
                     for batch {:#x} to {topic}/{partition}; the log holds it at {places:?}",
                    event.client, event.broker.0, event.end_ms, batch.tag
                ),
            ));
        }
    }
    found
}

/// Every slice of a committed file covers whole batches of the object S3 holds for the file,
/// with as many records as the slice says.
pub fn records_point_at_stored_bytes(history: &History) -> Vec<Violation> {
    let log = Log::of(history);
    log.broken
        .into_iter()
        .map(|why| Violation::new(BYTES, why))
        .collect()
}

/// A partition's high watermark never falls.
pub fn high_watermarks_never_fall(history: &History) -> Vec<Violation> {
    let mut last: BTreeMap<TopicPartition, u64> = BTreeMap::new();
    let mut found = Vec::new();
    for (i, commit) in history.commits.iter().enumerate() {
        for write in &commit.writes {
            let Write::HighWatermark {
                at,
                value: Some(value),
            } = write
            else {
                continue;
            };
            if let Some(before) = last.insert(*at, *value)
                && *value < before
            {
                found.push(Violation::new(
                    RISING,
                    format!(
                        "commit {i} set the high watermark of {}/{} to {value}, down from \
                         {before}",
                        at.topic.0, at.partition
                    ),
                ));
            }
        }
    }
    found
}

/// A file is committed once.
pub fn files_commit_once(history: &History) -> Vec<Violation> {
    let mut first: BTreeMap<FileName, usize> = BTreeMap::new();
    let mut found = Vec::new();
    for (i, file, _) in file_records(history) {
        if let Some(earlier) = first.insert(file, i) {
            found.push(Violation::new(
                ONCE,
                format!(
                    "file {}/{} is committed by commit {earlier} and again by commit {i}",
                    file.run.0, file.seq
                ),
            ));
        }
    }
    found
}

/// No file of a run is committed after the run is fenced.
pub fn fenced_runs_commit_nothing(history: &History) -> Vec<Violation> {
    let mut fenced: BTreeMap<RunId, usize> = BTreeMap::new();
    let mut found = Vec::new();
    for (i, commit) in history.commits.iter().enumerate() {
        for write in &commit.writes {
            if let Write::File { file } = write
                && let Some(fence) = fenced.get(&file.run)
            {
                found.push(Violation::new(
                    FENCED,
                    format!(
                        "commit {i} committed file {}/{} of a run fenced by commit {fence}",
                        file.run.0, file.seq
                    ),
                ));
            }
        }
        for write in &commit.writes {
            if let Write::Fence { run, .. } = write {
                fenced.entry(*run).or_insert(i);
            }
        }
    }
    found
}

/// No file stores a batch of a topic after the topic is deleted.
pub fn deleted_topics_take_no_batches(history: &History) -> Vec<Violation> {
    let mut deleted: BTreeMap<TopicNum, usize> = BTreeMap::new();
    let mut found = Vec::new();
    for (i, commit) in history.commits.iter().enumerate() {
        for write in &commit.writes {
            match write {
                Write::Topic { num, topic: None }
                | Write::Deleted {
                    num,
                    topic: Some(_),
                } => {
                    deleted.entry(*num).or_insert(i);
                }
                Write::FileRecord { file, slices, .. } => {
                    for slice in slices {
                        if let Some(delete) = deleted.get(&slice.at.topic) {
                            found.push(Violation::new(
                                DELETED,
                                format!(
                                    "commit {i} stored file {}/{} with records of topic {}, \
                                     deleted by commit {delete}",
                                    file.run.0, file.seq, slice.at.topic.0
                                ),
                            ));
                        }
                    }
                }
                _ => {}
            }
        }
    }
    found
}

/// Whether a batch whose first sequence is `first` follows one whose last sequence is `last`:
/// 0 follows `i32::MAX`.
fn follows(last: i32, first: i32) -> bool {
    last.checked_add(1).unwrap_or(0) == first
}

/// In the log of each partition, each stored batch of an idempotent producer and epoch follows
/// the batch of that producer stored there before it, whatever the producer was answered: a
/// broker that knows a producer stores only its next sequence, and one that does not stores
/// whatever comes first.
pub fn producers_find_their_batches_in_order(history: &History) -> Vec<Violation> {
    let log = Log::of(history);
    let mut last: BTreeMap<(ProducerId, i16, TopicPartition), &Entry> = BTreeMap::new();
    let mut broken = BTreeSet::new();
    let mut found = Vec::new();
    for entry in &log.entries {
        let Some(this) = entry.batch.producer else {
            continue;
        };
        let key = (this.producer, this.epoch, entry.at);
        let Some(before) = last.insert(key, entry) else {
            continue;
        };
        let Some(that) = before.batch.producer else {
            continue;
        };
        if follows(that.last_seq, this.first_seq) || !broken.insert(key) {
            continue;
        }
        found.push(Violation::new(
            ORDER,
            format!(
                "producer {} has sequences {}..={} at {} of {}/{} (commit {}) after {}..={} at \
                 {} (commit {})",
                this.producer.0,
                this.first_seq,
                this.last_seq,
                entry.offset,
                entry.at.topic.0,
                entry.at.partition,
                entry.commit,
                that.first_seq,
                that.last_seq,
                before.offset,
                before.commit
            ),
        ));
    }
    found
}

/// How long a broker keeps using a topic it read: a topic created or deleted this long before a
/// call may still be seen the old way.
pub(super) const TOPIC_KEPT_MS: u64 = 2_000;

/// What the log says of an `OUT_OF_ORDER_SEQUENCE_NUMBER` answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Judged {
    /// Nothing is concluded: the topic changed near the call, a commit may have stored a batch
    /// of the producer in the partition during the call, or no batch of it was stored before.
    Unknown,
    /// The newest batch of the producer stored in the partition does not come just before.
    True,
    /// The newest batch of the producer stored in the partition comes just before, and the batch
    /// should have been stored; or it is the batch itself, which should have been answered as a
    /// duplicate.
    False,
}

/// Each `OUT_OF_ORDER_SEQUENCE_NUMBER` answer, by its event's index, with what the log says of
/// it. A commit counts as applied before a call only when it was seen before the call started;
/// the topic is the one its name had then, unchanged from `TOPIC_KEPT_MS` before the call until
/// its end.
pub(crate) fn out_of_order_answers(history: &History) -> Vec<(usize, Judged)> {
    let refused = |e: &Event| {
        matches!(
            e.answer,
            Answer::Produced {
                error_code: OUT_OF_ORDER_SEQUENCE_NUMBER,
                ..
            }
        )
    };
    if !history.events.iter().any(refused) {
        return Vec::new();
    }
    let log = Log::of(history);
    let events = history
        .events
        .iter()
        .enumerate()
        .filter(|(_, e)| refused(e));
    events
        .map(|(i, event)| (i, judge(history, &log, event)))
        .collect()
}

fn judge(history: &History, log: &Log, event: &Event) -> Judged {
    let Op::Produce {
        topic,
        partition,
        batch,
        ..
    } = &event.op
    else {
        return Judged::Unknown;
    };
    let (Some(sent), Ok(partition)) = (batch.sequenced, u32::try_from(*partition)) else {
        return Judged::Unknown;
    };
    let before = |c: &Commit, at: u64| c.seen_ms.is_some_and(|seen| seen <= at);
    let applied = history
        .commits
        .iter()
        .rposition(|c| before(c, event.start_ms))
        .map_or(0, |i| i + 1);
    let mut num = None;
    for write in history.commits[..applied].iter().flat_map(|c| &c.writes) {
        match write {
            Write::Topic {
                num: n,
                topic: Some(t),
            } if t.name == *topic => num = Some(*n),
            Write::Topic {
                num: n,
                topic: None,
            } if num == Some(*n) => num = None,
            _ => {}
        }
    }
    let Some(num) = num else {
        return Judged::Unknown;
    };
    let touches = |w: &Write| match w {
        Write::Topic { num: n, topic: t } => {
            *n == num || t.as_ref().is_some_and(|t| t.name == *topic)
        }
        _ => false,
    };
    let quiet_from = event.start_ms.saturating_sub(TOPIC_KEPT_MS);
    let changed = history.commits.iter().any(|c| {
        c.writes.iter().any(touches) && !before(c, quiet_from) && c.sent_ms <= event.end_ms
    });
    if changed {
        return Judged::Unknown;
    }
    let at = TopicPartition {
        topic: num,
        partition,
    };
    let ours = |e: &&Entry| {
        e.at == at
            && e.batch
                .producer
                .is_some_and(|p| p.producer == sent.producer)
    };
    let mut newest = None;
    for entry in log.entries.iter().filter(ours) {
        if entry.commit < applied {
            newest = entry.batch.producer;
        } else if history.commits[entry.commit].sent_ms <= event.end_ms {
            return Judged::Unknown;
        }
    }
    match newest {
        Some(last) if last.epoch == sent.epoch && follows(last.last_seq, sent.first_seq) => {
            Judged::False
        }
        Some(last) if last == sent => Judged::False,
        Some(_) => Judged::True,
        None => Judged::Unknown,
    }
}

/// An `OUT_OF_ORDER_SEQUENCE_NUMBER` answer is true: a batch that follows the newest batch of
/// its producer and epoch stored in its partition for the whole of its call, or is that batch,
/// is not refused as out of order. Judged only where the log settles it (see `out_of_order_answers`).
pub fn out_of_order_refusals_are_true(history: &History) -> Vec<Violation> {
    let answers = out_of_order_answers(history).into_iter();
    let false_answers = answers.filter(|(_, judged)| *judged == Judged::False);
    false_answers
        .map(|(i, _)| {
            let event = &history.events[i];
            Violation::new(
                OUT_OF_ORDER,
                format!(
                    "client {} was answered OUT_OF_ORDER_SEQUENCE_NUMBER by node {} at {}..{} \
                     ms for {:?}, which follows the newest batch of its producer stored in the \
                     partition",
                    event.client, event.broker.0, event.start_ms, event.end_ms, event.op
                ),
            )
        })
        .collect()
}

/// The runs that stored each tagged batch.
pub(crate) fn storing_runs(history: &History) -> BTreeMap<u64, BTreeSet<RunId>> {
    let mut runs: BTreeMap<u64, BTreeSet<RunId>> = BTreeMap::new();
    for entry in Log::of(history).entries {
        if let Some(tag) = entry.batch.tag {
            runs.entry(tag).or_default().insert(entry.file.run);
        }
    }
    runs
}

/// Every stored batch of an idempotent producer, in log order: the index of its commit, its
/// partition and its producer fields.
pub(crate) fn stored_producer_batches(
    history: &History,
) -> Vec<(usize, TopicPartition, Sequenced)> {
    let entries = Log::of(history).entries.into_iter();
    entries
        .filter_map(|e| e.batch.producer.map(|p| (e.commit, e.at, p)))
        .collect()
}
