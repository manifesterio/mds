//! What the brokers remove: the oldest records of a log, the objects of dead files, and the data of
//! deleted topics.
//!
//! A checker states each rule itself, from the history alone, and calls no code of the broker that
//! applies it. When a commit or a call was sent is in simulated time. When a file was committed or
//! is due, and when a run was fenced, is by the wall clock of a broker, and two of those differ by
//! `clock_spread_ms` at most.
use super::load::SETTLE_MS;
use super::{MOST, short};
use crate::history::{
    Answer, Commit, Event, Fetched, GateClosed, History, Listed, Moment, Op, TopicRecord,
    Violation, Write,
};
use crate::table::{Catalog, Timeline, sim_time};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_core::retention::Retention;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

const DEAD: &str = "objects_are_deleted_only_when_dead";
const LEAK: &str = "no_object_is_leaked";
const STARTS: &str = "log_starts_move_only_as_allowed";
const RECORDS: &str = "deleted_records_stay_deleted";
const TOPICS: &str = "topic_deletes_complete";

const GATES: &str = "jobs_wait_for_open_gates";

const NONE: i16 = 0;

/// The most DELETEs that make one batch.
const DELETES_AT_ONCE: usize = 8;

/// How long a Submit of a job may wait after its look at the gates: for its turn, and for one read
/// before it. Once the heal has settled no call to pulicat is held up, and both are short.
pub const SUBMIT_WAITS_MS: u64 = 1_000;

/// The same before: the calls that go first, and the read, are each tried again for 10 s.
pub const FAULTY_SUBMIT_WAITS_MS: u64 = 20_000;

/// How long after a `DeleteRecords` was answered another broker may still go by the bounds it read
/// before: it holds them for 1 s, and the read under way and the network take the rest.
pub const OLD_BOUNDS_MS: u64 = 2_000;

/// How long before a fetch the bounds it goes by may have been asked of pulicat, when the calls of
/// its broker meet faults.
const FAULTY_READ_MS: u64 = 10_000;

/// Where the log of `at` starts once the first `commits` commits of the `cluster` table applied. A
/// checker that must allow for a start some broker may not have seen asks for two counts. The clear
/// of a deleted topic takes its starts away; this still answers the last one written.
pub(super) fn start_after(history: &History, at: TopicPartition, commits: usize) -> u64 {
    let commits = history.commits[..commits].iter().rev();
    let start = commits.flat_map(|c| &c.writes).find_map(|w| match w {
        Write::LogStart {
            at: moved,
            value: Some(start),
        } if *moved == at => Some(*start),
        _ => None,
    });
    start.unwrap_or(0)
}

/// How many commits may have applied by `ms`: those before the first that was sent later, as
/// commits apply in their order.
pub(super) fn sent_by(history: &History, ms: u64) -> usize {
    let commits = history.commits.iter();
    commits.take_while(|c| c.sent_ms <= ms).count()
}

/// When the last commit of the history was sent. A live broker commits its heartbeat every 2 s, so
/// this is just before the end.
pub(crate) fn ended_ms(history: &History) -> u64 {
    history.commits.iter().map(|c| c.sent_ms).max().unwrap_or(0)
}

/// By when the brokers have done what they may do `delay_ms` after a commit sent at `sent_ms`: two
/// passes of their jobs later. One broker's clock tells when the delay began, another's when it
/// ends. A pass that a fault of the jobs cut short does not count, so the two come after the last.
pub(crate) fn done_by(history: &History, sent_ms: u64, delay_ms: u64) -> u64 {
    let faults = history.job_faults.iter();
    let faults_end = faults.map(|fault| fault.until_ms.unwrap_or(u64::MAX)).max();
    let from_ms = (sent_ms + delay_ms + history.clock_spread_ms).max(faults_end.unwrap_or(0));
    from_ms.saturating_add(2 * history.job_times.interval_ms)
}

/// What some of the commits of the `cluster` table say of files and of the runs that wrote them.
#[derive(Default)]
struct Files {
    committed: BTreeSet<FileName>,
    /// The file that each file record left names.
    records: BTreeMap<IngestSeq, FileName>,
    /// The files that wait in the queue of their run.
    waiting: BTreeSet<FileName>,
    /// When each file that was ever put in a queue was first due.
    due_ms: BTreeMap<FileName, u64>,
    /// When the fence of each run was sent, and its time by the clock of the broker that sent it.
    fenced: BTreeMap<RunId, (u64, u64)>,
    /// How far the brokers say they are with the files of each run, for a message.
    progress: BTreeMap<RunId, String>,
}

impl Files {
    fn after(commits: &[Commit]) -> Self {
        let mut files = Self::default();
        for commit in commits {
            files.apply(commit);
        }
        files
    }

    fn apply(&mut self, commit: &Commit) {
        for write in &commit.writes {
            match write {
                Write::File { file } => {
                    self.committed.insert(*file);
                }
                Write::FileRecord { ingest, file, .. } => {
                    self.records.insert(*ingest, *file);
                }
                Write::FileRecordDeleted { ingest } => {
                    self.records.remove(ingest);
                }
                Write::DeadFile { dead, put: true } => {
                    self.waiting.insert(dead.file);
                    let due_ms = self.due_ms.entry(dead.file).or_insert(dead.due_ms);
                    *due_ms = dead.due_ms.min(*due_ms);
                }
                Write::DeadFile { dead, put: false } => {
                    self.waiting.remove(&dead.file);
                }
                Write::Fence { run, fenced_ms, .. } => {
                    let fence = (commit.sent_ms, *fenced_ms);
                    self.fenced.entry(*run).or_insert(fence);
                }
                Write::Run {
                    run,
                    reserved,
                    collected,
                    swept,
                    ..
                } => {
                    let progress = format!(
                        "reserved up to {reserved}, collected up to {collected}, swept: {swept}"
                    );
                    self.progress.insert(*run, progress);
                }
                _ => {}
            }
        }
    }
}

/// An object is deleted only when no file record points at it and its time has come. When each
/// DELETE was sent, one of these was so:
///
/// - The file had been put in the queue of its run, and was due by the wall clock of the sender. It
///   may have left the queue since: for a while two brokers may both think the queue is theirs.
/// - The file was never committed, and its run had been fenced for the orphan sweep delay.
pub fn objects_are_deleted_only_when_dead(history: &History) -> Vec<Violation> {
    let committed = Files::after(&history.commits).committed;
    let mut files = Files::default();
    let mut commits = history.commits.iter().peekable();
    let mut found = Vec::new();
    for delete in &history.deletes {
        // As `sent_by`: the sender may have seen every commit up to the first that was sent later.
        while let Some(commit) = commits.next_if(|c| c.sent_ms <= delete.sent_ms) {
            files.apply(commit);
        }
        let (file, now_ms) = (delete.file, delete.sent_wall_ms);
        let due_ms = files.due_ms.get(&file).copied();
        let sweep_ms = files
            .fenced
            .get(&file.run)
            .map(|(_, fenced_ms)| fenced_ms + history.job_times.orphan_sweep_delay_ms);
        let was_committed = committed.contains(&file);
        let named = files.records.iter().find(|(_, named)| **named == file);
        let problem = if let Some((ingest, _)) = named {
            format!("the file record {} points at it", ingest.0)
        } else if due_ms.is_some_and(|due| due <= now_ms)
            || (!was_committed && sweep_ms.is_some_and(|at| at <= now_ms))
        {
            continue;
        } else {
            format!(
                "it was due at {due_ms:?}, committed: {was_committed}, its run to be swept from \
                 {sweep_ms:?}"
            )
        };
        found.push(Violation::new(
            DEAD,
            format!(
                "{} deleted the object of file {}/{} at {} ms, {now_ms} by its clock: {problem}",
                delete.host, file.run.0, file.seq, delete.sent_ms
            ),
        ));
        if found.len() >= MOST {
            break;
        }
    }
    found
}

/// Nothing stays in S3 that no broker will delete. Each object S3 still holds at the end is named
/// by a file record, or waits in the queue of its run, or may still be committed: its run is not
/// fenced and has committed no file after it, as a run commits its files in order.
///
/// An object that a fenced run never committed may stay until the orphan sweep delay and two passes
/// after the fence. So this says nothing of the last faults unless a longer quiet time follows them.
pub fn no_object_is_leaked(history: &History) -> Vec<Violation> {
    let files = Files::after(&history.commits);
    let named: BTreeSet<FileName> = files.records.values().copied().collect();
    let removed = history.deletes.iter().filter(|d| d.removed_ms.is_some());
    let removed: BTreeSet<FileName> = removed.map(|d| d.file).collect();
    let (sweep_delay_ms, end_ms) = (history.job_times.orphan_sweep_delay_ms, ended_ms(history));
    let leaked = history.objects.keys().filter(|file| {
        if removed.contains(file) || named.contains(file) || files.waiting.contains(file) {
            return false;
        }
        match files.fenced.get(&file.run) {
            Some((sent_ms, _)) => {
                let swept_by = done_by(history, *sent_ms, sweep_delay_ms);
                files.committed.contains(file) || swept_by <= end_ms
            }
            // The file itself or a later one of its run.
            None => files.committed.range(*file..).any(|f| f.run == file.run),
        }
    });
    let why = |file: &FileName| {
        format!(
            "S3 still holds the object of file {}/{} at {end_ms} ms. No record names it and it is \
             in no queue. Committed: {}. Its run: fenced at {:?}, {}",
            file.run.0,
            file.seq,
            files.committed.contains(file),
            files.fenced.get(&file.run),
            files.progress.get(&file.run).map_or("", String::as_str)
        )
    };
    let leaked = leaked.map(|file| Violation::new(LEAK, why(file)));
    leaked.take(MOST).collect()
}

/// One partition's log as the commits so far give it.
#[derive(Default)]
struct Log {
    start: u64,
    /// Each end it had, and when that was first seen.
    ends: Vec<(u64, Option<u64>)>,
    slices: Vec<Slice>,
}

/// A slice of a log: the offsets it holds, its bytes, and when it was committed, in simulated time.
struct Slice {
    offsets: Range<u64>,
    bytes: u64,
    committed_ms: u64,
}

impl Log {
    fn push(&mut self, records: u32, bytes: u64, committed_ms: u64) {
        let base = self.slices.last().map_or(0, |slice| slice.offsets.end);
        self.slices.push(Slice {
            offsets: base..base + u64::from(records),
            bytes,
            committed_ms,
        });
    }

    /// Whether `start` was the end of the log at some moment since `ms`.
    fn ended_at(&self, start: u64, ms: u64) -> bool {
        let seen_before = |(_, seen): &(u64, Option<u64>)| seen.is_some_and(|seen| seen < ms);
        let first = self.ends.iter().rposition(seen_before).unwrap_or(0);
        self.ends[first..].iter().any(|(end, _)| *end == start)
    }

    /// The first slice between the start and `start` that `limits` keep in a pass at `ms`, by a
    /// clock that may be `spread_ms` ahead of that of the slice's broker.
    fn kept(
        &self,
        start: u64,
        limits: Option<Retention>,
        (ms, spread_ms): (u64, u64),
    ) -> Option<&Slice> {
        let mut after: u64 = self.slices.iter().map(|slice| slice.bytes).sum();
        self.slices.iter().find(|slice| {
            after -= slice.bytes;
            let passed =
                slice.offsets.end > self.start && slice.offsets.start.max(self.start) < start;
            let young = |limit: u64| ms + spread_ms <= slice.committed_ms + limit;
            let keep =
                |by: Retention| by.ms.is_none_or(young) && by.bytes.is_none_or(|n| after < n);
            passed && limits.is_none_or(keep)
        })
    }
}

/// The `DeleteRecords` calls for a partition of the topic `name` that may have sent a Submit at
/// `ms`: sent before it, and not answered before it. Each with the offset it asked for, -1 for the
/// end.
pub(crate) fn deleting<'a>(
    history: &'a History,
    (name, partition): (&'a str, u32),
    ms: u64,
) -> impl Iterator<Item = (&'a Event, i64)> {
    history.events.iter().filter_map(move |event| {
        let Op::DeleteRecords {
            topic,
            partition: asked,
            offset,
        } = &event.op
        else {
            return None;
        };
        let answered = !matches!(event.answer, Answer::None(_));
        let under_way = event.start_ms <= ms && !(answered && event.end_ms < ms);
        let same = topic == name && u32::try_from(*asked) == Ok(partition);
        (same && under_way).then_some((event, *offset))
    })
}

/// The start of a log never moves back and never passes the end, and each move has a cause:
///
/// - A `DeleteRecords` asked for that offset, or for the end. It was sent before the move, and not
///   answered before it.
/// - Or the topic's limits let every slice go that the move passed. `retention.ms` lets a slice go
///   that was committed longer ago than that. `retention.bytes` lets it go when the slices after it
///   still hold that many bytes.
///
/// A start that could have moved further is no violation: when a pass looked is not known.
pub fn log_starts_move_only_as_allowed(history: &History) -> Vec<Violation> {
    let clocks = history.runs.iter().map(|r| (r.run, r.clock_offset_ms));
    let clocks: BTreeMap<RunId, i64> = clocks.collect();
    let mut topics: BTreeMap<TopicNum, &TopicRecord> = BTreeMap::new();
    let mut logs: BTreeMap<TopicPartition, Log> = BTreeMap::new();
    let mut found = Vec::new();
    let commits = history.commits.iter();
    let writes = commits.flat_map(|commit| commit.writes.iter().map(move |w| (commit, w)));
    for (commit, write) in writes {
        let (at, start) = match write {
            Write::Topic { num, topic } => {
                topics.extend(topic.iter().map(|topic| (*num, topic)));
                continue;
            }
            Write::FileRecord {
                file,
                created_ms,
                slices,
                ..
            } => {
                let clock = clocks.get(&file.run).copied().unwrap_or_default();
                let committed_ms = sim_time(*created_ms, clock);
                for slice in slices {
                    let log = logs.entry(slice.at).or_default();
                    log.push(slice.records, slice.len, committed_ms);
                }
                continue;
            }
            Write::HighWatermark { at, value } => {
                let ends = value.iter().map(|end| (*end, commit.seen_ms));
                logs.entry(*at).or_default().ends.extend(ends);
                continue;
            }
            Write::LogStart {
                at,
                value: Some(start),
            } => (at, *start),
            _ => continue,
        };
        let (ms, log) = (commit.sent_ms, logs.entry(*at).or_default());
        let topic = topics.get(&at.topic);
        let name = topic.map_or("", |topic| topic.name.as_str());
        let end = log.ends.last().map_or(0, |(end, _)| *end);
        let limits = topic.and_then(|topic| topic.retention);
        let kept = log.kept(start, limits, (ms, history.clock_spread_ms));
        let asked = deleting(history, (name, at.partition), ms).any(|(call, offset)| {
            u64::try_from(offset) == Ok(start)
                || (offset == -1 && log.ended_at(start, call.start_ms))
        });
        let problem = if start < log.start {
            Some("it moved back".to_owned())
        } else if start > end {
            Some(format!("the log ends at {end}"))
        } else {
            kept.filter(|_| !asked).map(|slice| {
                format!(
                    "nobody asked for it, and {limits:?} keep the slice of {:?}, committed at {} ms",
                    slice.offsets, slice.committed_ms
                )
            })
        };
        if let Some(problem) = problem {
            let moved = format!(
                "the start of {name}/{} (topic {}) went from {} to {start} at {ms} ms",
                at.partition, at.topic.0, log.start
            );
            found.push(Violation::new(STARTS, format!("{moved}: {problem}")));
        }
        log.start = start;
    }
    found.truncate(MOST);
    found
}

/// The partition that a call means, when its topic is one and the same in every state of the
/// catalog that the call may have seen. So none is once the topic is deleted.
fn meant(
    timeline: &Timeline,
    event: &Event,
    partition: i32,
    pick: impl Fn(&Catalog) -> Option<TopicNum>,
) -> Option<TopicPartition> {
    let states = timeline.window(event.start_ms, event.end_ms);
    let mut nums = states.filter_map(|i| timeline.states.get(i)).map(pick);
    let topic = nums.next()??;
    let partition = u32::try_from(partition).ok()?;
    nums.all(|num| num == Some(topic))
        .then_some(TopicPartition { topic, partition })
}

/// Each `DeleteRecords` that was answered without an error: its partition, the call, and the start
/// it was answered.
fn answered_deletes<'a>(
    history: &'a History,
    timeline: &Timeline,
) -> Vec<(TopicPartition, &'a Event, i64)> {
    let answered = history.events.iter().filter_map(|event| {
        let (
            Op::DeleteRecords {
                topic, partition, ..
            },
            Answer::RecordsDeleted {
                error_code: NONE,
                low_watermark,
            },
        ) = (&event.op, &event.answer)
        else {
            return None;
        };
        let at = meant(timeline, event, *partition, |c| c.names.get(topic).copied())?;
        Some((at, event, *low_watermark))
    });
    answered.collect()
}

/// Whether the broker of `event`, a fetch, may go by bounds read before `answered_ms`: they were
/// not yet old when it was sent, or a call of the broker met a fault or found a replica behind.
fn may_hold_old_bounds(history: &History, event: &Event, answered_ms: u64) -> bool {
    let since = answered_ms.max(event.start_ms.saturating_sub(FAULTY_READ_MS));
    let mut faults = history.link_faults.iter().chain(&history.old_reads);
    event.start_ms < answered_ms + OLD_BOUNDS_MS
        || faults.any(|(node, at)| *node == event.broker && (since..=event.end_ms).contains(at))
}

/// Once a `DeleteRecords` is answered with a start, the records before it are gone. A fetch of one
/// of them that is sent later is refused with `OFFSET_OUT_OF_RANGE`, unless it gets another error:
///
/// - at once by the run that answered the `DeleteRecords`;
/// - by any other run once the bounds it holds are 1 s old and it has read them again. While a
///   pulicat replica is behind, that read may miss the new start for as long as it is behind.
///
/// A `ListOffsets` for the earliest offset that is sent after the answer answers that start or a
/// later one, whichever broker it asks. Nothing is concluded once the topic is deleted.
pub fn deleted_records_stay_deleted(history: &History) -> Vec<Violation> {
    let timeline = Timeline::new(&history.commits);
    let by_name = |event: &Event, topic: &str, partition| {
        meant(&timeline, event, partition, |c| c.names.get(topic).copied())
    };
    let answered = answered_deletes(history, &timeline);
    let mut found = Vec::new();
    for event in &history.events {
        // The offset of a record the call was given, or where it was told that the log starts.
        let (at, offset, is_fetch) = match (&event.op, &event.answer) {
            (
                Op::Fetch(ask),
                Answer::Fetched(Fetched {
                    error_code: NONE, ..
                }),
            ) => {
                let at = match ask.topic_id {
                    Some(id) => meant(&timeline, event, ask.partition, |c| c.ids.get(&id).copied()),
                    None => by_name(event, &ask.topic, ask.partition),
                };
                (at, ask.offset, true)
            }
            (
                Op::ListOffsets {
                    topic,
                    partition,
                    moment: Moment::Earliest,
                    ..
                },
                Answer::Listed(Listed {
                    error_code: NONE,
                    offset,
                    ..
                }),
            ) => (by_name(event, topic, *partition), *offset, false),
            _ => continue,
        };
        let before = answered.iter().find(|(deleted, by, start)| {
            Some(*deleted) == at
                && by.end_ms < event.start_ms
                && offset < *start
                && !(is_fetch
                    && by.run != event.run
                    && may_hold_old_bounds(history, event, by.end_ms))
        });
        if let Some((at, by, start)) = before {
            let problem = format!(
                "client {} was answered {offset} of {}/{} by node {} (run {:?}) at {}..{} ms to \
                 {:?}, and node {} (run {:?}) had answered by {} ms that the log starts at {start}",
                event.client,
                at.topic.0,
                at.partition,
                event.broker.0,
                event.run,
                event.start_ms,
                event.end_ms,
                event.op,
                by.broker.0,
                by.run,
                by.end_ms
            );
            found.push(Violation::new(RECORDS, problem));
        }
        if found.len() >= MOST {
            break;
        }
    }
    found
}

/// How many answers to a `ListOffsets` for the earliest offset [`deleted_records_stay_deleted`]
/// judges: those that came after a `DeleteRecords` for the partition was answered.
pub(crate) fn starts_listed_after_a_delete(history: &History) -> usize {
    let timeline = Timeline::new(&history.commits);
    let answered = answered_deletes(history, &timeline);
    let listed = history.events.iter().filter(|event| {
        let (
            Op::ListOffsets {
                topic,
                partition,
                moment: Moment::Earliest,
                ..
            },
            Answer::Listed(Listed {
                error_code: NONE, ..
            }),
        ) = (&event.op, &event.answer)
        else {
            return false;
        };
        let at = meant(&timeline, event, *partition, |c| {
            c.names.get(topic).copied()
        });
        let mut earlier = answered
            .iter()
            .filter(|(_, by, _)| by.end_ms < event.start_ms);
        earlier.any(|(deleted, ..)| Some(*deleted) == at)
    });
    listed.count()
}

/// The keys the table holds of topics, those of deleted topics too.
#[derive(Default)]
struct TopicKeys {
    catalog: Catalog,
    /// The counters of partitions, each with the last part of its key.
    counters: BTreeSet<(TopicPartition, &'static str)>,
}

impl TopicKeys {
    fn apply(&mut self, write: &Write) {
        self.catalog.apply(write);
        let (counter, is_put) = match write {
            Write::HighWatermark { at, value } => ((*at, "l"), value.is_some()),
            Write::LogStart { at, value } => ((*at, "s"), value.is_some()),
            _ => return,
        };
        if is_put {
            self.counters.insert(counter);
        } else {
            self.counters.remove(&counter);
        }
    }

    /// One of the keys that are left of topic `num`, if any is.
    fn left_of(&self, num: TopicNum) -> Option<String> {
        let Catalog {
            topics,
            names,
            ids,
            deleted,
            ..
        } = &self.catalog;
        let record = topics.contains_key(&num).then(|| format!("t/{}", num.0));
        let name = names.iter().find(|(_, of)| **of == num);
        let id = ids.iter().find(|(_, of)| **of == num);
        let mark = deleted.contains_key(&num).then(|| format!("td/{}", num.0));
        let counter = self.counters.iter().find(|(at, _)| at.topic == num);
        record
            .or(name.map(|(name, _)| format!("tn/{name}")))
            .or(id.map(|(id, _)| format!("ti/{}", short(id))))
            .or(mark)
            .or(counter.map(|(at, last)| format!("d/{}/{}/{last}", num.0, at.partition)))
    }
}

/// The delete of a topic completes: the GC delay and two passes after it, no key of the topic is
/// left, and none is written again. Its keys are its record, its name, its id, the mark of its
/// delete and the counters of its partitions. A topic deleted too near the end is not judged.
pub fn topic_deletes_complete(history: &History) -> Vec<Violation> {
    let mut keys = TopicKeys::default();
    let mut cleared_by: BTreeMap<TopicNum, u64> = BTreeMap::new();
    let mut found = Vec::new();
    for i in 0..=history.commits.len() {
        // What a commit finds was there when it was sent, and what the last one leaves at the end.
        let commit = history.commits.get(i);
        let now_ms = commit.map_or(ended_ms(history), |c| c.sent_ms);
        let overdue = cleared_by.iter().filter(|(_, by_ms)| **by_ms < now_ms);
        let left = overdue.filter_map(|(num, by_ms)| Some((*num, *by_ms, keys.left_of(*num)?)));
        for (num, by_ms, key) in left.collect::<Vec<_>>() {
            // One violation says it for the topic.
            cleared_by.remove(&num);
            let problem = format!(
                "{key} is there at {now_ms} ms, and the deleted topic {} was to be cleared by \
                 {by_ms} ms",
                num.0
            );
            found.push(Violation::new(TOPICS, problem));
        }
        for write in commit.iter().flat_map(|c| &c.writes) {
            keys.apply(write);
            if let Write::Topic { num, topic: None } = write {
                let by_ms = done_by(history, now_ms, history.job_times.gc_delay_ms);
                cleared_by.entry(*num).or_insert(by_ms);
            }
        }
    }
    found.truncate(MOST);
    found
}

/// No batch of a background job starts while the produce gate or the fetch gate of its broker is
/// closed. A batch is one Submit, or the DELETEs of up to 8 objects sent at once.
///
/// The jobs look at the gates before a batch, and its Submit may then wait for its turn among the
/// calls of clients, so only a gate that was closed for longer than that wait counts. A Submit that
/// does nothing but move log starts is not judged: a `DeleteRecords` sends the same one.
pub fn jobs_wait_for_open_gates(history: &History) -> Vec<Violation> {
    let settled_ms = history.healed_ms.map(|at| at + SETTLE_MS);
    let mut groups: BTreeMap<(&str, u64), usize> = BTreeMap::new();
    for delete in &history.deletes {
        *groups.entry((delete.host, delete.sent_ms)).or_default() += 1;
    }
    // The batches: who sent each and when, how long it may have waited after its look, and what.
    let deletes = groups
        .iter()
        .map(|(&(host, ms), &n)| (host, ms, 0, Some(n)));
    let submits = history.job_submits.iter().map(|&(host, ms)| {
        let is_settled = settled_ms.is_some_and(|at| at <= ms);
        let wait_ms = if is_settled {
            SUBMIT_WAITS_MS
        } else {
            FAULTY_SUBMIT_WAITS_MS
        };
        (host, ms, wait_ms, None)
    });
    let mut found = Vec::new();
    for (host, ms, wait_ms, objects) in deletes.chain(submits) {
        let closed = history.gates_closed.iter().find(|gate| {
            let is_closed = gate.until_ms.is_none_or(|until| ms < until);
            gate.host == host && gate.from_ms + wait_ms < ms && is_closed
        });
        let what = objects.map_or("a Submit".to_owned(), |n| format!("{n} DELETEs"));
        if let Some(GateClosed {
            from_ms, until_ms, ..
        }) = closed
        {
            let problem = format!(
                "a job of {host} sent {what} at {ms} ms, and a gate of it was closed from \
                 {from_ms} ms to {until_ms:?}"
            );
            found.push(Violation::new(GATES, problem));
        } else if objects.is_some_and(|n| n > DELETES_AT_ONCE) {
            let problem = format!("a job of {host} sent {what} at once at {ms} ms");
            found.push(Violation::new(GATES, problem));
        }
    }
    found.truncate(MOST);
    found
}
