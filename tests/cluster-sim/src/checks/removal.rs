//! What the brokers remove: the oldest records of a log, the objects of dead files, and the data of
//! deleted topics. No checker here has a body yet, so [`super::ALL`] lists none of them.
//!
//! A checker states each rule itself, from the history alone, and calls no code of the broker that
//! applies it. When a commit or a call was sent is in simulated time. When a file was committed or
//! is due, and when a run was fenced, is by the wall clock of a broker, and two of those differ by
//! `clock_spread_ms` at most.
#![expect(unused_variables, reason = "not built yet")]
use crate::history::{History, Violation, Write};
use mds_kafka_broker_core::ids::TopicPartition;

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

/// An object is deleted only when no file record points at it and its time has come. When each
/// DELETE was sent, one of these was so:
///
/// - The file had been put in the queue of its run, and was due by the wall clock of the sender. It
///   may have left the queue since: for a while two brokers may both think the queue is theirs.
/// - The file was never committed, and its run had been fenced for the orphan sweep delay.
pub fn objects_are_deleted_only_when_dead(history: &History) -> Vec<Violation> {
    unimplemented!("each DELETE against the commits sent before it")
}

/// Nothing stays in S3 that no broker will delete. Each object S3 still holds at the end is named
/// by a file record, or waits in the queue of its run, or may still be committed: its run is not
/// fenced and has committed no file after it, as a run commits its files in order.
///
/// An object that a fenced run never committed may stay until the orphan sweep delay and two passes
/// after the fence. So this says nothing of the last faults unless a longer quiet time follows them.
pub fn no_object_is_leaked(history: &History) -> Vec<Violation> {
    unimplemented!("the objects left against the last state of the table")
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
    unimplemented!("each start written against the slices it passed")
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
    unimplemented!("each later fetch and earliest offset against the starts answered")
}

/// The delete of a topic completes: the GC delay and two passes after it, no key of the topic is
/// left, and none is written again. Its keys are its record, its name, its id, the mark of its
/// delete and the counters of its partitions. A topic deleted too near the end is not judged.
pub fn topic_deletes_complete(history: &History) -> Vec<Violation> {
    unimplemented!("the keys left of each topic deleted long enough ago")
}

/// No batch of a background job starts while the produce gate or the fetch gate of its broker is
/// closed. A batch is one Submit, or the DELETEs of up to 8 objects sent at once.
///
/// The jobs look at the gates before a batch, and its Submit may then wait for its turn among the
/// calls of clients, so only a gate that was closed for longer than that wait counts. A Submit that
/// does nothing but move log starts is not judged: a `DeleteRecords` sends the same one.
pub fn jobs_wait_for_open_gates(history: &History) -> Vec<Violation> {
    unimplemented!("each batch against the times the gates were closed")
}
