//! What the brokers removed, read from the `cluster` table's commits and the DELETEs S3 was sent:
//! log starts moved, by a `DeleteRecords` or by retention, file records trimmed, objects deleted,
//! fenced runs cleaned up or left behind though there was time to, and deleted topics cleared. And
//! what the checkers had to judge: fenced runs and deleted topics that no checker judges as the run
//! ended too soon after them, gates that held a batch of the jobs back, and starts listed after a
//! `DeleteRecords`.
use crate::checks::{SUBMIT_WAITS_MS, deleting, done_by, ended_ms, starts_listed_after_a_delete};
use crate::history::{History, Write};
use mds_kafka_broker_core::ids::TopicNum;
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn of(history: &History, bump: &mut impl FnMut(&'static str, u64)) {
    let mut names: BTreeMap<TopicNum, &str> = BTreeMap::new();
    let (mut trimmed, mut fenced) = (BTreeSet::new(), BTreeMap::new());
    let (mut swept, mut cleaned_up) = (BTreeSet::new(), BTreeSet::new());
    let (mut deleted, mut cleared) = (BTreeMap::new(), BTreeSet::new());
    for commit in &history.commits {
        for write in &commit.writes {
            match write {
                Write::Topic {
                    num,
                    topic: Some(topic),
                } => {
                    names.insert(*num, &topic.name);
                }
                Write::Topic { num, topic: None } => {
                    deleted.insert(*num, commit.sent_ms);
                }
                Write::LogStart {
                    at,
                    value: Some(start),
                } => {
                    let name = names.get(&at.topic).copied().unwrap_or_default();
                    let mut calls = deleting(history, (name, at.partition), commit.sent_ms);
                    if calls.any(|(_, o)| o == -1 || u64::try_from(o) == Ok(*start)) {
                        bump("removal.starts_moved_by_call", 1);
                    } else {
                        bump("removal.starts_moved_by_retention", 1);
                    }
                }
                Write::FileRecordDeleted { ingest } => {
                    trimmed.insert(*ingest);
                }
                Write::Fence { run, .. } => {
                    fenced.insert(*run, commit.sent_ms);
                }
                Write::Run {
                    run, swept: true, ..
                } => {
                    swept.insert(*run);
                }
                Write::RunDeleted { run } => {
                    cleaned_up.insert(*run);
                }
                Write::Deleted { num, topic: None } => {
                    cleared.insert(*num);
                }
                _ => {}
            }
        }
    }
    let (times, end_ms) = (history.job_times, ended_ms(history));
    let (due, not_due): (Vec<_>, Vec<_>) = fenced.iter().partition(|(_, sent_ms)| {
        done_by(history, **sent_ms, times.orphan_sweep_delay_ms) <= end_ms
    });
    let left_behind = due.iter().filter(|(run, _)| !cleaned_up.contains(*run));
    let topics_not_due = deleted
        .values()
        .filter(|sent_ms| done_by(history, **sent_ms, times.gc_delay_ms) >= end_ms);
    let not_judged = not_due.len() + topics_not_due.count();
    let gone = history.deletes.iter().filter(|d| d.removed_ms.is_some());
    let gone: BTreeSet<_> = gone.map(|d| d.file).collect();
    let objects = history.objects.keys().filter(|file| gone.contains(file));
    // A job that waited for a gate sends its batch within this time of its opening.
    let sent = history.deletes.iter().map(|d| (d.host, d.sent_ms));
    let batches: BTreeSet<_> = sent.chain(history.job_submits.iter().copied()).collect();
    let held_a_batch = history.gates_closed.iter().filter(|gate| {
        let opened_ms = gate
            .until_ms
            .filter(|ms| *ms > gate.from_ms + SUBMIT_WAITS_MS);
        opened_ms.is_some_and(|ms| {
            let soon = (gate.host, ms)..=(gate.host, ms + SUBMIT_WAITS_MS);
            batches.range(soon).next().is_some()
        })
    });
    bump("removal.records_trimmed", trimmed.len() as u64);
    bump("removal.objects_deleted", objects.count() as u64);
    bump("removal.runs_fenced", fenced.len() as u64);
    bump("removal.runs_swept", swept.len() as u64);
    bump("removal.runs_left_behind", left_behind.count() as u64);
    bump("removal.runs_cleaned_up", cleaned_up.len() as u64);
    bump("removal.topics_cleared", cleared.len() as u64);
    bump("removal.not_judged", not_judged as u64);
    bump(
        "removal.gates_that_held_a_batch",
        held_a_batch.count() as u64,
    );
    let listed = starts_listed_after_a_delete(history);
    bump("removal.starts_listed_after_a_delete", listed as u64);
}
