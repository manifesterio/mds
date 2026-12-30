//! What the brokers removed, read from the `cluster` table's commits and the DELETEs S3 was sent:
//! log starts moved, by a `DeleteRecords` or by retention, file records trimmed, objects deleted,
//! fenced runs cleaned up or left behind though there was time to, and deleted topics cleared.
use crate::checks::{deleting, done_by, ended_ms};
use crate::history::{History, Write};
use mds_kafka_broker_core::ids::TopicNum;
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn of(history: &History, bump: &mut impl FnMut(&'static str, u64)) {
    let mut names: BTreeMap<TopicNum, &str> = BTreeMap::new();
    let (mut trimmed, mut fenced) = (BTreeSet::new(), BTreeMap::new());
    let (mut swept, mut cleaned_up) = (BTreeSet::new(), BTreeSet::new());
    let mut cleared = BTreeSet::new();
    for commit in &history.commits {
        for write in &commit.writes {
            match write {
                Write::Topic {
                    num,
                    topic: Some(topic),
                } => {
                    names.insert(*num, &topic.name);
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
    let (sweep_delay_ms, end_ms) = (history.job_times.orphan_sweep_delay_ms, ended_ms(history));
    let left_behind = fenced.iter().filter(|(run, sent_ms)| {
        done_by(history, **sent_ms, sweep_delay_ms) <= end_ms && !cleaned_up.contains(*run)
    });
    let gone = history.deletes.iter().filter(|d| d.removed_ms.is_some());
    let gone: BTreeSet<_> = gone.map(|d| d.file).collect();
    let objects = history.objects.keys().filter(|file| gone.contains(file));
    bump("removal.records_trimmed", trimmed.len() as u64);
    bump("removal.objects_deleted", objects.count() as u64);
    bump("removal.runs_fenced", fenced.len() as u64);
    bump("removal.runs_swept", swept.len() as u64);
    bump("removal.runs_left_behind", left_behind.count() as u64);
    bump("removal.runs_cleaned_up", cleaned_up.len() as u64);
    bump("removal.topics_cleared", cleared.len() as u64);
}
