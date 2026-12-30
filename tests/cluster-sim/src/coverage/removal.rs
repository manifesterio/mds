//! What the brokers removed, read from the `cluster` table's commits and the DELETEs S3 was sent:
//! log starts moved, by a `DeleteRecords` or by retention, file records trimmed, objects deleted,
//! fenced runs cleaned up, and deleted topics cleared.
use crate::history::{History, Op, Write};
use mds_kafka_broker_core::ids::{TopicNum, TopicPartition};
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn of(history: &History, bump: &mut impl FnMut(&'static str, u64)) {
    let mut names: BTreeMap<TopicNum, &str> = BTreeMap::new();
    let (mut trimmed, mut fenced) = (BTreeSet::new(), BTreeSet::new());
    let (mut cleaned_up, mut cleared) = (BTreeSet::new(), BTreeSet::new());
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
                    if asked(history, (name, *at), *start, commit.sent_ms) {
                        bump("removal.starts_moved_by_call", 1);
                    } else {
                        bump("removal.starts_moved_by_retention", 1);
                    }
                }
                Write::FileRecordDeleted { ingest } => {
                    trimmed.insert(*ingest);
                }
                Write::Fence { run, .. } => {
                    fenced.insert(*run);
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
    let gone = history.deletes.iter().filter(|d| d.removed_ms.is_some());
    let gone: BTreeSet<_> = gone.map(|d| d.file).collect();
    let objects = history.objects.keys().filter(|file| gone.contains(file));
    bump("removal.records_trimmed", trimmed.len() as u64);
    bump("removal.objects_deleted", objects.count() as u64);
    bump("removal.runs_fenced", fenced.len() as u64);
    bump("removal.runs_cleaned_up", cleaned_up.len() as u64);
    bump("removal.topics_cleared", cleared.len() as u64);
}

/// Whether a `DeleteRecords` that was waiting for its answer at `ms` asked for the log of a
/// partition to start at `start`, or at its end.
fn asked(history: &History, (name, at): (&str, TopicPartition), start: u64, ms: u64) -> bool {
    history.events.iter().any(|e| {
        let Op::DeleteRecords {
            topic,
            partition,
            offset,
        } = &e.op
        else {
            return false;
        };
        topic == name
            && u32::try_from(*partition) == Ok(at.partition)
            && (*offset == -1 || u64::try_from(*offset) == Ok(start))
            && (e.start_ms..=e.end_ms).contains(&ms)
    })
}
