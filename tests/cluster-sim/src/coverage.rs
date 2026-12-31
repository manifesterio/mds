//! How often a run took each path the checkers depend on, read from its history. The world adds
//! what its hosts counted as they went.
mod groups;
mod removal;

use crate::checks::{
    Judged, dead_checked_calls, fetch_paths, out_of_order_answers, settled_calls,
    stored_producer_batches, storing_runs,
};
use crate::history::{Answer, Event, History, Op, Write};
use crate::table::run_lives;
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::ids::{NodeId, TopicNum, TopicPartition};
use std::collections::{BTreeMap, BTreeSet};

/// Every path a run of the fixed seed set must reach at least once.
pub const REQUIRED: &[&str] = &[
    "fence.by_other",
    "run.ended_by_limit",
    "registration.waited",
    "duplicate.waited",
    "create.raced",
    "counter.races",
    "proxy.lost_answers",
    "proxy.lost_requests",
    "proxy.broken_connections",
    "proxy.busy_refusals",
    "proxy.delayed",
    "proxy.failovers",
    "metadata.no_broker_in_zone",
    "metadata.no_zone_named_other_zone",
    "registration.lost_then_crashed",
    "registration.lost_then_stopped",
    "settled.answers",
    "dead.checked_answers",
    "net.slow_commits",
    "proxy.slowed_commits",
    "broker.crashes",
    "broker.bounces",
    "broker.stops",
    "replica.crashes",
    "net.cutoffs",
    "net.holds",
    "duplicates",
    "metadata.by_id",
    "delete.by_id",
    "topic.auto_created",
    "topic.recreated",
    "producer_ids.given",
    "produce.duplicate_from_another_broker",
    "commit.repeated_after_producer_moved",
    "commit.repeated_without_deleted_topic",
    "s3.file_refused",
    "crash.between_put_and_commit",
    "gate.closed_then_opened",
    "file.partition_in_several_slices",
    "fetch.file_gets",
    "fetch.file_cache_hits",
    "fetch.storage_error_after_failed_get",
    "fetch.out_of_range",
    "fetch.woken_by_commit",
    "fetch.through_other_broker",
    "list_offsets.by_time",
    "consume.closed_by_broker",
    "gate.fetch_closed_then_opened",
    "s3.refused_gets",
    "s3.late_gets",
    "replica.lags",
    "proxy.lagged_reads",
    "jobs.crashed_after_delete",
    "jobs.late_submit_applied",
    "s3.refused_deletes",
    "s3.hung_deletes",
    "s3.late_deletes",
    "s3.unanswered_deletes",
    "produce.filled_the_produce_gate",
    "produce.filled_the_fetch_gate",
    "groups.cutoffs",
    "groups.holds",
    "groups.replica_crashes",
    "groups.replica_lags",
    "groups.commit_written",
    "groups.loaded_by_second_broker",
    "groups.submit_aborted_at_fence",
    "groups.reached_stable",
    "groups.rebalance_completed",
    "groups.member_left",
    "groups.member_removed_by_session",
    "groups.member_removed_at_rebalance_timeout",
    "groups.owner_changed_without_rebalance",
    "groups.commit_rebalance_in_progress",
    "groups.commit_illegal_generation",
    "groups.turned_empty",
    "groups.offsets_deleted_by_retention",
    "groups.deleted_by_retention",
    "groups.deleted_by_call",
    "member.second_rounds",
    "member.crashes",
    "member.hangs",
    "member.saw.member_id_required",
    "member.saw.rebalance_in_progress",
    "member.saw.illegal_generation",
    "member.saw.unknown_member_id",
    "member.saw.not_coordinator",
];

/// The counts a history shows.
pub fn of(history: &History) -> BTreeMap<&'static str, u64> {
    let mut counts: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut bump = |name: &'static str, n: u64| *counts.entry(name).or_default() += n;
    let lives = run_lives(&history.commits);
    let mut fenced_at = BTreeMap::new();
    for commit in &history.commits {
        let registers = commit.writes.iter().any(|w| matches!(w, Write::Run { .. }));
        for write in &commit.writes {
            if let Write::Fence { run, by, .. } = write
                && !registers
                && lives.get(run).and_then(|l| l.node) != Some(*by)
            {
                bump("fence.by_other", 1);
                fenced_at.insert(*run, commit.sent_ms);
            }
        }
    }
    let late = history.runs.iter().filter(|r| {
        let fence = fenced_at.get(&r.run);
        r.last_answer_ms
            .zip(fence.copied())
            .is_some_and(|(a, f)| a > f)
    });
    bump("run.answered_after_fence", late.count() as u64);
    let names: Vec<&String> = history
        .commits
        .iter()
        .flat_map(|c| c.writes.iter())
        .filter_map(|w| match w {
            Write::Name { name, num: Some(_) } => Some(name),
            _ => None,
        })
        .collect();
    let mut made: BTreeMap<&String, u64> = BTreeMap::new();
    for name in names {
        *made.entry(name).or_default() += 1;
    }
    bump(
        "topic.recreated",
        made.values().filter(|n| **n > 1).count() as u64,
    );
    let auto = made.keys().filter(|n| n.starts_with("auto")).count();
    bump("topic.auto_created", auto as u64);
    calls(history, &mut bump);
    let records = history.commits.iter().flat_map(|c| &c.writes);
    let split = records.filter(|w| match w {
        Write::FileRecord { slices, .. } => {
            let partitions: BTreeSet<_> = slices.iter().map(|s| s.at).collect();
            partitions.len() < slices.len()
        }
        _ => false,
    });
    bump("file.partition_in_several_slices", split.count() as u64);
    duplicates(history, &mut bump);
    out_of_order(history, &mut bump);
    for (name, count) in fetch_paths(history) {
        bump(name, count);
    }
    groups::of(history, &mut bump);
    removal::of(history, &mut bump);
    bump("settled.answers", settled_calls(history));
    bump("dead.checked_answers", dead_checked_calls(history));
    counts
}

fn calls(history: &History, bump: &mut impl FnMut(&'static str, u64)) {
    let zones: BTreeMap<NodeId, _> = history.zones.iter().cloned().collect();
    let answered = |a: &Answer| !matches!(a, Answer::None(_));
    for event in &history.events {
        match (&event.op, &event.answer) {
            (Op::MetadataById { .. }, a) if answered(a) => bump("metadata.by_id", 1),
            (Op::DeleteById { .. }, a) if answered(a) => bump("delete.by_id", 1),
            (_, Answer::ProducerId { error_code: 0, .. }) => bump("producer_ids.given", 1),

            _ => {}
        }
        if let Answer::Metadata {
            brokers,
            controller,
            ..
        } = &event.answer
        {
            let zone_of = |node: &NodeId| zones.get(node).cloned().flatten();
            if let Some(zone) = &event.zone {
                let none = !brokers.iter().any(|b| zone_of(b).as_ref() == Some(zone));
                bump("metadata.no_broker_in_zone", u64::from(none));
            } else {
                let across = zone_of(controller) != zone_of(&event.broker);
                bump("metadata.no_zone_named_other_zone", u64::from(across));
            }
        }
    }
    let creates: Vec<_> = history
        .events
        .iter()
        .filter(|e| {
            matches!(
                e.answer,
                Answer::Topic {
                    error_code: 0 | 36,
                    ..
                }
            )
        })
        .filter_map(|e| match &e.op {
            Op::Create { name, .. } => Some((name, e.client, e.start_ms, e.end_ms)),
            _ => None,
        })
        .collect();
    let raced = creates.iter().enumerate().filter(|(i, a)| {
        creates[i + 1..]
            .iter()
            .any(|b| a.0 == b.0 && a.1 != b.1 && a.2 < b.3 && b.2 < a.3)
    });
    bump("create.raced", raced.count() as u64);
}

/// Batches answered `DUPLICATE_SEQUENCE_NUMBER` by a run that did not store them: recognised from
/// the files of another run.
fn duplicates(history: &History, bump: &mut impl FnMut(&'static str, u64)) {
    let duplicate = |e: &&Event| matches!(e.answer, Answer::Produced { error_code: 46, .. });
    let answered: Vec<&Event> = history.events.iter().filter(duplicate).collect();
    if answered.is_empty() {
        return;
    }
    let runs = storing_runs(history);
    let elsewhere = answered.iter().filter(|e| {
        let Op::Produce { batch, .. } = &e.op else {
            return false;
        };
        let stored = runs.get(&batch.tag);
        e.run
            .is_some_and(|run| stored.is_some_and(|s| !s.contains(&run)))
    });
    bump(
        "produce.duplicate_from_another_broker",
        elsewhere.count() as u64,
    );
}

/// The `OUT_OF_ORDER_SEQUENCE_NUMBER` answers: how many, how many the log settles and how, and for
/// those on the oldest batch the producer had open on the partition, how the log settles them
/// and what the history shows of why (see [`Batches::cause`]).
fn out_of_order(history: &History, bump: &mut impl FnMut(&'static str, u64)) {
    let answers = out_of_order_answers(history);
    bump("produce.out_of_order", answers.len() as u64);
    if answers.is_empty() {
        return;
    }
    let batches = Batches::of(history);
    for (i, judged) in answers {
        let (all, oldest) = match judged {
            Judged::Unknown => (
                "produce.out_of_order_unjudged",
                "produce.out_of_order_oldest_judged.unjudged",
            ),
            Judged::True => (
                "produce.out_of_order_true",
                "produce.out_of_order_oldest_judged.true",
            ),
            Judged::False => (
                "produce.out_of_order_false",
                "produce.out_of_order_oldest_judged.false",
            ),
        };
        bump(all, 1);
        if let Some(cause) = batches.cause(history, &history.events[i]) {
            bump(oldest, 1);
            bump(cause, 1);
        }
    }
}

/// What the history holds of produced batches: when each tag was first acknowledged, every batch
/// of an idempotent producer the log stores, and the name of each topic number.
struct Batches<'a> {
    acknowledged: BTreeMap<u64, u64>,
    stored: Vec<(usize, TopicPartition, Sequenced)>,
    names: BTreeMap<TopicNum, &'a str>,
}

impl<'a> Batches<'a> {
    fn of(history: &'a History) -> Self {
        let mut acknowledged: BTreeMap<u64, u64> = BTreeMap::new();
        for event in &history.events {
            if let (
                Op::Produce { batch, .. },
                Answer::Produced {
                    error_code: 0 | 46, ..
                },
            ) = (&event.op, &event.answer)
            {
                let end = acknowledged.entry(batch.tag).or_insert(event.end_ms);
                *end = (*end).min(event.end_ms);
            }
        }
        let names = (history.commits.iter())
            .flat_map(|c| &c.writes)
            .filter_map(|w| match w {
                Write::Topic {
                    num,
                    topic: Some(t),
                } => Some((*num, t.name.as_str())),
                _ => None,
            })
            .collect();
        Self {
            acknowledged,
            stored: stored_producer_batches(history),
            names,
        }
    }

    /// For a refused batch that was the oldest its producer had open on the partition (every
    /// batch with a lower sequence acknowledged before it was sent), why the history shows:
    /// the topic was created or deleted since the batch was first sent; the batch just before it
    /// was never stored; a later batch of the producer was stored in the partition before the
    /// answer; or none of these. `None` for any other batch.
    fn cause(&self, history: &History, event: &Event) -> Option<&'static str> {
        let Op::Produce {
            topic,
            partition,
            batch,
            ..
        } = &event.op
        else {
            return None;
        };
        let sent = batch.sequenced?;
        let earlier = |e: &&Event| match &e.op {
            Op::Produce {
                topic: t,
                partition: p,
                batch: b,
                ..
            } => {
                t == topic
                    && p == partition
                    && b.sequenced.is_some_and(|s| {
                        s.producer == sent.producer && s.first_seq < sent.first_seq
                    })
            }
            _ => false,
        };
        let open = history.events.iter().filter(earlier).any(|e| {
            let Op::Produce { batch: b, .. } = &e.op else {
                return false;
            };
            (self.acknowledged.get(&b.tag)).is_none_or(|at| *at > event.start_ms)
        });
        if open {
            return None;
        }
        let first_sent = (history.events.iter())
            .filter(|e| matches!(&e.op, Op::Produce { batch: b, .. } if b.tag == batch.tag))
            .map(|e| e.start_ms)
            .min()
            .unwrap_or(event.start_ms);
        let names_topic = |w: &Write| match w {
            Write::Topic { topic: Some(t), .. } | Write::Deleted { topic: Some(t), .. } => {
                t.name == *topic
            }
            _ => false,
        };
        let recreated = history.commits.iter().any(|c| {
            (first_sent..=event.end_ms).contains(&c.sent_ms) && c.writes.iter().any(names_topic)
        });
        let ours = |p: &Sequenced| p.producer == sent.producer && p.epoch == sent.epoch;
        let before = sent.first_seq.checked_sub(1).unwrap_or(i32::MAX);
        let never_stored = sent.first_seq != 0
            && !(self.stored.iter()).any(|(_, _, p)| ours(p) && p.last_seq == before);
        let later_first = self.stored.iter().any(|(commit, at, p)| {
            ours(p)
                && p.first_seq > sent.last_seq
                && i64::from(at.partition) == i64::from(*partition)
                && self.names.get(&at.topic) == Some(&topic.as_str())
                && history.commits[*commit].sent_ms <= event.end_ms
        });
        Some(if recreated {
            "produce.out_of_order_oldest.topic_created_again"
        } else if never_stored {
            "produce.out_of_order_oldest.earlier_never_stored"
        } else if later_first {
            "produce.out_of_order_oldest.later_batch_stored_first"
        } else {
            "produce.out_of_order_oldest.other"
        })
    }
}
