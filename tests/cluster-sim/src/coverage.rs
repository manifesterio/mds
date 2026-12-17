//! How often a run took each path the checkers depend on, read from its history. The world adds
//! what its hosts counted as they went.
use crate::checks::{dead_checked_calls, settled_calls};
use crate::history::{Answer, History, Op, Write};
use crate::table::run_lives;
use mds_kafka_broker_core::ids::NodeId;
use std::collections::BTreeMap;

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
            if let Write::Fence { run, by } = write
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
