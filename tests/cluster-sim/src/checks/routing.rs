//! Which broker a client is told to use, which broker owns a group, and that dead brokers are
//! left out.
use crate::history::{Answer, Event, History, MembershipChange, Op, Violation, Write};
use crate::table::{EntryTimes, Timeline};
use mds_kafka_broker_core::ids::{NodeId, Zone};
use std::collections::BTreeMap;

const ZONE: &str = "metadata_answers_the_clients_zone";
const DEAD: &str = "dead_brokers_are_left_out";

/// How long the live set must have been the same, by the design: 2 s for every broker to read a
/// stopped broker's last heartbeat, and 10 s from there to the first of its reads, one every 2 s,
/// that finds the record unchanged for 9 s.
pub const SETTLE_MS: u64 = 12_000;

/// What the design's 12 s leave out when reads meet no fault: the read of the records (two
/// messages of at most 40 ms each), and how far a stale read of a replica may lag. One second
/// covers them.
pub const READ_SLACK_MS: u64 = 1_000;

/// How long a broker waits for the answer to a read that was lost before it reads again.
const LOST_READ_MS: u64 = 5_000;

/// No answer names a broker that has been dead for 12 s, plus the clock spread and
/// [`READ_SLACK_MS`], unless the broker that answered could not read pulicat meanwhile or
/// registered in that time.
///
/// A broker lists a node until it has seen the node's record unchanged for 9 s, and every broker
/// reads the records every 2 s, whatever its commits take. So an answer names a node only if a
/// heartbeat of the node committed at most that long before the answer started, or the answering
/// broker's calls met a link fault (see [`History::link_faults`]) in that time or were still
/// waiting because of one, or its process started in that time and has not watched the record for
/// 9 s yet. This holds during faults as well as after them.
pub fn dead_brokers_are_left_out(history: &History) -> Vec<Violation> {
    let beats = heartbeats(history);
    let mut found = Vec::new();
    for event in &history.events {
        let Some(dead) = long_dead(history, &beats, event) else {
            continue;
        };
        let named = match &event.answer {
            Answer::Metadata { brokers, .. } | Answer::Cluster { brokers } => brokers.clone(),
            Answer::Coordinator {
                node,
                error_code: 0,
            } => vec![*node],
            _ => Vec::new(),
        };
        for node in named.iter().filter(|n| dead.contains(n)) {
            found.push(Violation::new(
                DEAD,
                format!(
                    "broker {} answered client {} at {} ms naming broker {}, whose last \
                     heartbeat committed before {} ms",
                    event.broker.0,
                    event.client,
                    event.start_ms,
                    node.0,
                    event.start_ms.saturating_sub(dead_bound(history))
                ),
            ));
        }
    }
    found
}

/// How many answers that name brokers [`dead_brokers_are_left_out`] checks against a node that
/// was dead long enough.
pub fn dead_checked_calls(history: &History) -> u64 {
    let beats = heartbeats(history);
    let naming = history
        .events
        .iter()
        .filter(|e| named_node(e).is_some() || matches!(e.answer, Answer::Cluster { .. }));
    let checked = naming.filter(|e| long_dead(history, &beats, e).is_some_and(|d| !d.is_empty()));
    checked.count() as u64
}

fn dead_bound(history: &History) -> u64 {
    SETTLE_MS + history.clock_spread_ms + READ_SLACK_MS
}

/// A committed write of a broker record that names a run.
struct Beat {
    node: NodeId,
    /// Whether it is the run's first, which registers it.
    registers: bool,
    committed: EntryTimes,
}

fn heartbeats(history: &History) -> Vec<Beat> {
    let timeline = Timeline::new(&history.commits);
    let mut beats = Vec::new();
    for (i, commit) in history.commits.iter().enumerate() {
        let registers = commit.writes.iter().any(|w| matches!(w, Write::Run { .. }));
        for write in &commit.writes {
            if let Write::Broker {
                node,
                held: Some(_),
            } = write
                && let Some(committed) = timeline.times_of(i)
            {
                beats.push(Beat {
                    node: *node,
                    registers,
                    committed,
                });
            }
        }
    }
    beats
}

/// The nodes none of whose heartbeats may have committed between [`dead_bound`] before the call
/// started and its end. `None` when the call started too early to tell, or when from that moment
/// on the broker that answered met a link fault, waited for a lost read or may have registered.
fn long_dead(history: &History, beats: &[Beat], event: &Event) -> Option<Vec<NodeId>> {
    let since = event.start_ms.checked_sub(dead_bound(history))?;
    let faults = since.saturating_sub(LOST_READ_MS)..=event.end_ms;
    let faulted = history
        .link_faults
        .iter()
        .any(|(node, at)| *node == event.broker && faults.contains(at));
    let recent: Vec<&Beat> = beats
        .iter()
        .filter(|b| b.committed.earliest <= event.end_ms)
        .filter(|b| b.committed.latest.is_none_or(|at| at >= since))
        .collect();
    if faulted || recent.iter().any(|b| b.registers && b.node == event.broker) {
        return None;
    }
    let nodes = history.zones.iter().map(|(node, _)| *node);
    Some(
        nodes
            .filter(|node| !recent.iter().any(|b| b.node == *node))
            .collect(),
    )
}

/// Metadata names one broker of the zone a client names for every partition, and once the live
/// set has settled every broker names the same group owner and the same broker for a client.
///
/// Every Metadata answer names one broker for all its partitions and as its controller. That
/// broker is in the answer's own list of live brokers. When the client names a zone and the list
/// holds a broker of it, the broker named is of that zone; when it holds none, it is the broker
/// that answered. A client that names no zone may be told a broker of any zone.
///
/// A call is settled when it starts 12 s (plus the clock spread and [`READ_SLACK_MS`]) after
/// both the end of the faults and the latest moment of the last change of the live set, and
/// ends before the next change may take effect. In each settled period: every `FindCoordinator`
/// answer for a group names the same live broker; every Metadata answer to one client names the
/// same live broker, of the zone it names when that zone has a live broker.
pub fn metadata_answers_the_clients_zone(history: &History) -> Vec<Violation> {
    let zones: BTreeMap<NodeId, Option<Zone>> = history.zones.iter().cloned().collect();
    let zone_of = |node: NodeId| zones.get(&node).cloned().flatten();
    let mut found = Vec::new();
    for event in &history.events {
        if let Some(problem) = misrouted(event, &zone_of) {
            found.push(Violation::new(ZONE, problem));
        }
    }
    let mut owners: BTreeMap<(usize, String), (NodeId, u64)> = BTreeMap::new();
    let mut routes: BTreeMap<(usize, usize, Option<Zone>), (NodeId, u64)> = BTreeMap::new();
    for event in &history.events {
        let Some((period, live)) = settled(history, event) else {
            continue;
        };
        let named = match (&event.op, &event.answer) {
            (Op::FindCoordinator { group }, Answer::Coordinator { node, error_code }) => {
                if *error_code != 0 || !live.contains(node) {
                    found.push(Violation::new(
                        ZONE,
                        format!(
                            "settled at {} ms, the owner of {group} was answered as {} (error \
                             {error_code}), not a live broker of {live:?}",
                            event.start_ms, node.0
                        ),
                    ));
                    continue;
                }
                owners
                    .entry((period, group.clone()))
                    .or_insert((*node, event.start_ms))
            }
            (_, Answer::Metadata { controller, .. }) => {
                let zone = event.zone.clone();
                let in_zone: Vec<&NodeId> = live
                    .iter()
                    .filter(|n| zone.is_some() && zone_of(**n) == zone)
                    .collect();
                let right = if zone.is_none() {
                    live.contains(controller)
                } else if in_zone.is_empty() {
                    *controller == event.broker
                } else {
                    in_zone.contains(&controller)
                };
                if !right {
                    found.push(Violation::new(
                        ZONE,
                        format!(
                            "settled at {} ms, client {} of zone {zone:?} was told to use {}, \
                             with live brokers {live:?}",
                            event.start_ms, event.client, controller.0
                        ),
                    ));
                    continue;
                }
                routes
                    .entry((period, event.client, zone))
                    .or_insert((*controller, event.start_ms))
            }
            _ => continue,
        };
        if let (Some(node), Some(first)) = (named_node(event), Some(*named))
            && node != first.0
        {
            found.push(Violation::new(
                ZONE,
                format!(
                    "settled, broker {} answered {} at {} ms where an answer at {} ms named {}",
                    event.broker.0, node.0, event.start_ms, first.1, first.0.0
                ),
            ));
        }
    }
    found
}

/// How many `FindCoordinator` and Metadata answers lie in a settled period.
pub fn settled_calls(history: &History) -> u64 {
    let settled = history
        .events
        .iter()
        .filter(|e| named_node(e).is_some() && settled(history, e).is_some());
    settled.count() as u64
}

/// The node a `FindCoordinator` or Metadata answer names.
fn named_node(event: &Event) -> Option<NodeId> {
    match &event.answer {
        Answer::Coordinator { node, .. } => Some(*node),
        Answer::Metadata { controller, .. } => Some(*controller),
        _ => None,
    }
}

/// What is wrong with a Metadata answer's broker for every partition, at any time.
fn misrouted(event: &Event, zone_of: &impl Fn(NodeId) -> Option<Zone>) -> Option<String> {
    let Answer::Metadata {
        brokers,
        controller,
        topics,
    } = &event.answer
    else {
        return None;
    };
    let partitions = topics.iter().flat_map(|t| t.partitions.iter());
    if let Some(other) = partitions.map(|p| p.broker).find(|b| b != controller) {
        return Some(format!(
            "client {} at {} ms was told {} and {} in one answer",
            event.client, event.start_ms, controller.0, other.0
        ));
    }
    if !brokers.contains(controller) {
        return Some(format!(
            "client {} at {} ms was told {}, which the answer's brokers {brokers:?} leave out",
            event.client, event.start_ms, controller.0
        ));
    }
    // A client that names no zone may be told a broker of any zone.
    let zone = Some(event.zone.clone()?);
    let in_zone = brokers.iter().any(|b| zone_of(*b) == zone);
    let right = if in_zone {
        zone_of(*controller) == zone
    } else {
        *controller == event.broker
    };
    (!right).then(|| {
        format!(
            "client {} of zone {zone:?} at {} ms was told {} of zone {:?} by broker {}, from \
             brokers {brokers:?}",
            event.client,
            event.start_ms,
            controller.0,
            zone_of(*controller),
            event.broker.0
        )
    })
}

/// The settled period a call lies in, by the index of the last change before it, and the live
/// set then. `None` when the call is not settled.
fn settled<'a>(history: &'a History, event: &Event) -> Option<(usize, &'a [NodeId])> {
    let slack = SETTLE_MS + history.clock_spread_ms + READ_SLACK_MS;
    let healed = history.healed_ms?;
    if event.start_ms < healed + slack {
        return None;
    }
    let threshold = event.start_ms - slack;
    let changes: &[MembershipChange] = &history.membership;
    let before = changes.iter().take_while(|c| c.at_ms <= threshold).count();
    if changes[before..].iter().any(|c| c.from_ms <= event.end_ms) {
        return None;
    }
    let live = changes.get(before.checked_sub(1)?)?;
    Some((before, &live.live))
}
