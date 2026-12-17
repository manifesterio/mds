//! The history of a finished run: the `cluster` table's commits replayed from the durable log
//! in its real order, decoded, and joined with what the hosts noted.
use super::{Cluster, Layout, Run};
use crate::history::{Commit, History, RunRecord, TopicRecord, Write};
use crate::table::membership;
use mds_kafka_broker_core::ids::{NodeId, RunId, TopicNum};
use mds_kafka_broker_storage::values::{
    BrokerValue, DeletedTopicValue, FenceValue, RunValue, TopicValue, decode_counter,
};
use prost::Message as _;
use pulicat_server_sim::reference::applied;
use std::collections::BTreeMap;

pub(super) fn run(cluster: &Cluster<'_>, layout: &Layout) -> Result<Run, String> {
    let world = &cluster.harness.world;
    let applied = applied(&world.meta, &world.loglets).map_err(|v| v.detail)?;
    let records = cluster.shared.recorder.lock();
    let mut seen = records.seen.clone();
    seen.sort_unstable();
    // The first moment each log length was seen, then the earliest moment each position was.
    let mut longest = 0;
    let firsts: Vec<(u64, u64)> = seen
        .into_iter()
        .filter(|(_, len)| {
            let longer = *len > longest;
            longest = longest.max(*len);
            longer
        })
        .collect();
    let seen_by = |pos: u64| firsts.iter().find(|(_, len)| *len > pos).map(|(at, _)| *at);
    let commits: Vec<Commit> = applied
        .iter()
        .map(|txn| Commit {
            pos: txn.pos,
            sent_ms: records.sent.get(&txn.txn_id).map_or(0, |(at, _)| *at),
            seen_ms: seen_by(txn.pos),
            writes: txn
                .writes
                .iter()
                .map(|(key, value)| decode(key, value.as_deref()))
                .collect(),
        })
        .collect();
    let offsets: BTreeMap<&str, i64> = cluster
        .hosts
        .values()
        .map(|b| (b.host, b.clock_offset_ms()))
        .collect();
    // A run belongs to the process whose Submit registered it.
    let registered = applied.iter().zip(&commits).flat_map(|(txn, commit)| {
        let host = records.sent.get(&txn.txn_id).map(|(_, host)| *host);
        commit.writes.iter().filter_map(move |w| match w {
            Write::Run { run, node } => Some((*run, *node, host?)),
            _ => None,
        })
    });
    let runs: Vec<RunRecord> = registered
        .filter_map(|(run, node, host)| {
            let facts = records.runs.get(&run).cloned().unwrap_or_default();
            Some(RunRecord {
                run,
                node,
                clock_offset_ms: *offsets.get(host)?,
                last_answer_ms: facts.last_answer_ms,
                last_write_ms: facts.last_write_ms,
            })
        })
        .collect();
    let spread = offsets.values().max().zip(offsets.values().min());
    let clock_spread_ms = spread.map_or(0, |(hi, lo)| u64::try_from(hi - lo).unwrap_or(0));
    let history = History {
        events: records.events.clone(),
        membership: membership(&commits, &runs, clock_spread_ms),
        commits,
        runs,
        zones: layout
            .brokers()
            .into_iter()
            .map(|(node, zone)| (node, Some(zone)))
            .collect(),
        clock_spread_ms,
        link_faults: records.link_faults.clone(),
        healed_ms: cluster.healed_ms,
    };
    let mut counters = records.counters.clone();
    drop(records);
    for (name, count) in world.counters.all() {
        *counters.entry(name).or_default() += count;
    }
    for (name, count) in crate::coverage::of(&history) {
        *counters.entry(name).or_default() += count;
    }
    let trace_hash = trace_hash(&history, &counters, world.trace_hash());
    Ok(Run {
        history,
        counters,
        trace_hash,
    })
}

/// FNV-1a over the history, the counters and the stores' own hash.
fn trace_hash(history: &History, counters: &BTreeMap<&'static str, u64>, stores: u64) -> u64 {
    let text = format!("{history:?}{counters:?}{stores}");
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn number(text: &str) -> Option<u64> {
    text.parse().ok()
}

fn topic(value: &TopicValue) -> Option<TopicRecord> {
    Some(TopicRecord {
        name: value.name.clone(),
        topic_id: value.topic_id.as_slice().try_into().ok()?,
        partitions: value.partitions,
    })
}

fn hex_id(text: &str) -> Option<[u8; 16]> {
    let mut id = [0; 16];
    for (i, byte) in id.iter_mut().enumerate() {
        *byte = u8::from_str_radix(text.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(id)
}

/// One write of a commit, decoded by its key.
fn decode(key: &[u8], value: Option<&[u8]>) -> Write {
    let text = String::from_utf8_lossy(key).into_owned();
    let num_value = |v: &[u8]| std::str::from_utf8(v).ok().and_then(number).map(TopicNum);
    let decoded = if text == "topics" {
        value
            .and_then(|v| decode_counter(v).ok())
            .map(Write::Counter)
    } else if let Some(rest) = text.strip_prefix("tn/") {
        Some(Write::Name {
            name: rest.to_owned(),
            num: value.and_then(num_value),
        })
    } else if let Some(rest) = text.strip_prefix("ti/") {
        hex_id(rest).map(|topic_id| Write::Id {
            topic_id,
            num: value.and_then(num_value),
        })
    } else if let Some(rest) = text.strip_prefix("td/") {
        number(rest).map(|n| Write::Deleted {
            num: TopicNum(n),
            topic: value
                .and_then(|v| DeletedTopicValue::decode(v).ok())
                .and_then(|d| d.topic)
                .and_then(|t| topic(&t)),
        })
    } else if let Some(rest) = text.strip_prefix("t/") {
        number(rest).map(|n| Write::Topic {
            num: TopicNum(n),
            topic: value
                .and_then(|v| TopicValue::decode(v).ok())
                .and_then(|t| topic(&t)),
        })
    } else if let Some(rest) = text.strip_prefix("b/") {
        let node = rest.parse().ok().map(NodeId);
        node.map(|node| Write::Broker {
            node,
            held: value
                .and_then(|v| BrokerValue::decode(v).ok())
                .map(|b| (RunId(b.run), b.heartbeat_ms)),
        })
    } else if let (Some(rest), Some(v)) = (text.strip_prefix("r/"), value) {
        let node = RunValue::decode(v).ok().map(|r| NodeId(r.node_id));
        number(rest).zip(node).map(|(run, node)| Write::Run {
            run: RunId(run),
            node,
        })
    } else if let (Some(rest), Some(v)) = (text.strip_prefix("f/"), value) {
        let by = FenceValue::decode(v).ok().map(|f| NodeId(f.by_node));
        number(rest).zip(by).map(|(run, by)| Write::Fence {
            run: RunId(run),
            by,
        })
    } else {
        None
    };
    decoded.unwrap_or(Write::Other(text))
}
