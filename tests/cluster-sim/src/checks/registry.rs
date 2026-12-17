//! The broker registry: one unfenced run per node, and runs that stop in time.
use crate::history::{History, Violation, Write};
use crate::table::{DEAD_AFTER_MS, run_lives, sim_time};
use mds_kafka_broker_core::ids::{NodeId, RunId};
use std::collections::{BTreeMap, BTreeSet};

const ONE_RUN: &str = "one_unfenced_run_per_node";

/// What a run may still do in the step of the simulation where its 9 s end, and what reaches
/// the proxy one step after it was sent: two steps of 2 ms.
pub const STEP_SLACK_MS: u64 = 4;

/// At any moment at most one run of a node is unfenced, a fenced run's heartbeats abort, and a
/// run stops answering and writing 9 s after the start of its last heartbeat that committed.
///
/// In the table, after every commit, each node has at most one run that is registered and not
/// fenced, and no broker record naming a run is written after the run's fence. A fence by
/// another broker is sent only once the run's last heartbeat is 9 s old by that broker's clock,
/// that is no earlier than 9 s minus the clock spread after it in simulated time.
///
/// A run stops serving 9 s after the start of its last heartbeat that succeeded (its
/// registration counts as the first); a committed heartbeat started no earlier, so no answer or
/// write of the run comes later than 9 s after the start of its last committed heartbeat, within
/// [`STEP_SLACK_MS`]. Together with the fence rule this bounds how long a run fenced by another
/// broker may answer after the fence: at most the clock spread.
pub fn one_unfenced_run_per_node(history: &History) -> Vec<Violation> {
    let mut found = table_rules(history);
    let offsets: BTreeMap<RunId, i64> = history
        .runs
        .iter()
        .map(|r| (r.run, r.clock_offset_ms))
        .collect();
    let lives = run_lives(&history.commits);
    for (run, life) in &lives {
        let Some(&offset) = offsets.get(run) else {
            continue;
        };
        let heartbeat = |i: usize| -> Option<u64> {
            let before = life.heartbeats.iter().take_while(|(c, _)| *c < i).last();
            before.map(|(_, h)| sim_time(*h, offset))
        };
        if let Some(fence) = life.fenced
            && let Some(commit) = history.commits.get(fence)
            && is_fence_by_other(&commit.writes, *run, life.node)
            && let Some(last) = heartbeat(fence)
            && commit.sent_ms + history.clock_spread_ms + STEP_SLACK_MS < last + DEAD_AFTER_MS
        {
            found.push(Violation::new(
                ONE_RUN,
                format!(
                    "run {} was fenced by a Submit sent at {} ms, its heartbeat of {last} ms not \
                     yet 9 s old",
                    run.0, commit.sent_ms
                ),
            ));
        }
        let Some(last) = heartbeat(usize::MAX) else {
            continue;
        };
        let limit = last + DEAD_AFTER_MS + STEP_SLACK_MS;
        let Some(record) = history.runs.iter().find(|r| r.run == *run) else {
            continue;
        };
        for (what, at) in [
            ("answered a client", record.last_answer_ms),
            ("sent a write", record.last_write_ms),
        ] {
            if let Some(at) = at.filter(|at| *at > limit) {
                found.push(Violation::new(
                    ONE_RUN,
                    format!(
                        "run {} of node {} {what} at {at} ms, past 9 s after its last \
                         heartbeat at {last} ms",
                        run.0, record.node.0
                    ),
                ));
            }
        }
    }
    found
}

/// Whether `writes` fence `run` on behalf of another node: a fence and the removal of the
/// run's broker record, with no registration.
fn is_fence_by_other(writes: &[Write], run: RunId, node: Option<NodeId>) -> bool {
    let fence = writes
        .iter()
        .any(|w| matches!(w, Write::Fence { run: r, by } if *r == run && Some(*by) != node));
    let removal = writes
        .iter()
        .any(|w| matches!(w, Write::Broker { node: n, held: None } if Some(*n) == node));
    let registers = writes.iter().any(|w| matches!(w, Write::Run { .. }));
    fence && removal && !registers
}

/// The rules the table alone shows.
fn table_rules(history: &History) -> Vec<Violation> {
    let mut registered: BTreeMap<RunId, NodeId> = BTreeMap::new();
    let mut fenced: BTreeSet<RunId> = BTreeSet::new();
    for (i, commit) in history.commits.iter().enumerate() {
        for write in &commit.writes {
            match write {
                Write::Run { run, node } => {
                    registered.insert(*run, *node);
                }
                Write::Fence { run, .. } => {
                    fenced.insert(*run);
                }
                Write::Broker {
                    held: Some((run, _)),
                    ..
                } if fenced.contains(run) => {
                    return vec![Violation::new(
                        ONE_RUN,
                        format!(
                            "commit {i} wrote a heartbeat of run {}, which is fenced",
                            run.0
                        ),
                    )];
                }
                _ => {}
            }
        }
        let mut unfenced: BTreeMap<NodeId, Vec<RunId>> = BTreeMap::new();
        for (run, node) in &registered {
            if !fenced.contains(run) {
                unfenced.entry(*node).or_default().push(*run);
            }
        }
        if let Some((node, runs)) = unfenced.iter().find(|(_, runs)| runs.len() > 1) {
            let runs: Vec<u64> = runs.iter().map(|r| r.0).collect();
            return vec![Violation::new(
                ONE_RUN,
                format!(
                    "after commit {i} (position {}), node {} has unfenced runs {runs:?}",
                    commit.pos, node.0
                ),
            )];
        }
    }
    Vec::new()
}
