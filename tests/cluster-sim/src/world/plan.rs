//! A whole scenario drawn from one seed: the layout, the clients' script and the plan of faults.
//!
//! Faults happen in the first part of a run and end in a heal. Clients work all through it, and
//! after the heal and the settling of the live set they ask every broker for Metadata and group
//! owners, so that the settled answers can be compared.
use super::{Action, Consumer, Ending, Layout, Planned, Producer, Scripted, Stall, Timed};
use crate::history::Op;
use crate::rng::{Rng, derive};
use mds_kafka_broker_core::ids::{NodeId, Zone};
use std::collections::BTreeMap;

/// When the faults may start, and when they all end.
const FAULTS_FROM_MS: u64 = 4_000;
pub const HEAL_MS: u64 = 40_000;
/// When the clients ask for the settled answers, and how long a run lasts.
const SETTLED_FROM_MS: u64 = 68_000;
pub const RUN_MS: u64 = 80_000;
/// When producers stop sending.
const PRODUCE_UNTIL_MS: u64 = HEAL_MS + 30_000;

const NAMES: [&str; 4] = ["t0", "t1", "t2", "t3"];
const GROUPS: [&str; 4] = ["g0", "g1", "g2", "g3"];

/// Everything one seed decides.
#[derive(Clone, Debug)]
pub struct Scenario {
    pub layout: Layout,
    pub script: Vec<Scripted>,
    pub producers: Vec<Producer>,
    pub consumers: Vec<Consumer>,
    pub plan: Vec<Timed>,
    pub run_ms: u64,
}

/// The scenario of `seed`.
pub fn scenario(seed: u64) -> Scenario {
    let mut rng = Rng::new(derive(seed, 0x706c_616e));
    let zones = ["az1", "az2", "az3"]
        .iter()
        .map(|z| (Zone::from(*z), u8::try_from(rng.range(1, 2)).unwrap_or(1)))
        .collect();
    let layout = Layout { zones, replicas: 3 };
    let nodes: Vec<NodeId> = layout.brokers().into_iter().map(|(n, _)| n).collect();
    let mut plan = faults(&mut rng, &nodes, usize::from(layout.replicas));
    plan.extend(slow_commits(seed, &nodes));
    let producers = producers(seed, &layout, &nodes);
    let not_idempotent = producers.iter().find(|p| !p.idempotent);
    let zone = not_idempotent
        .or(producers.first())
        .and_then(|p| p.zone.as_ref());
    let busy: Vec<NodeId> = (layout.brokers().into_iter())
        .filter(|(_, z)| zone.is_none_or(|zone| zone == z))
        .map(|(node, _)| node)
        .collect();
    plan.extend(write_faults(seed, &nodes, &busy));
    plan.extend(read_faults(seed, &nodes, usize::from(layout.replicas)));
    plan.push(Timed {
        at_ms: HEAL_MS,
        action: Action::Heal,
    });
    let mut script = script(&mut rng, &layout, &nodes);
    let calls = producer_id_calls(seed, &script, &nodes);
    script.extend(calls);
    script.sort_by_key(|s| (s.client, s.at_ms));
    let consumers = consumers(seed, &layout, &nodes);
    Scenario {
        layout,
        script,
        producers,
        consumers,
        plan,
        run_ms: RUN_MS,
    }
}

fn faults(rng: &mut Rng, nodes: &[NodeId], replicas: usize) -> Vec<Timed> {
    let mut plan = Vec::new();
    let mut at = |at_ms: u64, action: Action| plan.push(Timed { at_ms, action });
    for _ in 0..rng.range(3, 6) {
        let start = rng.range(FAULTS_FROM_MS, HEAL_MS - 6_000);
        let node = *rng.pick(nodes);
        let replica = usize::try_from(rng.below(replicas as u64)).unwrap_or(0);
        let end = |rng: &mut Rng, lo: u64, hi: u64| (start + rng.range(lo, hi)).min(HEAL_MS - 1);
        match rng.below(10) {
            0 => {
                at(start, Action::CrashBroker(node));
                at(end(rng, 2_000, 14_000), Action::RestartBroker(node));
            }
            1 => at(start, Action::BounceBroker(node)),
            2 => {
                at(start, Action::StopBroker(node));
                at(end(rng, 1_000, 6_000), Action::RestartBroker(node));
            }
            3 => {
                at(start, Action::CutOff(node));
                at(end(rng, 3_000, 15_000), Action::Reconnect(node));
            }
            4 => {
                at(start, Action::CrashReplica(replica));
                at(end(rng, 2_000, 10_000), Action::RestartReplica(replica));
            }
            5 => at(start, Action::DuplicateBroker(node)),
            6 => {
                at(start, Action::Hold(node));
                at(end(rng, 1_000, 6_000), Action::Release(node));
            }
            7 | 8 => {
                at(start, Action::Lossy(node));
                at(end(rng, 3_000, 14_000), Action::Steady(node));
            }
            _ => {
                let ending = if rng.percent(50) {
                    Ending::Crash
                } else {
                    Ending::Stop
                };
                at(start, Action::ArmRegistration(node, ending));
            }
        }
    }
    plan
}

/// In half the seeds, commits of one broker slow for 10 to 30 s, from the first 20 s. Drawn from
/// a stream of its own, so that the other faults of a seed stay as they are.
fn slow_commits(seed: u64, nodes: &[NodeId]) -> Vec<Timed> {
    let mut rng = Rng::new(derive(seed, 0x736c_6f77));
    if !rng.percent(50) {
        return Vec::new();
    }
    let node = *rng.pick(nodes);
    let start = rng.range(FAULTS_FROM_MS, 20_000);
    let end = (start + rng.range(10_000, 30_000)).min(HEAL_MS - 1);
    vec![
        Timed {
            at_ms: start,
            action: Action::SlowCommits(node),
        },
        Timed {
            at_ms: end,
            action: Action::FastCommits(node),
        },
    ]
}

/// Faults of S3, crashes right after a commit, holds of a broker's link to pulicat longer than a
/// run lives without a heartbeat, and lost heartbeats with late commits, each in some seeds,
/// before the heal. Heartbeats are lost on one of the `busy` brokers: those of the zone of a
/// producer that is not idempotent if there is one, whose late commit a fenced run cannot have
/// refused for its producers alone. Drawn from a stream of its own, so that the other faults of
/// a seed stay as they are.
fn write_faults(seed: u64, nodes: &[NodeId], busy: &[NodeId]) -> Vec<Timed> {
    let mut rng = Rng::new(derive(seed, 0x7333_6661));
    let mut plan = Vec::new();
    let mut at = |at_ms: u64, action: Action| plan.push(Timed { at_ms, action });
    let window = |rng: &mut Rng, lo: u64, hi: u64| {
        let start = rng.range(FAULTS_FROM_MS, HEAL_MS - 16_000);
        (start, (start + rng.range(lo, hi)).min(HEAL_MS - 1))
    };
    if rng.percent(35) {
        let (start, end) = window(&mut rng, 3_000, 15_000);
        at(start, Action::RefusePuts);
        at(end, Action::TakePuts);
    }
    if rng.percent(35) {
        let node = *rng.pick(nodes);
        let (start, end) = window(&mut rng, 5_000, 20_000);
        at(start, Action::FlakyPuts(node));
        at(end, Action::SteadyPuts(node));
    }
    if rng.percent(30) {
        let node = *rng.pick(nodes);
        let (start, end) = window(&mut rng, 2_000, 9_000);
        at(start, Action::HoldPuts(node));
        at(end, Action::ReleasePuts(node));
    }
    if rng.percent(25) {
        let node = *rng.pick(nodes);
        at(
            rng.range(FAULTS_FROM_MS, HEAL_MS - 5_000),
            Action::CrashAfterCommit(node),
        );
    }
    if rng.percent(25) {
        let node = *rng.pick(nodes);
        let (start, end) = window(&mut rng, 10_000, 14_000);
        at(start, Action::Hold(node));
        at(end, Action::Release(node));
    }
    if rng.percent(50) && !busy.is_empty() {
        let node = *rng.pick(busy);
        let (start, end) = window(&mut rng, 10_000, 14_000);
        at(start, Action::LoseHeartbeats(node));
        at(end, Action::KeepHeartbeats(node));
    }
    plan
}

/// Faults of the reads of the logs, each in some seeds, before the heal: GETs of S3 that all fail,
/// that fail or hang now and then, or that are late, and a pulicat replica that answers with what
/// it held a while ago. Drawn from a stream of its own, so that the other faults of a seed stay as
/// they are.
fn read_faults(seed: u64, nodes: &[NodeId], replicas: usize) -> Vec<Timed> {
    let mut rng = Rng::new(derive(seed, 0x6765_7466));
    let mut plan = Vec::new();
    let mut at = |at_ms: u64, action: Action| plan.push(Timed { at_ms, action });
    let window = |rng: &mut Rng, lo: u64, hi: u64| {
        let start = rng.range(FAULTS_FROM_MS, HEAL_MS - 16_000);
        (start, (start + rng.range(lo, hi)).min(HEAL_MS - 1))
    };
    if rng.percent(45) {
        let (start, end) = window(&mut rng, 3_000, 12_000);
        at(start, Action::RefuseGets);
        at(end, Action::TakeGets);
    }
    if rng.percent(45) {
        let node = *rng.pick(nodes);
        let (start, end) = window(&mut rng, 5_000, 20_000);
        at(start, Action::FlakyGets(node));
        at(end, Action::SteadyGets(node));
    }
    if rng.percent(30) {
        let node = *rng.pick(nodes);
        let (start, end) = window(&mut rng, 5_000, 15_000);
        at(start, Action::SlowGets(node));
        at(end, Action::FastGets(node));
    }
    if rng.percent(40) {
        let replica = usize::try_from(rng.below(replicas as u64)).unwrap_or(0);
        let (start, end) = window(&mut rng, 5_000, 20_000);
        at(start, Action::Lag(replica));
        at(end, Action::CatchUp(replica));
    }
    plan
}

/// 2 or 3 consumers, each reading every partition of 1 or 2 of the topics from 2 to 4 s until 2 s
/// before the end of the run. One in four stops reading its answers once before the heal. Drawn
/// from a stream of its own, so that the rest of a seed stays as it is.
fn consumers(seed: u64, layout: &Layout, nodes: &[NodeId]) -> Vec<Consumer> {
    let mut rng = Rng::new(derive(seed, 0x636f_6e70));
    let zones: Vec<Zone> = layout.zones.iter().map(|(z, _)| z.clone()).collect();
    let count = usize::try_from(rng.range(2, 3)).unwrap_or(2);
    (0..count)
        .map(|index| {
            let zone = rng.percent(90).then(|| rng.pick(&zones).clone());
            let mut topics: Vec<String> = (0..rng.range(1, 2))
                .map(|_| (*rng.pick(&NAMES)).to_owned())
                .collect();
            topics.sort();
            topics.dedup();
            let stalls = if rng.percent(25) {
                vec![rng.range(FAULTS_FROM_MS, HEAL_MS - 25_000)]
            } else {
                Vec::new()
            };
            let mut bootstrap = nodes.to_vec();
            let first = usize::try_from(rng.below(nodes.len() as u64)).unwrap_or(0);
            bootstrap.rotate_left(first);
            Consumer {
                index,
                zone,
                bootstrap,
                topics,
                stalls,
                from_ms: rng.range(2_000, 4_000),
                until_ms: RUN_MS - 2_000,
                elsewhere: 10,
                group: None,
            }
        })
        .collect()
}

/// 2 to 4 producers, most of them idempotent, each sending a batch every 100 to 400 ms from 2 to
/// 4 s until 30 s after the heal, to the topics the clients create and delete. One in five
/// misbehaves once before the heal. Drawn from a stream of its own, so that the rest of a seed
/// stays as it is.
fn producers(seed: u64, layout: &Layout, nodes: &[NodeId]) -> Vec<Producer> {
    let mut rng = Rng::new(derive(seed, 0x7072_6f64));
    let zones: Vec<Zone> = layout.zones.iter().map(|(z, _)| z.clone()).collect();
    let count = usize::try_from(rng.range(2, 4)).unwrap_or(2);
    (0..count)
        .map(|index| {
            let idempotent = rng.percent(70);
            let acks = if idempotent {
                -1
            } else {
                *rng.pick(&[-1, 1, 0])
            };
            let zone = rng.percent(90).then(|| rng.pick(&zones).clone());
            let every = rng.range(100, 400);
            let mut batches = Vec::new();
            let mut at_ms = rng.range(2_000, 4_000);
            while at_ms < PRODUCE_UNTIL_MS {
                batches.push(Planned {
                    at_ms,
                    topic: (*rng.pick(&NAMES)).to_owned(),
                    key: u32::try_from(rng.below(3)).unwrap_or(0),
                    records: u32::try_from(rng.range(1, 3)).unwrap_or(1),
                    value_bytes: u32::try_from(rng.range(64, 2_048)).unwrap_or(64),
                });
                at_ms += rng.range(every / 2, every * 3 / 2);
            }
            let stalls = if rng.percent(20) {
                let stall = if rng.percent(50) {
                    Stall::MidRequest
                } else {
                    Stall::Unread
                };
                vec![(rng.range(FAULTS_FROM_MS, HEAL_MS - 12_000), stall)]
            } else {
                Vec::new()
            };
            let mut bootstrap = nodes.to_vec();
            let first = usize::try_from(rng.below(nodes.len() as u64)).unwrap_or(0);
            bootstrap.rotate_left(first);
            Producer {
                index,
                zone,
                bootstrap,
                idempotent,
                acks,
                elsewhere: 10,
                batches,
                stalls,
                until_ms: PRODUCE_UNTIL_MS,
            }
        })
        .collect()
}

fn script(rng: &mut Rng, layout: &Layout, nodes: &[NodeId]) -> Vec<Scripted> {
    let clients = usize::try_from(rng.range(4, 6)).unwrap_or(4);
    let zones: Vec<Zone> = layout.zones.iter().map(|(z, _)| z.clone()).collect();
    let client_zones: Vec<Option<Zone>> = (0..clients)
        .map(|c| (c > 0 || rng.percent(50)).then(|| rng.pick(&zones).clone()))
        .collect();
    let mut script = Vec::new();
    let mut step = |rng: &mut Rng, at_ms: u64, client: usize, op: Op, by_id: bool| {
        script.push(Scripted {
            at_ms,
            client,
            zone: client_zones[client].clone(),
            connect_to: *rng.pick(nodes),
            op,
            by_id,
        });
    };
    for client in 0..clients {
        let mut at_ms = rng.range(1_500, 3_000);
        while at_ms < HEAL_MS + 20_000 {
            let (op, by_id) = random_op(rng);
            step(rng, at_ms, client, op, by_id);
            at_ms += rng.range(300, 2_500);
        }
        let mut at_ms = SETTLED_FROM_MS + rng.range(0, 1_000);
        while at_ms < RUN_MS - 4_000 {
            let op = if rng.percent(50) {
                Op::Metadata {
                    topics: None,
                    allow_auto_create: false,
                }
            } else {
                let group = (*rng.pick(&GROUPS)).to_owned();
                Op::FindCoordinator { group }
            };
            step(rng, at_ms, client, op, false);
            at_ms += rng.range(300, 1_200);
        }
    }
    for _ in 0..rng.range(3, 6) {
        let at_ms = rng.range(FAULTS_FROM_MS, HEAL_MS + 15_000);
        let name = (*rng.pick(&NAMES)).to_owned();
        let racers = rng.range(2, 3);
        let first = rng.below(clients as u64);
        for k in 0..racers {
            let client = usize::try_from((first + k) % clients as u64).unwrap_or(0);
            let op = Op::Create {
                name: name.clone(),
                partitions: u32::try_from(rng.range(1, 3)).unwrap_or(1),
            };
            step(rng, at_ms, client, op, false);
        }
    }
    script.sort_by_key(|s| (s.client, s.at_ms));
    script
}

/// Each client asks 2 to 5 brokers for a producer id, through the faults and after them. Drawn
/// from a stream of its own, so that the rest of a seed stays as it is.
fn producer_id_calls(seed: u64, script: &[Scripted], nodes: &[NodeId]) -> Vec<Scripted> {
    let mut rng = Rng::new(derive(seed, 0x7069_6473));
    let clients: BTreeMap<usize, Option<Zone>> =
        script.iter().map(|s| (s.client, s.zone.clone())).collect();
    let mut calls = Vec::new();
    for (client, zone) in clients {
        for _ in 0..rng.range(2, 5) {
            calls.push(Scripted {
                at_ms: rng.range(FAULTS_FROM_MS, HEAL_MS + 20_000),
                client,
                zone: zone.clone(),
                connect_to: *rng.pick(nodes),
                op: Op::InitProducerId,
                by_id: false,
            });
        }
    }
    calls
}

fn random_op(rng: &mut Rng) -> (Op, bool) {
    let name = (*rng.pick(&NAMES)).to_owned();
    let partitions = u32::try_from(rng.range(1, 6)).unwrap_or(1);
    match rng.below(100) {
        0..30 => (Op::Create { name, partitions }, false),
        30..42 => (Op::Delete { name }, rng.percent(40)),
        42..52 => (Op::Grow { name, partitions }, false),
        52..72 => {
            let auto = rng.percent(15);
            let name = if auto {
                format!("auto{}", rng.below(4))
            } else {
                name
            };
            let mut names = vec![name];
            if rng.percent(30) {
                names.push((*rng.pick(&NAMES)).to_owned());
                names.dedup();
            }
            let op = Op::Metadata {
                topics: Some(names),
                allow_auto_create: auto,
            };
            (op, !auto && rng.percent(30))
        }
        72..80 => (
            Op::Metadata {
                topics: None,
                allow_auto_create: false,
            },
            false,
        ),
        80..92 => {
            let group = (*rng.pick(&GROUPS)).to_owned();
            (Op::FindCoordinator { group }, false)
        }
        _ => (Op::DescribeCluster, false),
    }
}
