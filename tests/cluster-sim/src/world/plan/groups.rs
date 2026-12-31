//! The groups of a run: the topics they read and the producers that fill them, the members of each
//! group, the requests of one-shot clients, and the faults that matter to groups. All of it is
//! drawn from streams of its own, so that the rest of a seed stays as it is.
use super::{FAULTS_FROM_MS, HEAL_MS, PRODUCE_UNTIL_MS, QUIET_FROM_MS};
use crate::history::{CommitOffset, Op};
use crate::rng::{Rng, derive};
use crate::world::{
    Action, Assignor, Consumer, Layout, Membership, Planned, Producer, Scripted, Timed,
};
use mds_kafka_broker_core::cluster::{Broker, LiveBrokers};
use mds_kafka_broker_core::ids::{NodeId, RunId, Zone};

/// The topics the groups read, and the groups.
pub(super) const TOPICS: [&str; 2] = ["gt0", "gt1"];
const GROUPS: [&str; 2] = ["grp0", "grp1"];

/// The scripted client that creates the topics and sends the one-shot group requests.
const CLIENT: usize = 7;

/// The first consumer index of a member, and the first producer index of the groups' producers.
const FIRST_MEMBER: usize = 4;
const FIRST_PRODUCER: usize = 4;

/// When the members that leave do so, and when those that go away do: long after the heal, so that
/// a group whose owner was down until then still works for a while.
const LEAVE_FROM_MS: u64 = HEAL_MS + 24_000;
const AWAY_FROM_MS: u64 = HEAL_MS + 18_000;
/// When the one-shot client starts to delete the groups, once their members are gone.
const CLOSE_FROM_MS: u64 = HEAL_MS + 40_000;

/// Everything the groups add to a scenario.
pub(super) struct Drawn {
    pub consumers: Vec<Consumer>,
    pub producers: Vec<Producer>,
    pub script: Vec<Scripted>,
    pub plan: Vec<Timed>,
}

/// The broker that owns `group` while every one of `nodes` is alive.
pub fn owner_of(group: &str, nodes: &[NodeId]) -> NodeId {
    let brokers = nodes.iter().map(|node| Broker {
        node_id: *node,
        run: RunId(0),
        host: String::new(),
        port: 0,
        zone: None,
        heartbeat_ms: 0,
    });
    let live = LiveBrokers::new(brokers.collect());
    live.group_owner(group).map_or(NodeId(1), |b| b.node_id)
}

/// 1 or 2 groups of 2 to 4 members, one of the assignors each when there are two, the producers
/// of their topics, one-shot requests, and the faults of their owners and of the `groups` table.
pub(super) fn draw(seed: u64, layout: &Layout, nodes: &[NodeId]) -> Drawn {
    let mut rng = Rng::new(derive(seed, 0x6772_7570));
    let zones: Vec<Zone> = layout.zones.iter().map(|(z, _)| z.clone()).collect();
    let count = usize::try_from(rng.range(1, 2)).unwrap_or(1);
    let cooperative_first = rng.percent(50);
    let mut drawn = Drawn {
        consumers: Vec::new(),
        producers: producers(&mut rng, &zones, nodes),
        script: Vec::new(),
        plan: Vec::new(),
    };
    for (at, name) in GROUPS.iter().take(count).enumerate() {
        let assignor = if (at == 0) == cooperative_first {
            Assignor::CooperativeSticky
        } else {
            Assignor::Range
        };
        let members = members(&mut rng, (name, at, assignor), &zones, nodes);
        let late = members.iter().map(|c| c.from_ms).max();
        drawn.plan.extend(owner_faults(&mut rng, name, nodes, late));
        drawn.consumers.extend(members);
    }
    drawn.plan.extend(table_faults(derive(seed, 0x6772_7466)));
    let topics = TOPICS.map(String::from);
    drawn.script = requests(&mut rng, &topics, &GROUPS[..count], nodes);
    drawn
}

/// The producers that fill the groups' topics: each sends a batch every 150 to 350 ms to the
/// topics in turn, and now and then two at once to one partition.
fn producers(rng: &mut Rng, zones: &[Zone], nodes: &[NodeId]) -> Vec<Producer> {
    (0..2)
        .map(|k| {
            let every = rng.range(150, 350);
            let mut batches = Vec::new();
            let mut at_ms = rng.range(3_000, 4_000);
            for turn in 0.. {
                if at_ms >= PRODUCE_UNTIL_MS {
                    break;
                }
                let batch = Planned {
                    at_ms,
                    topic: TOPICS[turn % TOPICS.len()].to_owned(),
                    key: u32::try_from(rng.below(3)).unwrap_or(0),
                    records: u32::try_from(rng.range(1, 3)).unwrap_or(1),
                    value_bytes: u32::try_from(rng.range(64, 512)).unwrap_or(64),
                };
                if rng.percent(25) {
                    batches.push(batch.clone());
                }
                batches.push(batch);
                at_ms += rng.range(every / 2, every * 3 / 2);
            }
            let mut bootstrap = nodes.to_vec();
            bootstrap.rotate_left(k % nodes.len().max(1));
            Producer {
                index: FIRST_PRODUCER + k,
                zone: rng.percent(90).then(|| rng.pick(zones).clone()),
                bootstrap,
                idempotent: true,
                acks: -1,
                elsewhere: 10,
                batches,
                stalls: Vec::new(),
                until_ms: PRODUCE_UNTIL_MS,
            }
        })
        .collect()
}

/// The members of one group, `(name, number, assignor)`: the first starts early and the last, in
/// a group of three or more, joins late. Some are static, some crash, one may stop polling for
/// longer than the rebalance timeout just as the last one joins, and some leave at the end.
fn members(
    rng: &mut Rng,
    (name, number, assignor): (&str, usize, Assignor),
    zones: &[Zone],
    nodes: &[NodeId],
) -> Vec<Consumer> {
    let size = usize::try_from(rng.range(2, 4)).unwrap_or(2);
    let rebalance_ms = rng.range(6, 10) * 1_000;
    let topics: Vec<String> = if rng.percent(50) {
        TOPICS.map(String::from).to_vec()
    } else {
        vec![TOPICS[number].to_owned()]
    };
    let late_at = rng.range(12_000, 28_000);
    let hangs = size >= 3 && rng.percent(60);
    (0..size)
        .map(|k| {
            let late = k + 1 == size && size >= 3;
            let from_ms = if late {
                late_at
            } else {
                rng.range(2_500, 3_500) + 1_500 * k as u64
            };
            let session_ms = rng.range(3, 6) * 1_000;
            let instance = rng.percent(40).then(|| format!("{name}-{k}"));
            let leaves = rng.percent(50);
            let hanging = hangs && k == 1;
            let crashes = if hanging || late || !rng.percent(35) {
                Vec::new()
            } else {
                crash_times(rng, session_ms, instance.is_some())
            };
            let mut bootstrap = nodes.to_vec();
            bootstrap.rotate_left(usize::try_from(rng.below(nodes.len() as u64)).unwrap_or(0));
            Consumer {
                index: FIRST_MEMBER + 4 * number + k,
                zone: rng.percent(90).then(|| rng.pick(zones).clone()),
                bootstrap,
                topics: topics.clone(),
                stalls: Vec::new(),
                from_ms,
                until_ms: if leaves { LEAVE_FROM_MS } else { AWAY_FROM_MS } + rng.range(0, 4_000),
                elsewhere: 0,
                group: Some(Membership {
                    group: name.to_owned(),
                    assignor,
                    instance,
                    session_ms: u32::try_from(session_ms).unwrap_or(3_000),
                    rebalance_ms: u32::try_from(rebalance_ms).unwrap_or(6_000),
                    commit_every_ms: rng.range(500, 1_500),
                    crashes,
                    hangs: if hanging {
                        vec![(late_at - 1_500, rebalance_ms + 3_000)]
                    } else {
                        Vec::new()
                    },
                    leaves,
                    stale_commits: k == 0 || rng.percent(30),
                }),
            }
        })
        .collect()
}

/// One or two times a member stops without leaving and comes back: a static member within its
/// session or after it, a dynamic one after any time.
fn crash_times(rng: &mut Rng, session_ms: u64, is_static: bool) -> Vec<(u64, u64)> {
    let mut crashes = Vec::new();
    let mut at = rng.range(8_000, 28_000);
    for _ in 0..rng.range(1, 2) {
        let away = if is_static && rng.percent(50) {
            session_ms * 3 / 5
        } else if is_static {
            session_ms + rng.range(2_000, 5_000)
        } else {
            rng.range(500, 8_000)
        };
        crashes.push((at, away));
        at += away + rng.range(4_000, 10_000);
    }
    crashes
}

/// What can happen to the owner of a group: it crashes or stops while the group is stable or
/// just as the last member joins, or it starts late; its link to the `groups` table is held or
/// lossy.
fn owner_faults(rng: &mut Rng, group: &str, nodes: &[NodeId], late: Option<u64>) -> Vec<Timed> {
    let owner = owner_of(group, nodes);
    let mut plan = Vec::new();
    let mut at = |at_ms: u64, action: Action| plan.push(Timed { at_ms, action });
    let back =
        |rng: &mut Rng, from: u64, lo: u64, hi: u64| (from + rng.range(lo, hi)).min(HEAL_MS - 1);
    match rng.below(7) {
        0 | 1 => {
            let start = rng.range(14_000, 30_000);
            at(start, Action::CrashBroker(owner));
            at(
                back(rng, start, 2_000, 14_000),
                Action::RestartBroker(owner),
            );
        }
        2 | 3 => {
            let start = late.map_or(20_000, |at| at + 300).min(HEAL_MS - 8_000);
            at(start, Action::CrashBroker(owner));
            at(
                back(rng, start, 2_000, 12_000),
                Action::RestartBroker(owner),
            );
        }
        4 => {
            let start = rng.range(12_000, 30_000);
            at(start, Action::StopBroker(owner));
            at(
                back(rng, start, 2_000, 12_000),
                Action::RestartBroker(owner),
            );
        }
        5 => {
            at(1_500, Action::StopBroker(owner));
            at(rng.range(10_000, 18_000), Action::RestartBroker(owner));
        }
        _ => {}
    }
    if rng.percent(35) {
        let start = rng.range(10_000, 28_000);
        let end = back(rng, start, 5_000, 14_000);
        at(start, Action::HoldGroups(owner));
        at(start, Action::Hold(owner));
        at(end, Action::ReleaseGroups(owner));
        at(end, Action::Release(owner));
    }
    if rng.percent(30) {
        let start = rng.range(FAULTS_FROM_MS, 28_000);
        at(start, Action::LossyGroups(owner));
        at(back(rng, start, 3_000, 14_000), Action::SteadyGroups(owner));
    }
    plan
}

/// In some seeds, every replica of the `groups` table is down for 2 to 6 s.
fn table_faults(seed: u64) -> Vec<Timed> {
    let mut rng = Rng::new(seed);
    if !rng.percent(25) {
        return Vec::new();
    }
    let start = rng.range(12_000, 30_000);
    let end = start + rng.range(2_000, 6_000);
    let down = (0..3).map(|i| Timed {
        at_ms: start,
        action: Action::CrashGroupReplica(i),
    });
    let up = (0..3).map(|i| Timed {
        at_ms: end,
        action: Action::RestartGroupReplica(i),
    });
    down.chain(up).collect()
}

/// The one-shot client's requests: it creates the topics, and then now and then describes a
/// group, lists the groups, or commits and reads the offsets of a simple consumer's group of its
/// own. Late in the run, once the members are gone, it deletes the offsets of one group and the
/// other group.
fn requests(rng: &mut Rng, topics: &[String], groups: &[&str], nodes: &[NodeId]) -> Vec<Scripted> {
    let mut script = Vec::new();
    let mut step = |rng: &mut Rng, at_ms: u64, op: Op| {
        script.push(Scripted {
            at_ms,
            client: CLIENT,
            zone: None,
            connect_to: *rng.pick(nodes),
            op,
            by_id: false,
        });
    };
    let find = |group: &str| Op::FindCoordinator {
        group: group.to_owned(),
    };
    for (k, topic) in topics.iter().enumerate() {
        for again in [1_200, 2_200] {
            let partitions = u32::try_from(rng.range(3, 6)).unwrap_or(3);
            let create = Op::Create {
                name: topic.clone(),
                partitions,
                retention: None,
            };
            step(rng, again + 100 * k as u64, create);
        }
    }
    let mut at_ms = rng.range(5_000, 6_000);
    while at_ms < CLOSE_FROM_MS - 2_000 {
        let group = (*rng.pick(groups)).to_owned();
        let simple = format!("sc{}", rng.below(2));
        let topic = rng.pick(topics).clone();
        let (about, op) = match rng.below(10) {
            0..4 => (
                group.clone(),
                Op::DescribeGroups {
                    groups: vec![group],
                },
            ),
            4..6 => {
                let states = if rng.percent(50) {
                    Vec::new()
                } else {
                    vec!["Stable".to_owned(), "Empty".to_owned()]
                };
                (String::new(), Op::ListGroups { states })
            }
            6..9 => {
                let offsets = vec![CommitOffset {
                    topic,
                    partition: i32::try_from(rng.below(3)).unwrap_or(0),
                    offset: i64::try_from(at_ms / 10).unwrap_or(0),
                }];
                let commit = Op::OffsetCommit {
                    group: simple.clone(),
                    member_id: String::new(),
                    instance_id: None,
                    generation: -1,
                    offsets,
                };
                (simple, commit)
            }
            _ => {
                let fetch = Op::OffsetFetch {
                    group: simple.clone(),
                    partitions: None,
                    require_stable: rng.percent(30),
                };
                (simple, fetch)
            }
        };
        if !about.is_empty() {
            step(rng, at_ms, find(&about));
        }
        step(rng, at_ms + 100, op);
        at_ms += rng.range(1_000, 3_000);
    }
    closing_requests(rng, topics, groups, nodes, &mut script);
    script
}

/// Late in the run, once the members are gone, the one-shot client deletes an offset of the first
/// group and deletes the last group, and then describes it and lists the groups.
fn closing_requests(
    rng: &mut Rng,
    topics: &[String],
    groups: &[&str],
    nodes: &[NodeId],
    script: &mut Vec<Scripted>,
) {
    let (first, last) = (groups[0], groups[groups.len() - 1]);
    let find = |group: &str| Op::FindCoordinator {
        group: group.to_owned(),
    };
    let steps = [
        (CLOSE_FROM_MS, find(first)),
        (
            CLOSE_FROM_MS + 200,
            Op::OffsetDelete {
                group: first.to_owned(),
                partitions: vec![(topics[0].clone(), 0)],
            },
        ),
        (CLOSE_FROM_MS + 4_000, find(last)),
        (
            CLOSE_FROM_MS + 4_200,
            Op::DeleteGroups {
                groups: vec![last.to_owned()],
            },
        ),
        (CLOSE_FROM_MS + 6_000, find(last)),
        (
            CLOSE_FROM_MS + 6_200,
            Op::DescribeGroups {
                groups: vec![last.to_owned()],
            },
        ),
        (QUIET_FROM_MS - 8_000, Op::ListGroups { states: Vec::new() }),
    ];
    for (at_ms, op) in steps {
        script.push(Scripted {
            at_ms,
            client: CLIENT,
            zone: None,
            connect_to: *rng.pick(nodes),
            op,
            by_id: false,
        });
    }
}
