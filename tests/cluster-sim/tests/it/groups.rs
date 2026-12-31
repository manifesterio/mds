//! The situations of the group protocol as scenarios, each at a fixed seed with the faults the
//! situation itself has and no others, scaled to the simulation's short timers: a group waits
//! half a second for more members before its first generation, a member's session is 6 s, its
//! rebalance timeout 8 s, and heartbeats come every third of a session. Each asserts the answers,
//! the generations, who leads, and what the `groups` table holds.
use crate::scenarios::{at, clean_reading, events_of, find, layout, producer, step};
use bytes::Bytes;
use manifester_cluster_sim::world::plan::owner_of;
use manifester_cluster_sim::{
    Action, Answer, Assignor, Commit, CommitOffset, Consumer, Event, Membership, Op, Run, Scripted,
    Timed, Write,
};
use mds_kafka_broker_core::group::{GroupRecord, MemberRecord};
use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_protocol::consumer::MemberAssignment;
use std::collections::{BTreeMap, BTreeSet};

const GROUP: &str = "payments";
const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];

const NONE: i16 = 0;
const NOT_COORDINATOR: i16 = 16;
const ILLEGAL_GENERATION: i16 = 22;
const UNKNOWN_MEMBER_ID: i16 = 25;
const REBALANCE_IN_PROGRESS: i16 = 27;
const MEMBER_ID_REQUIRED: i16 = 79;

/// The consumer `index` as a member of [`GROUP`], which reads `orders` and commits every 0.4 s.
fn member(index: usize, from_ms: u64) -> Consumer {
    Consumer {
        index,
        zone: None,
        bootstrap: NODES.to_vec(),
        topics: vec!["orders".to_owned()],
        stalls: Vec::new(),
        from_ms,
        until_ms: u64::MAX,
        elsewhere: 0,
        group: Some(Membership {
            group: GROUP.to_owned(),
            assignor: Assignor::Range,
            instance: None,
            session_ms: 6_000,
            rebalance_ms: 8_000,
            commit_every_ms: 400,
            crashes: Vec::new(),
            hangs: Vec::new(),
            leaves: false,
            stale_commits: false,
        }),
    }
}

/// The settings of a member consumer.
fn settings(consumer: &mut Consumer) -> &mut Membership {
    consumer.group.as_mut().expect("a member of a group")
}

/// The number the history gives a consumer.
fn client(consumer: &Consumer) -> usize {
    200 + consumer.index
}

/// Runs `members` of [`GROUP`] and a producer of `orders`, a topic of `partitions`, with the
/// scripted `steps` and the `plan` until `run_ms`; the faults end 12 s before. Members stop 1 s
/// before the end, unless they stop sooner.
#[track_caller]
fn walk(
    partitions: u32,
    members: &[Consumer],
    steps: &[Scripted],
    plan: &[Timed],
    run_ms: u64,
) -> Run {
    let create = Op::Create {
        name: "orders".to_owned(),
        partitions,
        retention: None,
    };
    let mut script = vec![step(0, NodeId(1), 1_000, create)];
    script.extend_from_slice(steps);
    let mut members = members.to_vec();
    for member in &mut members {
        member.until_ms = member.until_ms.min(run_ms - 1_000);
    }
    let producers = [producer(0, 100, run_ms - 10_000, &["orders"], 0)];
    let mut plan = plan.to_vec();
    plan.push(at(run_ms - 12_000, Action::Heal));
    clean_reading(
        layout(&[1, 1, 1]),
        &script,
        (&producers, &members),
        &plan,
        run_ms,
    )
}

fn short(id: &str) -> &str {
    id.get(..8).unwrap_or(id)
}

/// What a client sent and what it got, one line a call: for the message of a failed assertion.
fn story(run: &Run) -> String {
    let mut lines = vec![String::new()];
    for e in &run.history.events {
        let text = match (&e.op, &e.answer) {
            (
                Op::JoinGroup { member_id, .. },
                Answer::Joined {
                    error_code,
                    generation,
                    leader,
                    members,
                    ..
                },
            ) => format!(
                "join {} -> {error_code} gen {generation} leader {} members {}",
                short(member_id),
                short(leader),
                members.len()
            ),
            (
                Op::SyncGroup {
                    member_id,
                    generation,
                    assignments,
                    ..
                },
                Answer::Synced { error_code, .. },
            ) => format!(
                "sync {} gen {generation} ({} assignments) -> {error_code}",
                short(member_id),
                assignments.len()
            ),
            (
                Op::Heartbeat {
                    member_id,
                    generation,
                    ..
                },
                Answer::Beat { error_code },
            ) if *error_code != NONE => {
                format!(
                    "heartbeat {} gen {generation} -> {error_code}",
                    short(member_id)
                )
            }
            (
                Op::OffsetCommit {
                    member_id,
                    generation,
                    ..
                },
                Answer::GroupCodes { codes, .. },
            ) if codes.iter().any(|c| *c != NONE) => {
                format!("commit {} gen {generation} -> {codes:?}", short(member_id))
            }
            (Op::LeaveGroup { members, .. }, a) => format!("leave {members:?} -> {a:?}"),
            (
                Op::JoinGroup { .. }
                | Op::SyncGroup { .. }
                | Op::Heartbeat { .. }
                | Op::OffsetCommit { .. },
                Answer::None(why),
            ) => {
                format!("{:?} -> none: {why}", short_op(&e.op))
            }
            _ => continue,
        };
        lines.push(format!(
            "{:>6}..{:<6} k{} at node {}: {text}",
            e.start_ms,
            e.end_ms,
            e.client.saturating_sub(200),
            e.broker.0
        ));
    }
    lines.join("\n")
}

fn short_op(op: &Op) -> &'static str {
    match op {
        Op::JoinGroup { .. } => "join",
        Op::SyncGroup { .. } => "sync",
        Op::Heartbeat { .. } => "heartbeat",
        _ => "commit",
    }
}

/// The events of a consumer, in the order they began.
fn of<'a>(run: &'a Run, consumer: &Consumer) -> Vec<&'a Event> {
    let events = run.history.events.iter();
    events.filter(|e| e.client == client(consumer)).collect()
}

/// The `JoinGroup` calls of a consumer that were answered with a generation.
fn joined<'a>(run: &'a Run, consumer: &Consumer) -> Vec<&'a Event> {
    let joined = of(run, consumer).into_iter();
    let ok = |e: &&Event| {
        matches!(
            e.answer,
            Answer::Joined {
                error_code: NONE,
                ..
            }
        )
    };
    joined.filter(ok).collect()
}

/// The generation, leader and listed members of a `JoinGroup` answer.
fn grant(event: &Event) -> (i32, &str, usize) {
    match &event.answer {
        Answer::Joined {
            generation,
            leader,
            members,
            ..
        } => (*generation, leader, members.len()),
        other => panic!("not a join answer: {other:?}"),
    }
}

/// The member ids a consumer held, in the order it got them.
fn ids(run: &Run, consumer: &Consumer) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    for event in joined(run, consumer) {
        if let Answer::Joined { member_id, .. } = &event.answer
            && ids.last() != Some(member_id)
        {
            ids.push(member_id.clone());
        }
    }
    ids
}

/// The partitions an assignment holds.
fn assigned(bytes: &[u8]) -> BTreeSet<(String, i32)> {
    let read = MemberAssignment::try_from(Bytes::copy_from_slice(bytes)).expect("an assignment");
    let parts = read.assignment.assigned_partitions.into_iter();
    parts
        .flat_map(|t| t.partitions.into_iter().map(move |p| (t.topic.clone(), p)))
        .collect()
}

/// A generation of the group as the `groups` table shows it when its leader's sync lands.
struct Stable<'a> {
    commit: &'a Commit,
    index: usize,
    record: &'a GroupRecord,
    members: BTreeMap<String, &'a MemberRecord>,
}

/// Every write of a stable generation of [`GROUP`], in log order.
fn stable_writes(run: &Run) -> Vec<Stable<'_>> {
    let mut found = Vec::new();
    for (index, commit) in run.history.group_commits.iter().enumerate() {
        for write in &commit.writes {
            let Write::Group {
                num,
                group: Some((name, record)),
            } = write
            else {
                continue;
            };
            if !record.stable || name != GROUP {
                continue;
            }
            let members = commit.writes.iter().filter_map(|w| match w {
                Write::GroupMember {
                    num: n,
                    generation,
                    id,
                    member: Some(member),
                } if n == num && *generation == record.generation => Some((id.0.clone(), member)),
                _ => None,
            });
            found.push(Stable {
                commit,
                index,
                record,
                members: members.collect(),
            });
        }
    }
    found
}

/// The write of generation `generation`, if it was made.
fn generation<'a>(written: &'a [Stable<'a>], generation: i32) -> Option<&'a Stable<'a>> {
    written.iter().find(|s| s.record.generation == generation)
}

/// The generations of the stable writes made before `before_ms`, in order; a write that renames a
/// member does not count again.
fn generations_before(run: &Run, before_ms: u64) -> Vec<i32> {
    let written = stable_writes(run);
    let early = written.iter().filter(|s| s.commit.sent_ms < before_ms);
    let mut generations: Vec<i32> = early.map(|s| s.record.generation).collect();
    generations.dedup();
    generations
}

/// The assignment of a member in a stable write.
fn held_in(write: &Stable<'_>, id: &str) -> BTreeSet<(String, i32)> {
    assigned(&write.members[id].assignment)
}

/// Whether every partition of a commit was answered `code`.
fn all_are(codes: &[i16], code: i16) -> bool {
    !codes.is_empty() && codes.iter().all(|c| *c == code)
}

/// The commit calls a consumer made, with the codes they were answered.
fn commits_of<'a>(run: &'a Run, consumer: &Consumer) -> Vec<(&'a Event, i32, &'a [i16])> {
    let mut commits = Vec::new();
    for event in of(run, consumer) {
        if let (Op::OffsetCommit { generation, .. }, Answer::GroupCodes { codes, .. }) =
            (&event.op, &event.answer)
        {
            commits.push((event, *generation, codes.as_slice()));
        }
    }
    commits
}

/// Three members that start a stable group: they join within the
/// group's first wait.
fn three() -> [Consumer; 3] {
    [member(4, 3_000), member(5, 3_150), member(6, 3_300)]
}

#[test]
fn the_first_join_of_three_consumers_makes_generation_one_after_two_waits_and_writes_once_the_leader_syncs()
 {
    let members = three();
    let run = walk(6, &members, &[], &[], 20_000);
    let story = story(&run);
    let [c1, c2, c3] = &members;
    let ids: Vec<String> = members.iter().map(|m| ids(&run, m)[0].clone()).collect();
    // Each is first told to come back with the id it was given.
    for who in &members {
        let first = of(&run, who)
            .into_iter()
            .find(|e| matches!(e.op, Op::JoinGroup { .. }))
            .expect("a join");
        assert!(
            matches!(
                first.answer,
                Answer::Joined {
                    error_code: MEMBER_ID_REQUIRED,
                    ..
                }
            ),
            "{story}"
        );
    }
    // Nobody is answered before the last of them has joined, and then all in generation 1, with c1
    // leading and listing the three.
    let firsts: Vec<&Event> = members.iter().map(|m| joined(&run, m)[0]).collect();
    let third_join = of(&run, c3)
        .into_iter()
        .filter(|e| matches!(&e.op, Op::JoinGroup { member_id, .. } if !member_id.is_empty()))
        .map(|e| e.start_ms)
        .min()
        .expect("a join");
    for (event, who) in firsts.iter().zip(&members) {
        let (generation, leader, listed) = grant(event);
        assert_eq!((generation, leader), (1, ids[0].as_str()), "{story}");
        assert_eq!(listed, if who.index == c1.index { 3 } else { 0 }, "{story}");
        assert!(event.end_ms >= third_join + 400, "{story}");
        assert!(matches!(&event.answer, Answer::Joined { protocol, .. } if protocol == "range"));
    }
    let ends = firsts.iter().map(|e| e.end_ms);
    assert!(ends.clone().max() < ends.min().map(|m| m + 300), "{story}");
    // The write that makes the generation holds the three members and the leader's name; before
    // it the table holds only the group's creation.
    let written = stable_writes(&run);
    let one = generation(&written, 1).expect("generation 1");
    assert_eq!(one.record.leader, ids[0], "{story}");
    assert_eq!(one.record.protocol, "range");
    assert_eq!(
        one.members.keys().cloned().collect::<BTreeSet<_>>(),
        ids.iter().cloned().collect::<BTreeSet<_>>()
    );
    let before = &run.history.group_commits[..one.index];
    for write in before.iter().flat_map(|c| &c.writes) {
        assert!(
            matches!(
                write,
                Write::GroupCounter(_)
                    | Write::GroupName { .. }
                    | Write::Group {
                        group: Some((
                            _,
                            GroupRecord {
                                stable: false,
                                generation: 0,
                                ..
                            }
                        )),
                        ..
                    }
                    | Write::GroupFence { .. }
            ),
            "a write before the first generation: {write:?}\n{story}"
        );
    }
    // They are synced with 2 partitions of the 6 each, none twice.
    let parts: Vec<BTreeSet<(String, i32)>> = ids.iter().map(|id| held_in(one, id)).collect();
    assert!(parts.iter().all(|p| p.len() == 2), "{parts:?}");
    assert_eq!(parts.iter().flatten().collect::<BTreeSet<_>>().len(), 6);
    for who in [c1, c2, c3] {
        let sync = of(&run, who)
            .into_iter()
            .find(|e| matches!(e.op, Op::SyncGroup { .. }));
        assert!(
            matches!(
                sync.map(|e| &e.answer),
                Some(Answer::Synced {
                    error_code: NONE,
                    ..
                })
            ),
            "{story}"
        );
    }
}

#[test]
fn a_fourth_consumer_joining_a_stable_group_makes_generation_two_with_all_four_and_deletes_the_old_members()
 {
    let mut members = three().to_vec();
    members.push(member(7, 10_000));
    let run = walk(6, &members, &[], &[], 30_000);
    let story = story(&run);
    let ids: Vec<Vec<String>> = members.iter().map(|m| ids(&run, m)).collect();
    // c4's first call is answered with its id, its second is parked.
    let first = of(&run, &members[3])
        .into_iter()
        .find(|e| matches!(e.op, Op::JoinGroup { .. }))
        .expect("a join");
    assert!(
        matches!(
            first.answer,
            Answer::Joined {
                error_code: MEMBER_ID_REQUIRED,
                ..
            }
        ),
        "{story}"
    );
    // The others are told to rejoin by their heartbeats, and all four get generation 2 with c1
    // still leading and listing four.
    let beats: Vec<&Event> = members[..3]
        .iter()
        .flat_map(|m| of(&run, m))
        .filter(|e| {
            matches!(
                e.answer,
                Answer::Beat {
                    error_code: REBALANCE_IN_PROGRESS
                }
            )
        })
        .collect();
    assert!(beats.len() >= 3, "{story}");
    for (who, held) in members.iter().zip(&ids) {
        let second = joined(&run, who)
            .into_iter()
            .find(|e| grant(e).0 == 2)
            .expect("generation 2");
        let (_, leader, listed) = grant(second);
        assert_eq!(leader, ids[0][0], "{story}");
        assert_eq!(
            listed,
            if who.index == members[0].index { 4 } else { 0 },
            "{story}"
        );
        assert_eq!(
            held.last().map(String::as_str),
            Some(held[0].as_str()),
            "ids stay: {held:?}"
        );
    }
    let written = stable_writes(&run);
    let two = generation(&written, 2).expect("generation 2");
    assert_eq!(two.members.len(), 4, "{story}");
    let sizes: BTreeSet<usize> = ids.iter().map(|id| held_in(two, &id[0]).len()).collect();
    assert_eq!(sizes, BTreeSet::from([1, 2]), "{story}");
    // The write that makes generation 2 deletes the members of generation 1.
    let later = &run.history.group_commits[two.index..];
    let deleted = later.iter().flat_map(|c| &c.writes).filter(|w| {
        matches!(
            w,
            Write::GroupMember {
                generation: 1,
                member: None,
                ..
            }
        )
    });
    assert_eq!(deleted.count(), 3, "{story}");
}

#[test]
fn a_member_that_crashes_is_removed_when_its_session_ends_and_the_others_make_the_next_generation()
{
    let mut members = three();
    for m in &mut members {
        settings(m).session_ms = 3_000;
    }
    settings(&mut members[2]).crashes = vec![(12_000, 60_000)];
    let run = walk(6, &members, &[], &[], 30_000);
    let story = story(&run);
    let ids: Vec<String> = members.iter().map(|m| ids(&run, m)[0].clone()).collect();
    let last_seen = of(&run, &members[2])
        .iter()
        .map(|e| e.start_ms)
        .max()
        .expect("events");
    let written = stable_writes(&run);
    let two = generation(&written, 2).expect("generation 2");
    assert_eq!(
        two.members.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([ids[0].clone(), ids[1].clone()]),
        "{story}"
    );
    assert_eq!(two.record.leader, ids[0], "{story}");
    // Not before its session ended, and within it and a round of heartbeats and the write.
    let removed_after = two.commit.sent_ms - last_seen;
    assert!(
        (3_000..=3_000 + 2_500).contains(&removed_after),
        "{removed_after} ms\n{story}"
    );
    let beats = members[..2].iter().flat_map(|m| of(&run, m)).filter(|e| {
        matches!(
            e.answer,
            Answer::Beat {
                error_code: REBALANCE_IN_PROGRESS
            }
        )
    });
    assert!(beats.count() >= 2, "{story}");
    assert_eq!(generations_before(&run, 28_000), [1, 2], "{story}");
}

#[test]
fn when_the_leader_leaves_the_lowest_member_id_leads_the_next_generation() {
    let mut members = three();
    let leaving = settings(&mut members[0]);
    leaving.leaves = true;
    members[0].until_ms = 15_000;
    let run = walk(6, &members, &[], &[], 30_000);
    let story = story(&run);
    let ids: Vec<String> = members.iter().map(|m| ids(&run, m)[0].clone()).collect();
    let leave = of(&run, &members[0])
        .into_iter()
        .find(|e| matches!(e.op, Op::LeaveGroup { .. }))
        .expect("a leave");
    assert!(
        matches!(&leave.answer, Answer::GroupCodes { error_code: NONE, codes } if codes == &[NONE]),
        "{story}"
    );
    let written = stable_writes(&run);
    assert_eq!(generation(&written, 1).expect("one").record.leader, ids[0]);
    let two = generation(&written, 2).expect("generation 2");
    assert_eq!(two.record.leader, ids[1], "{story}");
    assert_eq!(
        two.members.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([ids[1].clone(), ids[2].clone()]),
        "{story}"
    );
    for (who, listed) in [(&members[1], 2), (&members[2], 0)] {
        let second = joined(&run, who)
            .into_iter()
            .find(|e| grant(e).0 == 2)
            .expect("two");
        assert_eq!(
            (grant(second).1, grant(second).2),
            (ids[1].as_str(), listed),
            "{story}"
        );
    }
    let later = &run.history.group_commits[two.index..];
    let deleted = later.iter().flat_map(|c| &c.writes).filter(|w| {
        matches!(
            w,
            Write::GroupMember {
                generation: 1,
                member: None,
                ..
            }
        )
    });
    assert_eq!(deleted.count(), 3, "{story}");
}

#[test]
fn a_static_member_that_restarts_within_its_session_keeps_the_generation_and_its_assignment() {
    let mut members = three();
    settings(&mut members[1]).instance = Some("payments-2".to_owned());
    settings(&mut members[1]).crashes = vec![(12_000, 2_000)];
    let run = walk(6, &members, &[], &[], 30_000);
    let story = story(&run);
    let ids = ids(&run, &members[1]);
    assert_eq!(ids.len(), 2, "the id changes once: {ids:?}\n{story}");
    assert!(ids[0].starts_with("payments-2-"), "{ids:?}");
    assert_eq!(generations_before(&run, 28_000), [1], "{story}");
    // Nothing of the group is told: no heartbeat and no commit of the others after the crash is
    // answered with a rebalance.
    let others = [&members[0], &members[2]];
    let told = others.iter().flat_map(|m| of(&run, m)).filter(|e| {
        e.start_ms > 12_000
            && matches!(
                e.answer,
                Answer::Beat {
                    error_code: REBALANCE_IN_PROGRESS
                }
            )
    });
    assert_eq!(told.count(), 0, "{story}");
    // The write that renames it holds the new id in the same generation, with the old one deleted.
    let written = stable_writes(&run);
    let renamed = written
        .iter()
        .find(|s| s.members.contains_key(&ids[1]))
        .expect("the write that renames it");
    assert_eq!(renamed.record.generation, 1);
    let old = run.history.group_commits[renamed.index].writes.iter().any(|w| {
        matches!(w, Write::GroupMember { generation: 1, id, member: None, .. } if id.0 == ids[0])
    });
    assert!(old, "{story}");
    // It is answered with the assignment it had.
    let syncs: Vec<&Event> = of(&run, &members[1])
        .into_iter()
        .filter(|e| {
            matches!(
                e.answer,
                Answer::Synced {
                    error_code: NONE,
                    ..
                }
            )
        })
        .collect();
    let held = |e: &Event| match &e.answer {
        Answer::Synced { assignment, .. } => assigned(assignment),
        _ => BTreeSet::new(),
    };
    assert_eq!(held(syncs[0]), held(syncs[syncs.len() - 1]), "{story}");
    assert!(!held(syncs[0]).is_empty());
}

#[test]
fn a_second_process_with_the_instance_id_of_a_static_member_replaces_it_and_the_first_is_fenced() {
    let mut members = three().to_vec();
    settings(&mut members[1]).instance = Some("payments-2".to_owned());
    members.push(member(7, 12_000));
    settings(&mut members[3]).instance = Some("payments-2".to_owned());
    let run = walk(6, &members, &[], &[], 30_000);
    let story = story(&run);
    // The first process is told at its next heartbeat that its id is fenced, and stops for good.
    let first = of(&run, &members[1]);
    let last = first.last().expect("events");
    assert!(
        matches!(
            last.answer,
            Answer::Beat { error_code: 82 } | Answer::GroupCodes { .. }
        ),
        "{story}\n{last:?}"
    );
    let fenced = first.iter().any(|e| {
        matches!(e.answer, Answer::Beat { error_code: 82 })
            || matches!(&e.answer, Answer::GroupCodes { codes, .. } if codes.contains(&82))
    });
    assert!(fenced, "{story}");
    assert!(last.start_ms < 20_000, "it went on: {story}");
    // The second takes its place in the same generation, with the assignment it had.
    assert_eq!(generations_before(&run, 28_000), [1], "{story}");
    let ids = ids(&run, &members[3]);
    let written = stable_writes(&run);
    let renamed = written
        .iter()
        .find(|s| s.members.contains_key(&ids[0]))
        .expect("the rename");
    let old = ids_of_instance(&written, "payments-2");
    assert_eq!(old.len(), 2, "{old:?}\n{story}");
    assert_eq!(
        held_in(renamed, &old[1]),
        held_in(&written[0], &old[0]),
        "{story}"
    );
}

/// The member ids that held an instance, in the order the table got them.
fn ids_of_instance(written: &[Stable<'_>], instance: &str) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    for write in written {
        for (id, member) in &write.members {
            let named = member.instance_id.as_ref().is_some_and(|i| i.0 == instance);
            if named && !ids.contains(id) {
                ids.push(id.clone());
            }
        }
    }
    ids
}

#[test]
fn a_static_member_that_comes_back_after_its_session_is_removed_and_joins_as_a_new_member() {
    let mut members = three();
    settings(&mut members[1]).instance = Some("payments-2".to_owned());
    settings(&mut members[1]).crashes = vec![(12_000, 9_000)];
    let run = walk(6, &members, &[], &[], 40_000);
    let story = story(&run);
    let generations = generations_before(&run, 28_000);
    assert!(
        generations.len() >= 3,
        "removed, and then joined again: {generations:?}\n{story}"
    );
    let ids = ids(&run, &members[1]);
    assert_eq!(ids.len(), 2, "{story}");
    let written = stable_writes(&run);
    let last = written.last().expect("a write");
    assert!(last.members.contains_key(&ids[1]), "{story}");
}

#[test]
fn cooperative_sticky_takes_two_rounds_for_a_new_member_and_gives_a_partition_away_only_after_its_owner_lists_it_no_more()
 {
    let mut members = three().to_vec();
    members.push(member(7, 12_000));
    for m in &mut members {
        settings(m).assignor = Assignor::CooperativeSticky;
    }
    let run = walk(12, &members, &[], &[], 34_000);
    let story = story(&run);
    let ids: Vec<String> = members
        .iter()
        .map(|m| ids(&run, m).pop().expect("an id"))
        .collect();
    let written = stable_writes(&run);
    assert_eq!(generations_before(&run, 30_000), [1, 2, 3], "{story}");
    let (one, two, three) = (
        generation(&written, 1).expect("one"),
        generation(&written, 2).expect("two"),
        generation(&written, 3).expect("three"),
    );
    let all = |g: &Stable<'_>| -> BTreeSet<(String, i32)> {
        g.members.keys().flat_map(|id| held_in(g, id)).collect()
    };
    // Round 1: the three keep what they can, and what moves is given to nobody; c4 has nothing.
    assert_eq!(all(one).len(), 12);
    let round_one: Vec<usize> = ids.iter().map(|id| held_in(two, id).len()).collect();
    assert_eq!(round_one, [3, 3, 3, 0], "{story}");
    let withheld: BTreeSet<_> = all(one).difference(&all(two)).cloned().collect();
    assert_eq!(withheld.len(), 3, "{story}");
    for id in &ids[..3] {
        assert!(
            held_in(two, id).is_subset(&held_in(one, id)),
            "a member gained: {story}"
        );
    }
    // Round 2: c4 gets exactly those, and the others keep theirs.
    assert_eq!(held_in(three, &ids[3]), withheld, "{story}");
    for id in &ids[..3] {
        assert_eq!(held_in(three, id), held_in(two, id), "{story}");
    }
    assert!(two.commit.sent_ms < three.commit.sent_ms);
}

/// The group written in `run` is owned by this node while no broker is down.
fn owner() -> NodeId {
    owner_of(GROUP, &NODES)
}

#[test]
fn an_owner_that_crashes_while_the_group_is_stable_is_replaced_and_the_group_goes_on_as_it_was() {
    let (old, mut others) = (owner(), NODES.to_vec());
    others.retain(|n| *n != old);
    let members = three();
    let plan = [at(15_000, Action::CrashBroker(old))];
    let run = walk(6, &members, &[], &plan, 60_000);
    let story = story(&run);
    let fences = crate::scenarios::fence_owners(&run);
    assert_eq!(fences[0], old);
    let taken = run.history.group_commits.iter().find(|c| {
        c.writes.iter().any(
            |w| matches!(w, Write::GroupFence { owner: Some((n, _)), .. } if others.contains(n)),
        )
    });
    let taken = taken.expect("a fence of another broker");
    // The new owner wins once it finds the old one dead: its record has not changed for 9 s.
    assert!(
        (22_000..30_000).contains(&taken.sent_ms),
        "{}\n{story}",
        taken.sent_ms
    );
    let new = others
        .iter()
        .copied()
        .find(|n| fences.contains(n))
        .expect("the new owner");
    // No rebalance, no generation change, and no member lost: each is answered by the new owner
    // at the generation it holds.
    assert_eq!(generations_before(&run, 45_000), [1], "{story}");
    for who in &members {
        let beats = of(&run, who).into_iter().filter(|e| {
            e.broker == new
                && matches!(&e.op, Op::Heartbeat { generation: 1, .. })
                && matches!(e.answer, Answer::Beat { error_code: NONE })
        });
        assert!(beats.count() >= 1, "{story}");
    }
}

#[test]
fn a_broker_that_starts_late_and_wins_a_group_from_its_live_owner_is_found_by_the_members_and_the_group_goes_on_as_it_was()
 {
    let returning = owner();
    let mut others = NODES.to_vec();
    others.retain(|n| *n != returning);
    let second = owner_of(GROUP, &others);
    let members = three();
    let plan = [
        at(1_500, Action::StopBroker(returning)),
        at(12_000, Action::RestartBroker(returning)),
    ];
    let run = walk(6, &members, &[], &plan, 45_000);
    let story = story(&run);
    let fences = crate::scenarios::fence_owners(&run);
    assert_eq!(fences[..2], [second, returning], "{fences:?}\n{story}");
    // The old owner tells the members that it is not the coordinator, once it sees the new broker,
    // and they find the new one.
    let told = members
        .iter()
        .flat_map(|m| commits_of(&run, m))
        .filter(|(e, _, codes)| {
            e.broker == second && e.start_ms > 12_000 && codes.contains(&NOT_COORDINATOR)
        });
    assert!(told.count() > 0, "{story}");
    // The group goes on as it was.
    assert_eq!(generations_before(&run, 33_000), [1], "{story}");
    for who in &members {
        let beats = of(&run, who).into_iter().filter(|e| {
            e.broker == returning
                && matches!(&e.op, Op::Heartbeat { generation: 1, .. })
                && matches!(e.answer, Answer::Beat { error_code: NONE })
        });
        assert!(beats.count() >= 1, "{story}");
    }
}

#[test]
fn an_owner_that_crashes_mid_rebalance_loses_that_rebalance_and_the_new_owner_makes_the_generation_once()
 {
    let members = {
        let mut members = three().to_vec();
        members.push(member(7, 15_000));
        for m in &mut members {
            settings(m).session_ms = 9_000;
        }
        members
    };
    let old = owner();
    let plan = [at(15_450, Action::CrashBroker(old))];
    let run = walk(6, &members, &[], &plan, 60_000);
    let story = story(&run);
    let written = stable_writes(&run);
    let fenced = run
        .history
        .group_commits
        .iter()
        .enumerate()
        .filter(|(_, c)| {
            c.writes
                .iter()
                .any(|w| matches!(w, Write::GroupFence { owner: Some((n, _)), .. } if *n != old))
        })
        .map(|(i, _)| i)
        .next()
        .expect("the new owner's fence");
    // Nothing of the rebalance was written by the old owner.
    assert!(
        written
            .iter()
            .all(|s| s.index > fenced || s.record.generation == 1),
        "{story}"
    );
    // The new owner holds generation 1, tells c4 its id is unknown, and makes generation 2.
    let two = generation(&written, 2).expect("generation 2");
    assert!(two.index > fenced, "{story}");
    assert_eq!(two.members.len(), 4, "{story}");
    let c4: Vec<&Event> = of(&run, &members[3])
        .into_iter()
        .filter(|e| matches!(e.op, Op::JoinGroup { .. }))
        .collect();
    let codes: Vec<i16> = c4
        .iter()
        .filter_map(|e| match &e.answer {
            Answer::Joined { error_code, .. } => Some(*error_code),
            _ => None,
        })
        .collect();
    assert_eq!(
        codes
            .iter()
            .copied()
            .filter(|c| *c != 0)
            .collect::<Vec<_>>(),
        [MEMBER_ID_REQUIRED, UNKNOWN_MEMBER_ID, MEMBER_ID_REQUIRED],
        "{codes:?}\n{story}"
    );
    assert_eq!(generations_before(&run, 45_000), [1, 2], "{story}");
}

#[test]
fn an_offset_commit_during_a_rebalance_is_answered_by_the_state_of_the_rebalance() {
    let mut members = three().to_vec();
    members.push(member(7, 10_000));
    settings(&mut members[0]).stale_commits = true;
    let nobody = vec![
        step(1, NodeId(1), 20_000, find(GROUP)),
        step(
            1,
            NodeId(1),
            20_200,
            Op::OffsetCommit {
                group: GROUP.to_owned(),
                member_id: "nobody".to_owned(),
                instance_id: None,
                generation: 2,
                offsets: vec![CommitOffset {
                    topic: "orders".to_owned(),
                    partition: 0,
                    offset: 5,
                }],
            },
        ),
    ];
    let run = walk(6, &members, &nobody, &[], 30_000);
    let story = story(&run);
    let leader = &members[0];
    let all_commits: Vec<(&Event, i32, &[i16])> =
        members.iter().flat_map(|m| commits_of(&run, m)).collect();
    let second = joined(&run, leader)
        .into_iter()
        .find(|e| grant(e).0 == 2)
        .expect("two");
    let joins_answered = second.end_ms;
    let stable_at = joined(&run, leader);
    let _ = stable_at;
    // While members rejoin, a commit of generation 1 is taken.
    let early = all_commits.iter().filter(|(e, g, codes)| {
        *g == 1 && e.start_ms > 10_000 && e.end_ms < joins_answered && all_are(codes, NONE)
    });
    assert!(early.count() > 0, "{story}");
    // Once generation 2 is made and not yet synced, the old generation is illegal and the new one
    // is a rebalance in progress.
    let syncs: Vec<u64> = members
        .iter()
        .flat_map(|m| of(&run, m))
        .filter(|e| matches!(&e.op, Op::SyncGroup { generation: 2, .. }))
        .map(|e| e.end_ms)
        .collect();
    let sync_done = syncs.iter().copied().max().expect("syncs");
    let first_sync = syncs.iter().copied().min().expect("syncs");
    let during = |generation: i32, code: i16| {
        all_commits.iter().filter(move |(e, g, codes)| {
            *g == generation
                && e.start_ms >= joins_answered - 5
                && e.end_ms <= sync_done + 5
                && all_are(codes, code)
        })
    };
    assert!(during(1, ILLEGAL_GENERATION).count() > 0, "{story}");
    assert!(during(2, REBALANCE_IN_PROGRESS).count() > 0, "{story}");
    // Afterwards, the old generation is still illegal and the new one is taken.
    let after = all_commits.iter().filter(|(e, g, codes)| {
        e.start_ms >= first_sync && *g == 1 && all_are(codes, ILLEGAL_GENERATION)
    });
    assert!(after.count() > 0, "{story}");
    let taken = all_commits.iter().filter(|(e, g, codes)| {
        e.start_ms > sync_done && *g == 2 && all_are(codes, NONE) && e.end_ms < 25_000
    });
    assert!(taken.count() > 0, "{story}");
    // A member id nobody holds is unknown.
    let unknown = events_of(
        &run,
        |op| matches!(op, Op::OffsetCommit { member_id, .. } if member_id == "nobody"),
    );
    assert!(
        matches!(&unknown[0].answer, Answer::GroupCodes { codes, .. } if codes == &[UNKNOWN_MEMBER_ID]),
        "{:?}",
        unknown[0]
    );
}

#[test]
fn a_simple_consumers_commit_makes_a_group_with_no_members_and_its_offsets_expire_by_their_commit_time()
 {
    let node = NodeId(1);
    let group = "batch";
    let offset = |group: &str, offset: i64, generation: i32, member: &str| Op::OffsetCommit {
        group: group.to_owned(),
        member_id: member.to_owned(),
        instance_id: None,
        generation,
        offsets: vec![CommitOffset {
            topic: "orders".to_owned(),
            partition: 0,
            offset,
        }],
    };
    let read = Op::OffsetFetch {
        group: group.to_owned(),
        partitions: Some(vec![("orders".to_owned(), 0)]),
        require_stable: false,
    };
    let steps = vec![
        step(1, node, 5_000, find(group)),
        step(1, node, 5_100, offset(group, 1250, -1, "")),
        step(1, node, 10_000, offset(group, 1400, -1, "")),
        step(1, node, 10_500, offset(group, 7, 5, "")),
        step(1, node, 11_000, read),
        step(1, node, 12_000, find(GROUP)),
        step(1, node, 12_100, offset(GROUP, 9, -1, "")),
    ];
    let members = three();
    let run = walk(6, &members, &steps, &[], 60_000);
    let commits = events_of(
        &run,
        |op| matches!(op, Op::OffsetCommit { member_id, .. } if member_id.is_empty()),
    );
    let codes: Vec<Vec<i16>> = commits
        .iter()
        .filter(|e| e.client == 1)
        .filter_map(|e| match &e.answer {
            Answer::GroupCodes { codes, .. } => Some(codes.clone()),
            _ => None,
        })
        .collect();
    // The two commits of generation -1 are taken; one that names a generation and no member is
    // for a member that is not there.
    assert_eq!(
        &codes[..3],
        [vec![NONE], vec![NONE], vec![UNKNOWN_MEMBER_ID]],
        "{codes:?}"
    );
    let fetched = events_of(
        &run,
        |op| matches!(op, Op::OffsetFetch { group: g, .. } if g == group),
    );
    assert!(
        matches!(&fetched[0].answer, Answer::OffsetsFetched { error_code: NONE, offsets }
            if offsets.len() == 1 && offsets[0].offset == 1400),
        "{:?}",
        fetched[0]
    );
    // A commit with no generation to a group that has members is no member's.
    assert_eq!(codes[3], [UNKNOWN_MEMBER_ID], "{codes:?}");
    // The first commit made the group and wrote its offset; the table holds no member for it.
    let writes = crate::scenarios::group_writes(&run);
    let made = writes
        .iter()
        .position(|w| matches!(w, Write::GroupName { name, num: Some(_) } if name == group));
    assert!(made.is_some(), "{writes:#?}");
    let offsets = |wanted: i64| {
        writes.iter().filter(
            move |w| matches!(w, Write::GroupOffset { offset: Some(o), .. } if o.offset == wanted),
        )
    };
    assert_eq!(offsets(1250).count(), 1);
    assert_eq!(offsets(1400).count(), 1);
    // With no protocol type, the offset expires by its own commit time, and then the group, which
    // has nothing, is deleted.
    let gone = writes
        .iter()
        .filter(|w| matches!(w, Write::GroupOffset { offset: None, .. }));
    assert!(gone.count() >= 1, "{writes:#?}");
    assert!(
        writes
            .iter()
            .any(|w| matches!(w, Write::GroupName { name, num: None } if name == group)),
        "the group was not deleted: {writes:#?}"
    );
}

#[test]
fn two_rebalances_that_overlap_end_in_one_generation_every_member_holds() {
    let owner = owner();
    let mut members = three().to_vec();
    members.push(member(7, 12_000));
    members.push(member(8, 15_000));
    for m in &mut members {
        // Nothing is committed before a join, so that no call waits for the table while it is held.
        settings(m).commit_every_ms = 100_000;
        settings(m).assignor = Assignor::CooperativeSticky;
    }
    // The write that makes the generation of the first rebalance is held, so that the second
    // consumer joins while the group waits for its sync.
    let plan = [
        at(12_300, Action::HoldGroups(owner)),
        at(16_500, Action::ReleaseGroups(owner)),
    ];
    let run = walk(6, &members, &[], &plan, 50_000);
    let story = story(&run);
    let written = stable_writes(&run);
    let last = written.last().expect("a write");
    let ids: Vec<String> = members
        .iter()
        .map(|m| ids(&run, m).pop().expect("an id"))
        .collect();
    assert_eq!(
        last.members.keys().cloned().collect::<BTreeSet<_>>(),
        ids.iter().cloned().collect::<BTreeSet<_>>(),
        "{story}"
    );
    let generation = last.record.generation;
    for who in &members {
        let mut held = of(&run, who).into_iter().filter(|e| {
            matches!(
                (&e.op, &e.answer),
                (
                    Op::SyncGroup { .. },
                    Answer::Synced {
                        error_code: NONE,
                        ..
                    }
                )
            )
        });
        let last_sync = held.next_back().expect("a sync");
        assert!(
            matches!(&last_sync.op, Op::SyncGroup { generation: g, .. } if *g == generation),
            "{story}"
        );
    }
    assert!(
        generation >= 3,
        "the second rebalance began while the first was waiting: {story}"
    );
}

#[test]
fn a_member_that_does_not_rejoin_within_the_rebalance_timeout_is_removed_with_one_more_rebalance() {
    let mut members = three().to_vec();
    members.push(member(7, 12_000));
    settings(&mut members[2]).hangs = vec![(10_000, 60_000)];
    let run = walk(6, &members, &[], &[], 40_000);
    let story = story(&run);
    let ids: Vec<String> = members.iter().map(|m| ids(&run, m)[0].clone()).collect();
    let written = stable_writes(&run);
    let two = generation(&written, 2).expect("generation 2");
    // It stays away; the rebalance ends at its timeout, 8 s after c4 began it, without it.
    assert_eq!(
        two.members.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([ids[0].clone(), ids[1].clone(), ids[3].clone()]),
        "{story}"
    );
    let began = of(&run, &members[3])
        .iter()
        .filter(|e| matches!(&e.op, Op::JoinGroup { member_id, .. } if !member_id.is_empty()))
        .map(|e| e.start_ms)
        .min()
        .expect("a join");
    assert!(two.commit.sent_ms >= began + 8_000, "{story}");
    assert_eq!(generations_before(&run, 36_000), [1, 2], "{story}");
}
