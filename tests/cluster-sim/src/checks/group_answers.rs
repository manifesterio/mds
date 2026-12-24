//! What the group's owner told its members, read against each other and against what the `groups`
//! table stored: which commits it accepted, who it named leader, the assignments it gave, how long
//! it kept members, and how long it kept requests waiting.
use super::groups::{
    FENCED_INSTANCE_ID, GROUP_SETTLE_MS, Groups, Joined, Lives, NONE, REBALANCE_IN_PROGRESS,
    UNKNOWN_MEMBER_ID, joins, member_of, names, timeouts,
};
use crate::history::{Answer, Event, History, Op, Violation, Write};
use mds_kafka_broker_core::ids::{GroupNum, RunId};
use std::collections::{BTreeMap, BTreeSet};

const COMMITS: &str = "commits_land_only_where_allowed";
const REPLACED: &str = "replaced_static_ids_are_fenced";
const LEADER: &str = "one_leader_per_generation";
const ASSIGNMENTS: &str = "assignments_are_the_stored_ones";
const MEMBER_SETS: &str = "one_member_set_per_generation";
const SESSIONS: &str = "sessions_are_kept";
const SILENT: &str = "silent_members_are_not_stored";
const PARKED: &str = "parked_requests_are_answered";
const PHASES: &str = "join_phases_end_as_timers_say";
const SYNCS: &str = "leaders_sync_after_the_heal";

/// A member's key in a generation of a group: the group's name, the generation and the member id.
type Written<'a> = (&'a str, i32, &'a str);

/// Who was given each generation of a group by a run in one life of the group.
type Given<'a> = BTreeMap<(&'a str, RunId, usize, i32), Vec<(BTreeSet<&'a str>, &'a Event)>>;

const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const REQUEST_TIMED_OUT: i16 = 7;

/// Whether the owner answered the call as unknown to it.
fn unknown_member(answer: &Answer) -> bool {
    match answer {
        Answer::Beat { error_code }
        | Answer::Synced { error_code, .. }
        | Answer::Joined { error_code, .. } => *error_code == UNKNOWN_MEMBER_ID,
        Answer::GroupCodes { codes, .. } => codes.contains(&UNKNOWN_MEMBER_ID),
        _ => false,
    }
}

/// The group, member and answer of a call that an owner took to be from a member.
fn from_member(event: &Event) -> Option<(&str, &str)> {
    let group = super::groups::group_of(&event.op)?;
    Some((group, member_of(&event.op)?))
}

/// An offset commit is accepted only where the group's owner may accept it: at a generation a
/// member was answered, and not at an older one after a newer was answered by the same run in the
/// same life of the group; not between the join answers of a generation and the first assignment
/// sent by its leader; and at generation -1 with no member id only when no member is there.
///
/// Reads each `OffsetCommit` answered with an accepted partition, with the `JoinGroup`, `SyncGroup` and
/// Heartbeat answers of the group. It cannot see the owner's state, so it judges the window of
/// the sync only while no other request that could end it was sent, and for members only when the
/// same member was answered both before and after the commit by the same run.
pub fn commits_land_only_where_allowed(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let (joins, lives) = (joins(history), Lives::of(history));
    for event in &history.events {
        let (
            Op::OffsetCommit {
                group,
                member_id,
                generation,
                ..
            },
            Answer::GroupCodes { codes, .. },
        ) = (&event.op, &event.answer)
        else {
            continue;
        };
        if !codes.contains(&NONE) {
            continue;
        }
        let at = format!(
            "the commit of member {member_id:?} at generation {generation} to group {group}, \
             sent at {} ms and accepted",
            event.start_ms
        );
        if *generation >= 0 {
            let given = joins.iter().any(|j| {
                j.group == group
                    && j.member == member_id
                    && j.generation == *generation
                    && j.event.start_ms <= event.end_ms
            });
            if !given {
                found.push(Violation::new(
                    COMMITS,
                    format!("{at}: no member was ever answered that generation by that id"),
                ));
            }
            let life = |at_ms: u64| event.run.map(|run| lives.at(group, run, at_ms));
            let newer = joins.iter().find(|j| {
                j.group == group
                    && event.run.is_some()
                    && j.event.run == event.run
                    && j.generation > *generation
                    && j.event.end_ms <= event.start_ms
                    && life(j.event.end_ms) == life(event.end_ms)
            });
            if let Some(newer) = newer {
                found.push(Violation::new(
                    COMMITS,
                    format!(
                        "{at}: the same run had already answered generation {}",
                        newer.generation
                    ),
                ));
            }
            if let Some(why) = before_the_first_sync(history, &joins, event, group, *generation) {
                found.push(Violation::new(COMMITS, format!("{at}: {why}")));
            }
        } else if member_id.is_empty()
            && let Some(member) = member_around(history, event, group)
        {
            found.push(Violation::new(
                COMMITS,
                format!("{at}: member {member} was answered by the same run before and after it"),
            ));
        }
    }
    found
}

/// Why a commit accepted at `generation` fell where the owner was still waiting for the leader's
/// assignments, if it did.
fn before_the_first_sync(
    history: &History,
    joins: &[Joined<'_>],
    commit: &Event,
    group: &str,
    generation: i32,
) -> Option<String> {
    let batch: Vec<&Joined<'_>> = joins
        .iter()
        .filter(|j| j.group == group && j.generation == generation && j.event.run == commit.run)
        .collect();
    let first_end = batch.iter().map(|j| j.event.end_ms).min()?;
    let first_start = batch.iter().map(|j| j.event.start_ms).min()?;
    let session = batch.iter().map(|j| j.session_ms).min()?;
    let syncs = history.events.iter().filter_map(|e| match &e.op {
        Op::SyncGroup {
            group: g,
            generation: gen_sent,
            assignments,
            ..
        } if g == group && *gen_sent == generation && !assignments.is_empty() => Some(e.start_ms),
        _ => None,
    });
    let leader_sync = syncs.min()?;
    let within = commit.start_ms >= first_end
        && commit.end_ms < leader_sync
        && commit.end_ms < first_start + u64::try_from(session).unwrap_or(0);
    let disturbed = history.events.iter().any(|e| {
        matches!(&e.op, Op::JoinGroup { group: g, .. } | Op::LeaveGroup { group: g, .. } if g == group)
            && e.start_ms >= first_start
            && e.start_ms <= commit.end_ms
            && !batch.iter().any(|j| std::ptr::eq(j.event, e))
    });
    (within && !disturbed).then(|| {
        format!(
            "it came after the generation was answered at {first_end} ms and before its leader \
             sent the assignments at {leader_sync} ms"
        )
    })
}

/// A member of the group that the same run answered before and after `commit`, which a commit
/// with no generation could not have been accepted beside.
fn member_around<'a>(history: &'a History, commit: &Event, group: &str) -> Option<&'a str> {
    let mut seen: BTreeMap<(&str, Option<RunId>), (bool, bool)> = BTreeMap::new();
    for e in &history.events {
        let Some((g, m)) = from_member(e) else {
            continue;
        };
        if g != group
            || e.run != commit.run
            || !matches!(
                e.answer,
                Answer::Beat { error_code: NONE }
                    | Answer::Synced {
                        error_code: NONE,
                        ..
                    }
            )
        {
            continue;
        }
        let entry = seen.entry((m, e.run)).or_default();
        entry.0 |= e.end_ms <= commit.start_ms;
        entry.1 |= e.start_ms >= commit.end_ms;
    }
    let left = |m: &str| {
        history.events.iter().any(|e| {
            matches!(&e.op, Op::LeaveGroup { group: g, members } if g == group && members.iter().any(|(id, _)| id == m))
        })
    };
    seen.into_iter()
        .find(|((m, _), (before, after))| *before && *after && !left(m))
        .map(|((m, _), _)| m)
}

/// A member id that a static member's restart replaced is not answered as a member again by the
/// run that gave its place to the new id.
///
/// Reads each `JoinGroup` that a static member sent with no member id and that was answered with an
/// id, and every Heartbeat, `SyncGroup` and `OffsetCommit` of an older id of the same instance that the
/// same run answered after it. They may not be answered without an error. It cannot see which of
/// the ids the owner meant.
pub fn replaced_static_ids_are_fenced(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let joins = joins(history);
    let mut ids: BTreeMap<(&str, &str), Vec<&str>> = BTreeMap::new();
    for j in &joins {
        let Some(instance) = j.instance else { continue };
        let known = ids.entry((j.group, instance)).or_default();
        if j.sent_member.is_empty() && j.event.run.is_some() {
            for old in known.iter().filter(|old| **old != j.member) {
                found.extend(accepted_after(history, j, old));
            }
        }
        if !known.contains(&j.member) {
            known.push(j.member);
        }
    }
    found
}

fn accepted_after(history: &History, join: &Joined<'_>, old: &str) -> Vec<Violation> {
    let mut found = Vec::new();
    for e in &history.events {
        let accepted = match &e.answer {
            Answer::Beat { error_code } | Answer::Synced { error_code, .. } => *error_code == NONE,
            Answer::GroupCodes { codes, .. } => codes.contains(&NONE),
            _ => false,
        };
        let from_old = from_member(e).is_some_and(|(g, m)| g == join.group && m == old);
        if accepted && from_old && e.run == join.event.run && e.start_ms >= join.event.end_ms {
            found.push(Violation::new(
                REPLACED,
                format!(
                    "member {old} of instance {} in group {} was answered without an error at {} \
                     ms by the run that had given its place to {} at {} ms; it should be told \
                     {FENCED_INSTANCE_ID}",
                    join.instance.unwrap_or(""),
                    join.group,
                    e.start_ms,
                    join.member,
                    join.event.end_ms
                ),
            ));
        }
    }
    found
}

/// The key of a member that stays the same when a static member is replaced: its instance id, or
/// its member id.
fn identity<'a>(id: &'a str, instance: Option<&'a String>) -> &'a str {
    instance.map_or(id, String::as_str)
}

/// Within one life of a group in a run, from one write of its fence by that run to the next, a
/// generation names one leader, which is a member of it.
///
/// Reads every `JoinGroup` answer of a group with a generation, by the run that gave it. A leader
/// that a static member's replacement changes is not judged. A run that lost the group and loaded
/// it again may give a spent generation again, with another leader. It cannot see an answer that
/// was lost.
pub fn one_leader_per_generation(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let lives = Lives::of(history);
    let mut by: BTreeMap<(&str, RunId, usize, i32), Vec<Joined<'_>>> = BTreeMap::new();
    for j in joins(history) {
        if let Some(run) = j.event.run {
            let life = lives.at(j.group, run, j.event.end_ms);
            by.entry((j.group, run, life, j.generation))
                .or_default()
                .push(j);
        }
    }
    for ((group, run, _, generation), answers) in &by {
        let at = format!("group {group}, generation {generation}, run {}", run.0);
        let leaders: BTreeSet<&str> = answers.iter().map(|j| j.leader).collect();
        let replaced = answers
            .iter()
            .any(|j| j.instance.is_some() && j.sent_member.is_empty());
        if leaders.len() > 1 && !replaced {
            found.push(Violation::new(
                LEADER,
                format!(
                    "{at}: the join answers named {} leaders: {leaders:?}",
                    leaders.len()
                ),
            ));
        }
        for j in answers.iter().filter(|j| j.member == j.leader) {
            if !j.members.is_empty() && !j.members.iter().any(|(id, _)| id == j.leader) {
                found.push(Violation::new(
                    LEADER,
                    format!(
                        "{at}: the leader {} is not among the members it was given",
                        j.leader
                    ),
                ));
            }
        }
    }
    found
}

/// The assignment a member was answered for a generation is the assignment stored for it.
///
/// Reads each `SyncGroup` answered without an error and the member keys the table held for that
/// group, generation and member by the time the answer ended. It cannot see an assignment that
/// no key holds because the write was refused, which is also a violation.
pub fn assignments_are_the_stored_ones(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let names = names(history);
    let mut stored: BTreeMap<Written<'_>, Vec<(u64, &[u8])>> = BTreeMap::new();
    for commit in &history.group_commits {
        for write in &commit.writes {
            if let Write::GroupMember {
                num,
                generation,
                id,
                member: Some(member),
            } = write
                && let Some(name) = names.get(num)
            {
                stored
                    .entry((name, *generation, id.0.as_str()))
                    .or_default()
                    .push((commit.sent_ms, member.assignment.as_ref()));
            }
        }
    }
    for event in &history.events {
        let (
            Op::SyncGroup {
                group,
                member_id,
                generation,
                ..
            },
            Answer::Synced {
                error_code: NONE,
                assignment,
            },
        ) = (&event.op, &event.answer)
        else {
            continue;
        };
        let writes = stored.get(&(group.as_str(), *generation, member_id.as_str()));
        let before = writes
            .into_iter()
            .flatten()
            .filter(|(at, _)| *at <= event.end_ms);
        let mut before = before.peekable();
        if before.peek().is_none() {
            found.push(Violation::new(
                ASSIGNMENTS,
                format!(
                    "member {member_id} of group {group} was given an assignment for generation \
                     {generation} at {} ms, and no key of that generation and member had been \
                     written",
                    event.end_ms
                ),
            ));
        } else if !before.any(|(_, bytes)| *bytes == assignment.as_slice()) {
            found.push(Violation::new(
                ASSIGNMENTS,
                format!(
                    "member {member_id} of group {group} was given {} bytes for generation \
                     {generation} at {} ms, which differ from the assignment stored for it",
                    assignment.len(),
                    event.end_ms
                ),
            ));
        }
    }
    found
}

/// Within one life of a group in a run, from one write of its fence by that run to the next, every
/// list of members given for a generation names the same members.
///
/// Reads the member lists that leaders were given in their `JoinGroup` answers. Members are known by
/// their instance id when they have one, so that a replaced static member does not count as
/// another. A generation spent by one owner may be given again by the next, which has another run
/// and is not judged.
pub fn one_member_set_per_generation(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let lives = Lives::of(history);
    let mut sets: Given<'_> = BTreeMap::new();
    for j in joins(history) {
        let Some(run) = j.event.run else { continue };
        if j.members.is_empty() {
            continue;
        }
        let life = lives.at(j.group, run, j.event.end_ms);
        let set = j
            .members
            .iter()
            .map(|(id, i)| identity(id, i.as_ref()))
            .collect();
        sets.entry((j.group, run, life, j.generation))
            .or_default()
            .push((set, j.event));
    }
    for ((group, run, _, generation), lists) in sets {
        let (first, event) = &lists[0];
        if let Some((other, later)) = lists.iter().find(|(s, _)| s != first) {
            found.push(Violation::new(
                MEMBER_SETS,
                format!(
                    "run {} gave generation {generation} of group {group} to {first:?} at {} ms \
                     and to {other:?} at {} ms",
                    run.0, event.end_ms, later.end_ms
                ),
            ));
        }
    }
    found
}

/// A member whose requests keep being answered within its session is not told it is unknown, and
/// after the owner changed no member is dropped before the new owner has had it for a session.
///
/// Reads each answer `UNKNOWN_MEMBER_ID` to a member. If the same run had answered the member by a
/// heartbeat or a sync, after it had synced its generation, at a time such that neither its
/// session nor the shortest rebalance timeout had gone by, and the member had not left and no
/// fence of the group was written between, the answer is wrong. A member that has not synced may
/// be removed when the sync timer of its generation ends, however lately it was heard from. If a
/// run answered it before its session had gone by since the run's own fence write, and the member
/// was in the generation that write found stored, it is wrong too. It cannot see why an owner
/// removed a member, so a member that missed a rebalance for longer than its rebalance timeout is
/// not judged, and neither is one the owner may have lost with its memory.
pub fn sessions_are_kept(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let joins = joins(history);
    let (names, fences) = (names(history), fence_writes(history));
    let stored = loaded_members(history);
    for event in history.events.iter().filter(|e| unknown_member(&e.answer)) {
        let (Some((group, member)), Some(run)) = (from_member(event), event.run) else {
            continue;
        };
        let Some((session, rebalance)) = timeouts(&joins, group, member) else {
            continue;
        };
        let bound = u64::try_from(session.min(rebalance)).unwrap_or(0);
        let left = history.events.iter().any(|e| {
            e.start_ms <= event.end_ms
                && matches!(&e.op, Op::LeaveGroup { group: g, members }
                    if g == group && members.iter().any(|(id, _)| id == member))
        });
        let synced_at: Vec<(i32, u64)> = history
            .events
            .iter()
            .filter(|e| e.run == Some(run) && from_member(e) == Some((group, member)))
            .filter_map(|e| match (&e.op, &e.answer) {
                (
                    Op::SyncGroup { generation, .. },
                    Answer::Synced {
                        error_code: NONE, ..
                    },
                ) => Some((*generation, e.end_ms)),
                _ => None,
            })
            .collect();
        // A member that has not synced its generation may be removed when the sync timer of the
        // generation ends, however lately it was heard from, so only calls that follow a sync count. A
        // commit is taken while the group rebalances, so it does not tell the state of the group.
        let last_good = history
            .events
            .iter()
            .filter(|e| e.run == Some(run) && e.end_ms <= event.start_ms)
            .filter(|e| from_member(e) == Some((group, member)))
            .filter(|e| {
                let (generation, ok) = match (&e.op, &e.answer) {
                    (Op::Heartbeat { generation, .. }, Answer::Beat { error_code: NONE })
                    | (
                        Op::SyncGroup { generation, .. },
                        Answer::Synced {
                            error_code: NONE, ..
                        },
                    ) => (*generation, true),
                    _ => (0, false),
                };
                ok && synced_at
                    .iter()
                    .any(|(g, at)| *g == generation && *at <= e.end_ms)
            })
            .map(|e| e.start_ms)
            .max();
        let fenced_between = |from: u64| {
            fences.iter().any(|(num, at)| {
                names.get(num).is_some_and(|n| n == group) && *at >= from && *at <= event.end_ms
            })
        };
        if let Some(good) = last_good
            && !left
            && !fenced_between(good)
            && event.end_ms < good + bound
        {
            found.push(Violation::new(
                SESSIONS,
                format!(
                    "member {member} of group {group} was answered at {good} ms and told it was \
                     unknown by {} ms, within its session of {session} ms and its rebalance \
                     timeout of {rebalance} ms",
                    event.end_ms
                ),
            ));
        }
        let load = stored
            .iter()
            .filter(|l| l.group == group && l.run == run && l.at <= event.end_ms)
            .max_by_key(|l| l.at);
        if let Some(load) = load
            && load.members.contains(member)
            && event.end_ms < load.at + bound
        {
            found.push(Violation::new(
                SESSIONS,
                format!(
                    "member {member} of group {group} was stored when run {} took the group at \
                     {} ms, and was told it was unknown by {} ms, within {session} ms",
                    run.0, load.at, event.end_ms
                ),
            ));
        }
    }
    found
}

/// When each group's fence was written, by group number.
fn fence_writes(history: &History) -> Vec<(GroupNum, u64)> {
    let commits = history.group_commits.iter();
    commits
        .flat_map(|c| {
            c.writes.iter().filter_map(move |w| match w {
                Write::GroupFence { num, .. } => Some((*num, c.sent_ms)),
                _ => None,
            })
        })
        .collect()
}

/// A group as a run found it when it wrote the fence: the stable members stored by then.
struct Loaded {
    group: String,
    run: RunId,
    at: u64,
    members: BTreeSet<String>,
}

fn loaded_members(history: &History) -> Vec<Loaded> {
    let mut loads = Vec::new();
    let mut groups = Groups::default();
    for (i, commit) in history.group_commits.iter().enumerate() {
        groups.apply(i, commit);
        for write in &commit.writes {
            let Write::GroupFence {
                num,
                owner: Some((_, run)),
            } = write
            else {
                continue;
            };
            let Some(stored) = groups.by_num.get(num) else {
                continue;
            };
            let members = match &stored.record {
                Some(record) if record.stable => stored
                    .members_of(record.generation)
                    .map(|m| m.id.0.clone())
                    .collect(),
                _ => BTreeSet::new(),
            };
            loads.push(Loaded {
                group: stored.name.clone(),
                run: *run,
                at: commit.sent_ms,
                members,
            });
        }
    }
    loads
}

/// A dynamic member that stayed silent for longer than its session is not stored in a generation
/// that was written after.
///
/// Reads each record that raises a generation and the calls of each dynamic member stored in it:
/// one that has sent nothing, with the time its session and the time of a write added, before the
/// record was sent, is wrong. A static member that missed the rebalance is kept by design. It
/// cannot see a renewal of the session that no recorded call shows.
pub fn silent_members_are_not_stored(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let write_ms = history.group_config.write_timeout_ms;
    let mut last: BTreeMap<(&str, &str), u64> = BTreeMap::new();
    for e in &history.events {
        let Some((group, member)) = from_member(e) else {
            continue;
        };
        let end = last.entry((group, member)).or_default();
        *end = (*end).max(e.end_ms);
        if let Answer::Joined { member_id, .. } = &e.answer {
            let end = last.entry((group, member_id)).or_default();
            *end = (*end).max(e.end_ms);
        }
    }
    let mut groups = Groups::default();
    for (i, commit) in history.group_commits.iter().enumerate() {
        let before: BTreeMap<GroupNum, i32> = groups
            .by_num
            .iter()
            .filter_map(|(num, g)| Some((*num, g.record.as_ref()?.generation)))
            .collect();
        groups.apply(i, commit);
        for write in &commit.writes {
            let Write::Group {
                num,
                group: Some((name, record)),
            } = write
            else {
                continue;
            };
            if !record.stable || before.get(num).is_some_and(|g| record.generation <= *g) {
                continue;
            }
            let Some(stored) = groups.by_num.get(num) else {
                continue;
            };
            for member in stored
                .members_of(record.generation)
                .filter(|m| m.instance_id.is_none())
            {
                let session = u64::try_from(member.session_ms).unwrap_or(0);
                let heard = last.get(&(name.as_str(), member.id.0.as_str())).copied();
                if heard.is_none_or(|end| end + session + write_ms < commit.sent_ms) {
                    found.push(Violation::new(
                        SILENT,
                        format!(
                            "member {} was stored in generation {} of group {name} at {} ms, and \
                             the last call it sent ended at {heard:?} ms, more than its session of \
                             {session} ms before",
                            member.id.0, record.generation, commit.sent_ms
                        ),
                    ));
                }
            }
        }
    }
    found
}

/// Once the heal has settled, no `JoinGroup` or `SyncGroup` stays unanswered until the client gives up
/// on it, unless its connection was lost.
///
/// Reads the `JoinGroup` and `SyncGroup` calls sent after the heal and the settling time, and judges
/// those that ended with the client's own timeout. A call that was cut by a lost connection is not
/// judged, and neither is a call still waiting when the run ended. It cannot see why the owner
/// kept the call.
pub fn parked_requests_are_answered(history: &History) -> Vec<Violation> {
    let Some(settled) = history.healed_ms.map(|at| at + GROUP_SETTLE_MS) else {
        return Vec::new();
    };
    history
        .events
        .iter()
        .filter(|e| matches!(e.op, Op::JoinGroup { .. } | Op::SyncGroup { .. }))
        .filter(|e| e.start_ms >= settled)
        .filter(|e| matches!(&e.answer, Answer::None(why) if why == "timed out"))
        .map(|e| {
            Violation::new(
                PARKED,
                format!(
                    "client {} sent {:?} to node {} at {} ms, after the heal settled at {settled} \
                     ms, and it was never answered by {} ms",
                    e.client, e.op, e.broker.0, e.start_ms, e.end_ms
                ),
            )
        })
        .collect()
}

/// A join phase ends only as the timers say: a group that nothing has been stored for is not
/// answered before the initial delay has passed since its first join, and a later phase is not
/// answered before the rebalance timeout when a member that was alive had not rejoined.
///
/// Reads the `JoinGroup` answers of each run and group, in batches by generation, and the settings of
/// the run. A member counts as alive when a Heartbeat that the run answered with a rebalance in
/// progress, sent after the batch before it, still had its session by the time the batch was
/// answered. It cannot see when a phase began, so a delay is measured from the first join the run
/// was sent, and a timeout from the first join of the batch before.
pub fn join_phases_end_as_timers_say(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let joins = joins(history);
    let mut batches: BTreeMap<(&str, RunId), BTreeMap<i32, Vec<&Joined<'_>>>> = BTreeMap::new();
    for j in &joins {
        if let Some(run) = j.event.run {
            batches
                .entry((j.group, run))
                .or_default()
                .entry(j.generation)
                .or_default()
                .push(j);
        }
    }
    let written = written_groups(history);
    for ((group, run), generations) in &batches {
        let Some((first, batch)) = generations.iter().next() else {
            continue;
        };
        let first_end = batch.iter().map(|j| j.event.end_ms).min().unwrap_or(0);
        let delay = history.group_config.initial_rebalance_delay_ms;
        let unwritten = written.get(group).is_none_or(|at| *at > first_end);
        let from = first_join_at(history, group, *run);
        if let Some(from) = from.filter(|_| unwritten)
            && first_end < from + delay
        {
            found.push(Violation::new(
                PHASES,
                format!(
                    "group {group} was answered generation {first} by run {} at {first_end} ms, \
                     {} ms after its first join at {from} ms, with an initial delay of {delay} ms",
                    run.0,
                    first_end - from
                ),
            ));
        }
        let mut sorted = generations.iter();
        let mut before = sorted.next();
        for (generation, batch) in sorted {
            if let Some((_, prev)) = before {
                found.extend(early_phase(
                    history,
                    group,
                    *run,
                    (prev, batch),
                    *generation,
                ));
            }
            before = Some((generation, batch));
        }
    }
    found
}

/// When a group's first record was written, by name; its generations before then are not stored.
fn written_groups(history: &History) -> BTreeMap<&str, u64> {
    let mut written = BTreeMap::new();
    for commit in &history.group_commits {
        for write in &commit.writes {
            if let Write::Group {
                group: Some((name, _)),
                ..
            } = write
            {
                written.entry(name.as_str()).or_insert(commit.sent_ms);
            }
        }
    }
    written
}

/// The first time a `JoinGroup` of the group was sent to the node of `run` after the run was
/// registered.
fn first_join_at(history: &History, group: &str, run: RunId) -> Option<u64> {
    let node = history.runs.iter().find(|r| r.run == run)?.node;
    let born = history
        .commits
        .iter()
        .find(|c| {
            c.writes
                .iter()
                .any(|w| matches!(w, Write::Run { run: r, .. } if *r == run))
        })?
        .sent_ms;
    history
        .events
        .iter()
        .filter(|e| e.broker == node && e.start_ms >= born)
        .filter(|e| matches!(&e.op, Op::JoinGroup { group: g, .. } if g == group))
        .map(|e| e.start_ms)
        .min()
}

/// A phase that ended before the rebalance timeout of a member that was alive and had not rejoined.
fn early_phase(
    history: &History,
    group: &str,
    run: RunId,
    (before, batch): (&[&Joined<'_>], &[&Joined<'_>]),
    generation: i32,
) -> Vec<Violation> {
    let mut found = Vec::new();
    let from = before.iter().map(|j| j.event.start_ms).min().unwrap_or(0);
    let answered = batch.iter().map(|j| j.event.end_ms).min().unwrap_or(0);
    let started = batch.iter().map(|j| j.event.start_ms).min().unwrap_or(0);
    let rejoined: BTreeSet<&str> = batch.iter().map(|j| j.member).collect();
    for old in before.iter().filter(|j| j.instance.is_none()) {
        if rejoined.contains(old.member) {
            continue;
        }
        let session = u64::try_from(old.session_ms).unwrap_or(0);
        let rebalance = u64::try_from(old.rebalance_ms).unwrap_or(0);
        let alive = history.events.iter().any(|e| {
            e.run == Some(run)
                && matches!(e.answer, Answer::Beat { error_code: REBALANCE_IN_PROGRESS })
                && matches!(&e.op, Op::Heartbeat { group: g, member_id, .. } if g == group && member_id == old.member)
                && e.start_ms >= from
                && e.end_ms <= started
                && e.start_ms + session >= answered
        });
        let left = history.events.iter().any(|e| {
            e.start_ms <= answered
                && matches!(&e.op, Op::LeaveGroup { group: g, members }
                    if g == group && members.iter().any(|(id, _)| id == old.member))
        });
        if alive && !left && answered < from + rebalance {
            found.push(Violation::new(
                PHASES,
                format!(
                    "group {group} was answered generation {generation} by run {} at {answered} \
                     ms, before the rebalance timeout of {rebalance} ms of member {}, which was \
                     alive and had not rejoined",
                    run.0, old.member
                ),
            ));
        }
    }
    found
}

/// After the heal has settled, a leader's `SyncGroup` is not answered that the write failed or timed
/// out.
///
/// Reads each `SyncGroup` that names assignments, sent after the heal and the settling time, and
/// judges one answered with a rebalance in progress or an unavailable owner only after it had waited
/// the write timeout of the run's settings, which no other cause of those answers takes. It cannot
/// see why the write did not land.
pub fn leaders_sync_after_the_heal(history: &History) -> Vec<Violation> {
    let Some(settled) = history.healed_ms.map(|at| at + GROUP_SETTLE_MS) else {
        return Vec::new();
    };
    let wait = history.group_config.write_timeout_ms;
    let mut found = Vec::new();
    for e in &history.events {
        let (
            Op::SyncGroup {
                assignments, group, ..
            },
            Answer::Synced { error_code, .. },
        ) = (&e.op, &e.answer)
        else {
            continue;
        };
        let failed = matches!(
            *error_code,
            REBALANCE_IN_PROGRESS | COORDINATOR_NOT_AVAILABLE | REQUEST_TIMED_OUT
        );
        if !assignments.is_empty()
            && e.start_ms >= settled
            && failed
            && e.end_ms.saturating_sub(e.start_ms) >= wait
        {
            found.push(Violation::new(
                SYNCS,
                format!(
                    "the leader of group {group} sent its assignments at {} ms, after the heal \
                     settled at {settled} ms, and waited {} ms for the answer {error_code}",
                    e.start_ms,
                    e.end_ms - e.start_ms
                ),
            ));
        }
    }
    found
}
