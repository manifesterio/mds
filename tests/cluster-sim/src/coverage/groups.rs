//! The paths of groups, read from the `groups` table's commits and the clients' calls: groups
//! that became stable or empty, members that left a generation and why, a static member replaced
//! within its generation, owners that changed under a group that went on as it was, offsets and
//! groups deleted, and the answers commits got.
use crate::history::{Answer, Event, History, Op, Write};
use mds_kafka_broker_core::group::{GroupRecord, MemberRecord};
use mds_kafka_broker_core::ids::{GroupNum, NodeId};
use std::collections::{BTreeMap, BTreeSet};

/// The code of a commit answered with `REBALANCE_IN_PROGRESS`, and `ILLEGAL_GENERATION`.
const REBALANCE_IN_PROGRESS: i16 = 27;
const ILLEGAL_GENERATION: i16 = 22;

/// What the log shows of one group so far.
#[derive(Default)]
struct Seen {
    name: String,
    /// The visible generation, and its members with their records.
    generation: i32,
    members: BTreeMap<String, MemberRecord>,
    /// The node that wrote the fence last.
    owner: Option<NodeId>,
}

pub(super) fn of(history: &History, bump: &mut impl FnMut(&'static str, u64)) {
    let mut groups: BTreeMap<GroupNum, Seen> = BTreeMap::new();
    let deleted_by_call = names_deleted_by_call(history);
    let in_a_delete_call = |ms: u64, name: &str| {
        history.events.iter().any(|e| {
            let named = match &e.op {
                Op::OffsetDelete { group, .. } => group == name,
                Op::DeleteGroups { groups } => groups.iter().any(|g| g == name),
                _ => false,
            };
            named && e.start_ms <= ms && ms <= e.end_ms
        })
    };
    for commit in &history.group_commits {
        let (mut members, gone) = members_of(&commit.writes);
        bump(
            "groups.static_member_replaced",
            replaced(&groups, &members, &gone),
        );
        for write in &commit.writes {
            match write {
                Write::Group {
                    num,
                    group: Some((name, record)),
                } => {
                    let seen = groups.entry(*num).or_default();
                    name.clone_into(&mut seen.name);
                    let next = members
                        .remove(&(*num, record.generation))
                        .unwrap_or_default();
                    let written = Written {
                        record,
                        next,
                        gone: &gone,
                        sent_ms: commit.sent_ms,
                    };
                    written.apply(history, (*num, seen), bump);
                }
                Write::GroupFence {
                    num,
                    owner: Some((node, _)),
                } => {
                    let seen = groups.entry(*num).or_default();
                    let changed = seen.owner.is_some_and(|before| before != *node);
                    bump("groups.loaded_by_second_broker", u64::from(changed));
                    if changed && kept_on(history, seen, *node, commit.sent_ms) {
                        bump("groups.owner_changed_without_rebalance", 1);
                    }
                    seen.owner = Some(*node);
                }
                Write::GroupOffset {
                    offset: Some(_), ..
                } => bump("groups.commit_written", 1),
                Write::GroupOffset {
                    num, offset: None, ..
                } => {
                    let name = groups.get(num).map_or("", |g| g.name.as_str());
                    let plain =
                        !in_a_delete_call(commit.sent_ms, name) && !deleted_by_call.contains(name);
                    bump("groups.offsets_deleted_by_retention", u64::from(plain));
                }
                Write::GroupName { name, num: None } => {
                    let by_call = deleted_by_call.contains(name.as_str());
                    bump("groups.deleted_by_retention", u64::from(!by_call));
                    bump("groups.deleted_by_call", u64::from(by_call));
                }
                _ => {}
            }
        }
    }
    let at_fence = history
        .group_aborts
        .iter()
        .filter(|a| a.failed_op == 0 && a.keys.first().is_some_and(|k| k.starts_with(b"ge/")));
    bump("groups.submit_aborted_at_fence", at_fence.count() as u64);
    commit_answers(history, bump);
}

/// How many members of a generation a commit replaced by another of the same instance: a static
/// member that restarted, with no change of generation.
fn replaced(
    groups: &BTreeMap<GroupNum, Seen>,
    members: &BTreeMap<(GroupNum, i32), BTreeMap<String, MemberRecord>>,
    gone: &BTreeSet<(GroupNum, i32, String)>,
) -> u64 {
    let mut count = 0;
    for (num, generation, id) in gone {
        let old = groups.get(num).and_then(|g| g.members.get(id));
        let instance = old.and_then(|m| m.instance_id.as_ref());
        let now = members.get(&(*num, *generation));
        let took_over =
            |other: &MemberRecord| other.id.0 != *id && other.instance_id.as_ref() == instance;
        count += u64::from(instance.is_some() && now.is_some_and(|m| m.values().any(took_over)));
    }
    count
}

/// Why `member`, a member of the generation before, is not in the generation written at
/// `written_ms`: it left, its session ended, or it stayed away from the rebalance.
fn removal(history: &History, id: &str, member: &MemberRecord, written_ms: u64) -> &'static str {
    let mut last_seen = 0;
    for event in history.events.iter().filter(|e| e.start_ms <= written_ms) {
        let mine = match &event.op {
            Op::JoinGroup { member_id, .. }
            | Op::SyncGroup { member_id, .. }
            | Op::Heartbeat { member_id, .. }
            | Op::OffsetCommit { member_id, .. } => member_id == id,
            Op::LeaveGroup { members, .. } if members.iter().any(|(m, _)| m == id) => {
                return "groups.member_left";
            }
            _ => false,
        };
        if mine {
            last_seen = last_seen.max(event.start_ms);
        }
    }
    let session = u64::try_from(member.session_ms).unwrap_or(0);
    if written_ms.saturating_sub(last_seen) >= session * 4 / 5 {
        "groups.member_removed_by_session"
    } else {
        "groups.member_removed_at_rebalance_timeout"
    }
}

/// Whether the group went on at the generation it had when `node` took it over: a member
/// heartbeated `node` with that generation and was answered.
fn kept_on(history: &History, seen: &Seen, node: NodeId, taken_ms: u64) -> bool {
    history.events.iter().any(|e| {
        let Op::Heartbeat {
            group, generation, ..
        } = &e.op
        else {
            return false;
        };
        *group == seen.name
            && *generation == seen.generation
            && e.broker == node
            && e.start_ms >= taken_ms
            && matches!(e.answer, Answer::Beat { error_code: 0 })
    })
}

/// The names of the groups a `DeleteGroups` call answered as deleted.
fn names_deleted_by_call(history: &History) -> BTreeSet<&str> {
    let mut names = BTreeSet::new();
    for event in &history.events {
        if let (Op::DeleteGroups { groups }, Answer::GroupCodes { codes, .. }) =
            (&event.op, &event.answer)
        {
            let deleted = groups.iter().zip(codes).filter(|(_, code)| **code == 0);
            names.extend(deleted.map(|(name, _)| name.as_str()));
        }
    }
    names
}

/// The offset commits answered with a code that tells a member of the generation it is in.
fn commit_answers(history: &History, bump: &mut impl FnMut(&'static str, u64)) {
    let answers = history.events.iter().filter_map(|e: &Event| {
        let (Op::OffsetCommit { .. }, Answer::GroupCodes { codes, .. }) = (&e.op, &e.answer) else {
            return None;
        };
        Some(codes)
    });
    for codes in answers {
        let has = |wanted: i16| u64::from(codes.contains(&wanted));
        bump(
            "groups.commit_rebalance_in_progress",
            has(REBALANCE_IN_PROGRESS),
        );
        bump("groups.commit_illegal_generation", has(ILLEGAL_GENERATION));
    }
}

/// The members a commit wrote, by group and generation, and those it deleted.
type Members = BTreeMap<(GroupNum, i32), BTreeMap<String, MemberRecord>>;

fn members_of(writes: &[Write]) -> (Members, BTreeSet<(GroupNum, i32, String)>) {
    let mut members: Members = BTreeMap::new();
    let mut gone = BTreeSet::new();
    for write in writes {
        match write {
            Write::GroupMember {
                num,
                generation,
                id,
                member: Some(member),
            } => {
                let of_generation = members.entry((*num, *generation)).or_default();
                of_generation.insert(id.0.clone(), member.clone());
            }
            Write::GroupMember {
                num,
                generation,
                id,
                member: None,
            } => {
                gone.insert((*num, *generation, id.0.clone()));
            }
            _ => {}
        }
    }
    (members, gone)
}

/// A group record a commit wrote, with the members of its generation that the commit wrote.
struct Written<'a> {
    record: &'a GroupRecord,
    next: BTreeMap<String, MemberRecord>,
    gone: &'a BTreeSet<(GroupNum, i32, String)>,
    sent_ms: u64,
}

impl Written<'_> {
    /// Counts what the record shows, and makes it what `seen` holds of the group.
    fn apply(
        self,
        history: &History,
        (num, seen): (GroupNum, &mut Seen),
        bump: &mut impl FnMut(&'static str, u64),
    ) {
        let (record, next) = (self.record, self.next);
        if record.stable {
            bump("groups.reached_stable", 1);
            bump("groups.rebalance_completed", u64::from(next.len() >= 2));
        } else if record.generation > 0 {
            bump("groups.turned_empty", 1);
        }
        if record.stable && record.generation == seen.generation {
            seen.members.extend(next);
            let at = |(n, g, _): &&(GroupNum, i32, String)| *n == num && *g == record.generation;
            for (_, _, id) in self.gone.iter().filter(at) {
                seen.members.remove(id);
            }
        } else if record.generation > seen.generation || !record.stable {
            for (id, old) in &seen.members {
                if !next.contains_key(id) {
                    bump(removal(history, id, old, self.sent_ms), 1);
                }
            }
            seen.generation = record.generation;
            seen.members = next;
        }
    }
}
