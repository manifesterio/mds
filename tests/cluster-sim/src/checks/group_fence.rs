//! Who writes to the `groups` table and why: every write of a group's record or members comes from
//! the run whose fence is the newest, every offset write likewise, an abort at the fence happens
//! only when the fence changed, and every record is asked for by a request.
use super::groups::{Groups, names, num_of, topic_names};
use crate::history::{Commit, History, Op, Violation, Write};
use mds_kafka_broker_core::group::GroupRecord;
use mds_kafka_broker_core::ids::{GroupNum, NodeId, RunId, TopicPartition};
use std::collections::BTreeMap;

/// Each write of a group's fence, in the order of the log: its commit, and the run it names, or
/// none for a delete.
type FenceWrites<'a> = Vec<(&'a Commit, Option<(NodeId, RunId)>)>;

const RECORDS: &str = "replaced_owners_write_no_records";
const OFFSETS: &str = "replaced_owners_write_no_offsets";
const ABORTS: &str = "aborts_at_the_fence_are_justified";
const ASKED: &str = "groups_are_written_only_when_asked";

/// Whether `sender` is the run that holds the fence.
fn holds(sender: crate::history::Sender, fence: (NodeId, RunId)) -> bool {
    sender.node == fence.0 && sender.run.is_none_or(|run| run == fence.1)
}

/// Judges every commit whose writes `kind` picks out: the broker run that sent it holds the fence
/// of each group it writes to, as the fence stands after the commit. A commit that only deletes
/// keys of a group whose fence is gone is the clearing of a deleted group.
fn fenced_writes(
    history: &History,
    invariant: &'static str,
    kind: impl Fn(&Write) -> bool,
) -> Vec<Violation> {
    let mut found = Vec::new();
    let mut groups = Groups::default();
    for (i, commit) in history.group_commits.iter().enumerate() {
        groups.apply(i, commit);
        let Some(sender) = commit.sender else {
            continue;
        };
        let mut judged: BTreeMap<GroupNum, bool> = BTreeMap::new();
        for write in commit.writes.iter().filter(|w| kind(w)) {
            let Some(num) = num_of(write) else { continue };
            let removes = match write {
                Write::Group { group, .. } => group.is_none(),
                Write::GroupMember { member, .. } => member.is_none(),
                Write::GroupOffset { offset, .. } => offset.is_none(),
                _ => false,
            };
            let fence = groups.by_num.get(&num).and_then(|g| g.fence);
            let fine = match fence {
                Some(fence) => holds(sender, fence),
                None => removes,
            };
            let entry = judged.entry(num).or_insert(true);
            *entry &= fine;
        }
        for (num, fine) in judged {
            if fine {
                continue;
            }
            let name = groups.by_num.get(&num).map_or("", |g| g.name.as_str());
            let fence = groups.by_num.get(&num).and_then(|g| g.fence);
            found.push(Violation::new(
                invariant,
                format!(
                    "a Submit of node {} run {:?} sent at {} ms and committed at log position {} \
                     wrote to group {name} ({}), whose fence was {}",
                    sender.node.0,
                    sender.run.map(|r| r.0),
                    commit.sent_ms,
                    commit.pos,
                    num.0,
                    fence.map_or("gone".to_owned(), |(node, run)| format!(
                        "node {} run {}",
                        node.0, run.0
                    ))
                ),
            ));
        }
    }
    found
}

/// No record or member key of a group is written by a broker run other than the one whose fence is
/// the newest in the log.
///
/// Replays the fences of `ge/` and compares each commit that writes a group's record or member keys
/// with the run that sent it, which the proxy notes. A write that only deletes keys of a group
/// whose fence is gone is the clearing of a deleted group and is allowed. It cannot see a write
/// that the table refused, which is what the check of the fence does.
pub fn replaced_owners_write_no_records(history: &History) -> Vec<Violation> {
    fenced_writes(history, RECORDS, |w| {
        matches!(w, Write::Group { .. } | Write::GroupMember { .. })
    })
}

/// No offset of a group is written or deleted by a broker run other than the one whose fence is the
/// newest in the log, except by the job that clears a deleted group.
///
/// The same reading as for the records, of the `go/` keys, with the same limit: it cannot see a
/// write the table refused.
pub fn replaced_owners_write_no_offsets(history: &History) -> Vec<Violation> {
    fenced_writes(history, OFFSETS, |w| matches!(w, Write::GroupOffset { .. }))
}

/// A Submit is answered aborted at its first operation, the check of the fence, only when
/// another write of the fence follows the sender's own.
///
/// Reads each Submit of the `groups` table that was answered aborted at its first operation, which
/// checks or deletes `ge/{num}`, with the writes of `ge/{num}` in the log: the sender must have
/// written the fence itself, and the fence must have been written at least once more before the
/// answer. It cannot tell a write that came later from the broker's own reload of the group.
pub fn aborts_at_the_fence_are_justified(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let mut writes: BTreeMap<GroupNum, FenceWrites<'_>> = BTreeMap::new();
    for commit in &history.group_commits {
        for write in &commit.writes {
            if let Write::GroupFence { num, owner } = write {
                writes.entry(*num).or_default().push((commit, *owner));
            }
        }
    }
    for abort in history
        .group_aborts
        .iter()
        .filter(|a| a.fence_first && a.failed_op == 0)
    {
        let Some(num) = abort
            .keys
            .first()
            .and_then(|k| k.strip_prefix(b"ge/"))
            .and_then(|n| std::str::from_utf8(n).ok())
            .and_then(|n| n.parse().ok())
            .map(GroupNum)
        else {
            continue;
        };
        let before: Vec<_> = writes
            .get(&num)
            .into_iter()
            .flatten()
            .filter(|(c, _)| c.sent_ms <= abort.answered_ms)
            .collect();
        let own = before.iter().any(|(_, owner)| {
            owner
                .is_some_and(|(node, run)| node == abort.node && abort.run.is_none_or(|r| r == run))
        });
        if !own || before.len() < 2 {
            found.push(Violation::new(
                ABORTS,
                format!(
                    "node {} run {:?} was told at {} ms that the fence of group number {} had \
                     changed, but the log held {} writes of it before then, {}by that run",
                    abort.node.0,
                    abort.run.map(|r| r.0),
                    abort.answered_ms,
                    num.0,
                    before.len(),
                    if own { "" } else { "none " }
                ),
            ));
        }
    }
    found
}

/// Every write of a group's record is asked for, and every offset is written no more often than it
/// was asked.
///
/// A record that raises the generation needs a `SyncGroup` of its leader for that generation sent
/// before; a stable record at the same generation needs a member replaced in the same commit and
/// a `JoinGroup` of a static member sent before. An offset value of a partition is written no more
/// often than commits that named it were sent. A group turning Empty is a timer, and is not judged.
/// It cannot see a request that was answered with an error and so asked for nothing.
pub fn groups_are_written_only_when_asked(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let (names, topics) = (names(history), topic_names(history));
    let mut groups = Groups::default();
    let mut written: BTreeMap<(GroupNum, String, u32, i64), usize> = BTreeMap::new();
    for (i, commit) in history.group_commits.iter().enumerate() {
        let before: BTreeMap<GroupNum, i32> = groups
            .by_num
            .iter()
            .filter_map(|(num, g)| Some((*num, g.record.as_ref()?.generation)))
            .collect();
        for write in &commit.writes {
            match write {
                Write::Group {
                    num,
                    group: Some((name, record)),
                } if record.stable => {
                    let again = before.get(num).is_some_and(|g| record.generation == *g);
                    let at = format!(
                        "group {name} ({}) at generation {}, {} ms",
                        num.0, record.generation, commit.sent_ms
                    );
                    let why = if again {
                        replaced_without_a_join(history, commit, name)
                    } else {
                        record_without_a_sync(history, commit, (name, record))
                    };
                    found.extend(why.map(|why| Violation::new(ASKED, format!("{at}: {why}"))));
                }
                Write::GroupOffset {
                    num,
                    at,
                    offset: Some(offset),
                } => {
                    let (Some(group), Some(topic)) = (names.get(num), topics.get(&at.topic)) else {
                        continue;
                    };
                    let key = (*num, topic.clone(), at.partition, offset.offset);
                    let count = written.entry(key).or_default();
                    *count += 1;
                    let asked =
                        commits_asking(history, commit.sent_ms, group, (topic, at, offset.offset));
                    if *count > asked {
                        found.push(Violation::new(
                            ASKED,
                            format!(
                                "group {group} ({}) stored offset {} of {topic}/{} {count} times \
                                 by {} ms, and only {asked} commits asked for it",
                                num.0, offset.offset, at.partition, commit.sent_ms
                            ),
                        ));
                    }
                }
                _ => {}
            }
        }
        groups.apply(i, commit);
    }
    found
}

/// Why a stable record written again at its generation was not asked for: no member was replaced
/// in its commit, or no static member had sent a join.
fn replaced_without_a_join(history: &History, commit: &Commit, group: &str) -> Option<String> {
    let members = commit.writes.iter().filter_map(|w| match w {
        Write::GroupMember { member, .. } => Some(member.is_some()),
        _ => None,
    });
    let (puts, deletes) = members.fold((0, 0), |(p, d), put| {
        (p + usize::from(put), d + usize::from(!put))
    });
    let joined = history.events.iter().any(|e| {
        e.start_ms <= commit.sent_ms
            && matches!(&e.op, Op::JoinGroup { group: g, member_id, instance_id: Some(_), .. }
                if g == group && member_id.is_empty())
    });
    (puts == 0 || deletes == 0 || !joined).then(|| {
        format!(
            "the stable record was written again with no member replaced ({puts} members put, \
             {deletes} deleted, a static join sent: {joined})"
        )
    })
}

/// Why a record that raises the generation was not asked for: its leader sent no `SyncGroup` for it.
fn record_without_a_sync(
    history: &History,
    commit: &Commit,
    (group, record): (&str, &GroupRecord),
) -> Option<String> {
    let syncs = super::groups::leader_syncs(history, group, record.generation, &record.leader);
    let asked = syncs.into_iter().any(|(e, _)| e.start_ms <= commit.sent_ms);
    (!asked).then(|| format!("the leader {} sent no SyncGroup for it", record.leader))
}

/// How many commits sent by `sent_ms` asked for `offset` of a partition in `group`.
fn commits_asking(
    history: &History,
    sent_ms: u64,
    group: &str,
    (topic, at, offset): (&str, &TopicPartition, i64),
) -> usize {
    let asking = history.events.iter().filter(|e| e.start_ms <= sent_ms);
    let asking = asking.filter(|e| match &e.op {
        Op::OffsetCommit {
            group: g, offsets, ..
        } => {
            g == group
                && offsets.iter().any(|o| {
                    o.topic == topic
                        && u32::try_from(o.partition) == Ok(at.partition)
                        && o.offset == offset
                })
        }
        _ => false,
    });
    asking.count()
}
