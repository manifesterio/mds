//! The offsets of groups: what retention may delete, what an `OffsetFetch` may show, and what a group
//! may commit.
use super::groups::{Groups, NONE, answered, ended_ms, names, numbers_of, topic_names};
use super::removal::{sent_by, start_after};
use crate::history::{Answer, Event, History, Op, Violation, Write};
use crate::table::Timeline;
use mds_kafka_broker_core::ids::{GroupNum, RunId, TopicNum, TopicPartition};
use mds_kafka_protocol::consumer::MemberMetadata;
use std::collections::{BTreeMap, BTreeSet};

const RETENTION: &str = "retention_keeps_what_the_rules_keep";
const UNUSED: &str = "empty_groups_without_offsets_are_deleted";
const FETCHES: &str = "offset_fetches_show_stored_offsets";
const READ: &str = "groups_commit_only_what_they_read";

/// The wall clock of a run's process at simulated time `ms`.
fn wall_of(history: &History, run: Option<RunId>, ms: u64) -> Option<i128> {
    let record = history.runs.iter().find(|r| Some(r.run) == run)?;
    Some(i128::from(ms) + i128::from(record.clock_offset_ms))
}

/// The topics the members of a stored generation subscribe to; `None` when one cannot be read.
fn subscribed(members: &Groups, num: GroupNum) -> Option<BTreeSet<String>> {
    let stored = members.by_num.get(&num)?;
    let record = stored.record.as_ref()?;
    let mut topics = BTreeSet::new();
    for member in stored.members_of(record.generation) {
        let metadata = MemberMetadata::try_from(member.subscription.clone()).ok()?;
        topics.extend(metadata.subscription.topics);
    }
    Some(topics)
}

/// Whether a member of the stored generation was answered by `run` both before the write could
/// have been decided and after it was sent, which a member cannot be if it was not in the group
/// between.
fn members_stayed(
    history: &History,
    groups: &Groups,
    num: GroupNum,
    run: RunId,
    sent: u64,
) -> bool {
    let Some(stored) = groups.by_num.get(&num) else {
        return false;
    };
    let Some(record) = stored.record.as_ref().filter(|r| r.stable) else {
        return false;
    };
    let wait = history.group_config.write_timeout_ms;
    stored.members_of(record.generation).any(|member| {
        let beats = |before: bool| {
            history.events.iter().any(|e| {
                let mine = matches!(&e.op, Op::Heartbeat { group, member_id, .. }
                    if *group == stored.name && *member_id == member.id.0);
                let fits = if before {
                    e.end_ms.saturating_add(wait) <= sent
                } else {
                    e.start_ms >= sent
                };
                mine && fits
                    && e.run == Some(run)
                    && matches!(e.answer, Answer::Beat { error_code: NONE })
            })
        };
        beats(true) && beats(false)
    })
}

/// Retention deletes an offset only when the rules of its group allow it.
///
/// Reads each delete of an offset that a broker run sent while it held the group's fence, other
/// than a delete a client asked for. An offset of a topic that was deleted may go at any time. An
/// offset of an Empty group that once had members stays until the record's `state_ms` plus the
/// retention of the run's settings; one of a group without a protocol type until its own commit
/// time plus the retention; one of a group whose members were answered before and after the delete
/// stays unless its topic is not subscribed and that time has passed. Times are compared in the
/// wall clock of the run that sent the delete, taking the time it was sent as the latest it could
/// have been decided, so a delete is wrong only when it was sure to be early. It cannot see a
/// commit in flight that retention should have kept: the table's own condition on the offset's
/// version does that.
pub fn retention_keeps_what_the_rules_keep(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let retention = i128::from(history.group_config.offsets_retention_ms);
    let topics = topic_names(history);
    let deleted_topics: BTreeSet<TopicNum> = history
        .commits
        .iter()
        .flat_map(|c| &c.writes)
        .filter_map(|w| match w {
            Write::Topic { num, topic: None } => Some(*num),
            _ => None,
        })
        .collect();
    let mut groups = Groups::default();
    for (i, commit) in history.group_commits.iter().enumerate() {
        for write in &commit.writes {
            let Write::GroupOffset {
                num,
                at,
                offset: None,
            } = write
            else {
                continue;
            };
            let Some(sender) = commit.sender else {
                continue;
            };
            let Some(stored) = groups.by_num.get(num) else {
                continue;
            };
            let (Some(record), Some(offset), Some(fence)) =
                (&stored.record, stored.offsets.get(at), stored.fence)
            else {
                continue;
            };
            let by_call = history.events.iter().any(|e| {
                let named = match &e.op {
                    Op::OffsetDelete { group, .. } => *group == stored.name,
                    Op::DeleteGroups { groups } => groups.contains(&stored.name),
                    _ => false,
                };
                named && e.start_ms <= commit.sent_ms && commit.sent_ms <= e.end_ms
            });
            if by_call
                || deleted_topics.contains(&at.topic)
                || sender.run.is_some_and(|run| run != fence.1)
            {
                continue;
            }
            let Some(now) = wall_of(history, sender.run, commit.sent_ms) else {
                continue;
            };
            let topic = topics.get(&at.topic).map_or("?", String::as_str);
            let (clock, why) = if !record.protocol_type.is_empty() && !record.stable {
                (i128::from(record.state_ms), "its group turned Empty")
            } else if record.protocol_type.is_empty() {
                (i128::from(offset.commit_ms), "it was committed")
            } else {
                let mine = sender
                    .run
                    .is_some_and(|run| members_stayed(history, &groups, *num, run, commit.sent_ms));
                let keeps =
                    subscribed(&groups, *num).is_none_or(|subscribed| subscribed.contains(topic));
                if !mine {
                    continue;
                }
                if keeps {
                    found.push(Violation::new(
                        RETENTION,
                        format!(
                            "group {} ({}) was stable with members answered before and after, \
                             and its offset of {topic}/{} was deleted at {} ms though a member \
                             subscribes to the topic",
                            stored.name, num.0, at.partition, commit.sent_ms
                        ),
                    ));
                    continue;
                }
                (i128::from(offset.commit_ms), "it was committed")
            };
            if now < clock + retention {
                found.push(Violation::new(
                    RETENTION,
                    format!(
                        "the offset of group {} ({}) for {topic}/{} was deleted at {} ms, {} ms \
                         after {why}; the retention is {retention} ms",
                        stored.name,
                        num.0,
                        at.partition,
                        commit.sent_ms,
                        now - clock
                    ),
                ));
            }
        }
        groups.apply(i, commit);
    }
    found
}

/// A group that is Empty and holds no offset is deleted by the next pass of retention of an owner
/// that takes it up.
///
/// Reads the state of each group after every commit: the first moment a group is Empty with no
/// offsets is noted, with each time a run wrote its fence after that, which is a run loading it for
/// a pass. A group is judged when a commit comes, or the last answer a client got, if a run loaded it
/// twice, a pass of retention apart, and the group still was so a write's time after the second.
/// A group nobody loads is not judged: its owner may be down, or hold it with a write on its way,
/// which the log does not show.
pub fn empty_groups_without_offsets_are_deleted(history: &History) -> Vec<Violation> {
    /// When a group became Empty with no offsets, and when each run loaded it since.
    type Unused = (u64, BTreeMap<RunId, Vec<u64>>);
    let (mut found, mut groups) = (Vec::new(), Groups::default());
    let mut since: BTreeMap<GroupNum, Unused> = BTreeMap::new();
    let (pass, wait) = (
        history.group_retention_interval_ms,
        history.group_config.write_timeout_ms,
    );
    let end = ended_ms(history);
    // The second load of a run, at least a pass after its first, from which the group should have gone.
    let second = |loads: &BTreeMap<RunId, Vec<u64>>| {
        let again = loads.values().filter_map(|at| {
            let first = *at.first()?;
            at.iter().copied().find(|t| *t >= first + pass)
        });
        again.min()
    };
    let judge = |groups: &Groups, now: u64, since: &mut BTreeMap<GroupNum, Unused>| {
        let mut late = Vec::new();
        since.retain(|num, (first, loads)| {
            let Some(again) = second(loads).filter(|at| now >= at + wait) else {
                return true;
            };
            if let Some(stored) = groups.by_num.get(num) {
                late.push(Violation::new(
                    UNUSED,
                    format!(
                        "group {} ({}) was Empty with no offsets from {first} ms, a run loaded it \
                         at {again} ms after loading it before, and it was not deleted by {now} ms",
                        stored.name, num.0
                    ),
                ));
            }
            false
        });
        late
    };
    for (i, commit) in history.group_commits.iter().enumerate() {
        groups.apply(i, commit);
        found.extend(judge(&groups, commit.sent_ms, &mut since));
        for write in &commit.writes {
            if let Write::GroupFence {
                num,
                owner: Some((_, run)),
            } = write
                && let Some((_, loads)) = since.get_mut(num)
            {
                loads.entry(*run).or_default().push(commit.sent_ms);
            }
        }
        for (num, stored) in &groups.by_num {
            let unused =
                stored.record.as_ref().is_some_and(|r| !r.stable) && stored.offsets.is_empty();
            if unused {
                since
                    .entry(*num)
                    .or_insert((commit.sent_ms, BTreeMap::new()));
            } else {
                since.remove(num);
            }
        }
    }
    found.extend(judge(&groups, end, &mut since));
    found
}

/// The values one offset key held, each from the entry of the log that wrote it.
type Changes = Vec<(usize, Option<i64>)>;

/// An `OffsetFetch` shows an offset the table held for the partition at some moment of the call.
///
/// Reads each `OffsetFetch` answered without an error and the `go/` writes in the log, with the
/// moments the entries of the log may have committed. An offset it shows for a partition must be a
/// value the key held during the call, for a topic of that name that existed then. It does not judge
/// partitions the answer leaves out, or an answer of -1.
pub fn offset_fetches_show_stored_offsets(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let log = Timeline::new(&history.group_commits);
    let catalog = Timeline::new(&history.commits);
    let numbers = numbers_of(history);
    let topics = topic_names(history);
    let mut changes: BTreeMap<(GroupNum, TopicPartition), Changes> = BTreeMap::new();
    for (c, commit) in history.group_commits.iter().enumerate() {
        let after = log.entry_of[c] + 1;
        for write in &commit.writes {
            if let Write::GroupOffset { num, at, offset } = write {
                let value = offset.as_ref().map(|o| o.offset);
                changes.entry((*num, *at)).or_default().push((after, value));
            }
        }
    }
    for event in &history.events {
        let (
            Op::OffsetFetch { group, .. },
            Answer::OffsetsFetched {
                error_code: NONE,
                offsets,
            },
        ) = (&event.op, &event.answer)
        else {
            continue;
        };
        let window = log.window(event.start_ms, event.end_ms);
        let of_group = numbers.get(group.as_str()).cloned().unwrap_or_default();
        for shown in offsets
            .iter()
            .filter(|o| o.error_code == NONE && o.offset >= 0)
        {
            let held = topics
                .iter()
                .filter(|(_, name)| **name == shown.topic)
                .map(|(num, _)| *num)
                .filter(|num| {
                    catalog.some_state(event.start_ms, event.end_ms, |c| c.topics.contains_key(num))
                })
                .any(|topic| {
                    let at = TopicPartition {
                        topic,
                        partition: u32::try_from(shown.partition).unwrap_or(u32::MAX),
                    };
                    of_group.iter().any(|num| {
                        let list = changes.get(&(*num, at)).map_or(&[][..], Vec::as_slice);
                        values_in(list, &window).contains(&Some(shown.offset))
                    })
                });
            if !held {
                found.push(Violation::new(
                    FETCHES,
                    format!(
                        "client {} was shown offset {} of {}/{} for group {group} by node {} \
                         between {} and {} ms, and the table held no such offset for a topic of \
                         that name then",
                        event.client,
                        shown.offset,
                        shown.topic,
                        shown.partition,
                        event.broker.0,
                        event.start_ms,
                        event.end_ms
                    ),
                ));
            }
        }
    }
    found
}

/// The values a key held while the log held `window` entries.
fn values_in(
    list: &[(usize, Option<i64>)],
    window: &std::ops::RangeInclusive<usize>,
) -> Vec<Option<i64>> {
    let (lo, hi) = (*window.start(), *window.end());
    let at_start = list.iter().rev().find(|(after, _)| *after <= lo);
    let mut values = vec![at_start.and_then(|(_, v)| *v)];
    values.extend(
        list.iter()
            .filter(|(after, _)| *after > lo && *after <= hi)
            .map(|(_, v)| *v),
    );
    values
}

/// The clients of the history that joined a group, by group.
fn members_of(history: &History) -> BTreeMap<&str, BTreeSet<usize>> {
    let mut members: BTreeMap<&str, BTreeSet<usize>> = BTreeMap::new();
    for e in &history.events {
        if let Op::JoinGroup { group, .. } = &e.op {
            members.entry(group).or_default().insert(e.client);
        }
    }
    members
}

/// A group never commits past a record that none of its members read.
///
/// Reads each offset written for a group that has members, and the Fetch answers its members got
/// before the commit was sent. Every offset from the lowest one a member asked for, or from the
/// start of the log by then when that is later, up to the committed one must lie in a batch that
/// some member was answered. It does not judge a group that has no members, whose offsets a client
/// sets by hand.
pub fn groups_commit_only_what_they_read(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let (names, topics, members) = (names(history), topic_names(history), members_of(history));
    for commit in &history.group_commits {
        for write in &commit.writes {
            let Write::GroupOffset {
                num,
                at,
                offset: Some(offset),
            } = write
            else {
                continue;
            };
            let (Some(group), Some(topic)) = (names.get(num), topics.get(&at.topic)) else {
                continue;
            };
            let Some(clients) = members.get(group.as_str()) else {
                continue;
            };
            let fetches: Vec<&Event> = history
                .events
                .iter()
                .filter(|e| clients.contains(&e.client) && e.end_ms <= commit.sent_ms)
                .filter(|e| matches!(&e.op, Op::Fetch(f) if f.topic == *topic && u32::try_from(f.partition) == Ok(at.partition)))
                .collect();
            let start = fetches
                .iter()
                .filter_map(|e| match &e.op {
                    Op::Fetch(f) => Some(f.offset),
                    _ => None,
                })
                .min();
            let Some(start) = start.filter(|s| *s < offset.offset) else {
                continue;
            };
            let mut covered: Vec<(i64, i64)> = fetches
                .iter()
                .filter(|e| answered(e))
                .filter_map(|e| match &e.answer {
                    Answer::Fetched(f) if f.error_code == NONE => {
                        let last = f.batches.last()?;
                        Some((
                            f.batches.first()?.base_offset,
                            last.base_offset + i64::from(last.records),
                        ))
                    }
                    _ => None,
                })
                .collect();
            covered.sort_unstable();
            let log_start = start_after(history, *at, sent_by(history, commit.sent_ms));
            let mut reached = start.max(i64::try_from(log_start).unwrap_or(i64::MAX));
            for (from, to) in covered {
                if from <= reached {
                    reached = reached.max(to);
                }
            }
            if reached < offset.offset {
                found.push(Violation::new(
                    READ,
                    format!(
                        "group {group} ({}) stored offset {} of {topic}/{} at {} ms, and its \
                         members had read the records only up to {reached}",
                        num.0, offset.offset, at.partition, commit.sent_ms
                    ),
                ));
            }
        }
    }
    found
}
