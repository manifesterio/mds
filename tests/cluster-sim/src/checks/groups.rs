//! What the `groups` table holds of each group after each commit, and the shapes it must have: one
//! visible generation that never falls, members that match the record and the leader's
//! `SyncGroup`, no member keys of other generations, and nothing left of a deleted group.
//!
//! These checkers see the commits of the `groups` table in their real order and what the clients
//! sent and were answered. They never see the owner's memory, so a state it keeps only there (a
//! group that is rebalancing, which member is parked) is judged by what the members were told.
use crate::history::{Answer, Commit, Event, History, Op, Violation, Write};
use mds_kafka_broker_core::group::{CommittedOffset, GroupRecord, MemberRecord};
use mds_kafka_broker_core::ids::{GroupNum, NodeId, RunId, TopicNum, TopicPartition};
use std::collections::{BTreeMap, BTreeSet};

const FALLING: &str = "generations_never_fall";
const MEMBERS: &str = "stored_members_are_the_leaders_sync";
const EMPTY: &str = "empty_groups_have_no_members";
const SOUND: &str = "stored_leaders_and_instances_are_sound";
const OLD_KEYS: &str = "old_generations_leave_no_member_keys";
const DELETED: &str = "deleted_groups_leave_nothing";

pub(super) const NONE: i16 = 0;
pub(super) const UNKNOWN_MEMBER_ID: i16 = 25;
pub(super) const REBALANCE_IN_PROGRESS: i16 = 27;
pub(super) const FENCED_INSTANCE_ID: i16 = 82;

/// How long after the heal brokers may still be settling: group calls sent later are answered.
pub const GROUP_SETTLE_MS: u64 = 5_000;

/// One group as the `groups` table holds it after some commit.
#[derive(Clone, Debug, Default)]
pub(super) struct Stored {
    pub name: String,
    pub record: Option<GroupRecord>,
    /// The member keys, by generation and member id.
    pub members: BTreeMap<(i32, String), MemberRecord>,
    pub fence: Option<(NodeId, RunId)>,
    pub offsets: BTreeMap<TopicPartition, CommittedOffset>,
    /// Whether its `gd/` mark is there: the group was deleted and its keys are not yet cleared.
    pub marked: bool,
    /// The index of the last commit that wrote one of its keys.
    pub touched: Option<usize>,
}

impl Stored {
    pub(super) fn members_of(&self, generation: i32) -> impl Iterator<Item = &MemberRecord> {
        let at = move |((g, _), _): &(&(i32, String), &MemberRecord)| *g == generation;
        self.members.iter().filter(at).map(|(_, member)| member)
    }
}

/// Every group the log has held so far, replayed one commit at a time.
#[derive(Debug, Default)]
pub(super) struct Groups {
    pub by_num: BTreeMap<GroupNum, Stored>,
}

impl Groups {
    pub(super) fn apply(&mut self, index: usize, commit: &Commit) {
        for write in &commit.writes {
            match write {
                Write::Group { num, group } => {
                    let stored = self.touch(*num, index);
                    stored.record = group.as_ref().map(|(_, record)| record.clone());
                    if let Some((name, _)) = group {
                        name.clone_into(&mut stored.name);
                    }
                }
                Write::GroupFence { num, owner } => self.touch(*num, index).fence = *owner,
                Write::GroupMember {
                    num,
                    generation,
                    id,
                    member,
                } => {
                    let members = &mut self.touch(*num, index).members;
                    match member {
                        Some(member) => members.insert((*generation, id.0.clone()), member.clone()),
                        None => members.remove(&(*generation, id.0.clone())),
                    };
                }
                Write::GroupOffset { num, at, offset } => {
                    let offsets = &mut self.touch(*num, index).offsets;
                    match offset {
                        Some(offset) => offsets.insert(*at, offset.clone()),
                        None => offsets.remove(at),
                    };
                }
                Write::DeletedGroup { num, name } => {
                    let stored = self.touch(*num, index);
                    stored.marked = name.is_some();
                    if let Some(name) = name {
                        name.clone_into(&mut stored.name);
                    }
                }
                _ => {}
            }
        }
    }

    fn touch(&mut self, num: GroupNum, index: usize) -> &mut Stored {
        let stored = self.by_num.entry(num).or_default();
        stored.touched = Some(index);
        stored
    }

    /// The groups whose keys `commit` wrote.
    pub(super) fn nums_of(commit: &Commit) -> BTreeSet<GroupNum> {
        commit.writes.iter().filter_map(num_of).collect()
    }
}

/// The group a write of the `groups` table is about.
pub(super) fn num_of(write: &Write) -> Option<GroupNum> {
    match write {
        Write::Group { num, .. }
        | Write::GroupFence { num, .. }
        | Write::GroupMember { num, .. }
        | Write::GroupOffset { num, .. }
        | Write::DeletedGroup { num, .. } => Some(*num),
        _ => None,
    }
}

/// The name of every group number, from its record, its `gn/` key or its mark.
pub(super) fn names(history: &History) -> BTreeMap<GroupNum, String> {
    let mut names = BTreeMap::new();
    for write in history.group_commits.iter().flat_map(|c| &c.writes) {
        match write {
            Write::Group {
                num,
                group: Some((name, _)),
            }
            | Write::DeletedGroup {
                num,
                name: Some(name),
            }
            | Write::GroupName {
                name,
                num: Some(num),
            } => {
                names.insert(*num, name.clone());
            }
            _ => {}
        }
    }
    names
}

/// Every number a group name was given, in the order of the log.
pub(super) fn numbers_of(history: &History) -> BTreeMap<&str, Vec<GroupNum>> {
    let mut numbers: BTreeMap<&str, Vec<GroupNum>> = BTreeMap::new();
    for write in history.group_commits.iter().flat_map(|c| &c.writes) {
        if let Write::GroupName {
            name,
            num: Some(num),
        } = write
        {
            let nums = numbers.entry(name.as_str()).or_default();
            if !nums.contains(num) {
                nums.push(*num);
            }
        }
    }
    numbers
}

/// When each run wrote the fence of each group, by group name and run, in the order of the log. A
/// group a run held, lost to a replacement and took again starts a new life in the run at each of
/// these times.
pub(super) struct Lives(BTreeMap<(String, RunId), Vec<u64>>);

impl Lives {
    pub(super) fn of(history: &History) -> Self {
        let names = names(history);
        let mut lives: BTreeMap<(String, RunId), Vec<u64>> = BTreeMap::new();
        for commit in &history.group_commits {
            for write in &commit.writes {
                let Write::GroupFence {
                    num,
                    owner: Some((_, run)),
                } = write
                else {
                    continue;
                };
                if let Some(name) = names.get(num) {
                    lives
                        .entry((name.clone(), *run))
                        .or_default()
                        .push(commit.sent_ms);
                }
            }
        }
        Self(lives)
    }

    /// The life of the group in `run` at the moment `at_ms`: how many times the run wrote its
    /// fence before.
    pub(super) fn at(&self, group: &str, run: RunId, at_ms: u64) -> usize {
        let writes = self.0.get(&(group.to_owned(), run));
        writes.map_or(0, |w| w.iter().filter(|t| **t <= at_ms).count())
    }
}

/// The name of each topic number the catalog ever held.
pub(super) fn topic_names(history: &History) -> BTreeMap<TopicNum, String> {
    let mut names = BTreeMap::new();
    for write in history.commits.iter().flat_map(|c| &c.writes) {
        if let Write::Topic {
            num,
            topic: Some(topic),
        } = write
        {
            names.insert(*num, topic.name.clone());
        }
    }
    names
}

/// The group a client call is about.
pub(super) fn group_of(op: &Op) -> Option<&str> {
    match op {
        Op::JoinGroup { group, .. }
        | Op::SyncGroup { group, .. }
        | Op::Heartbeat { group, .. }
        | Op::LeaveGroup { group, .. }
        | Op::OffsetCommit { group, .. }
        | Op::OffsetFetch { group, .. }
        | Op::OffsetDelete { group, .. } => Some(group),
        _ => None,
    }
}

/// The member id a call carries, if it has one.
pub(super) fn member_of(op: &Op) -> Option<&str> {
    match op {
        Op::JoinGroup { member_id, .. }
        | Op::SyncGroup { member_id, .. }
        | Op::Heartbeat { member_id, .. }
        | Op::OffsetCommit { member_id, .. }
            if !member_id.is_empty() =>
        {
            Some(member_id)
        }
        _ => None,
    }
}

/// Whether the call got an answer from a broker.
pub(super) fn answered(event: &Event) -> bool {
    !matches!(event.answer, Answer::None(_))
}

/// The last moment a call of the history ended with an answer or a failure.
pub(super) fn ended_ms(history: &History) -> u64 {
    let ends = history.events.iter().map(|e| e.end_ms);
    ends.filter(|end| *end != u64::MAX).max().unwrap_or(0)
}

/// How long a group's keys may stay as a write left them before a run that has ended is judged on
/// them: a few passes of retention and a write.
pub(super) fn quiet_ms(history: &History) -> u64 {
    3 * history.group_retention_interval_ms + history.group_config.write_timeout_ms
}

/// The answer to a `JoinGroup` that gave a generation.
pub(super) struct Joined<'a> {
    pub event: &'a Event,
    pub group: &'a str,
    pub sent_member: &'a str,
    pub instance: Option<&'a str>,
    pub session_ms: i32,
    pub rebalance_ms: i32,
    pub generation: i32,
    pub leader: &'a str,
    pub member: &'a str,
    pub members: &'a [(String, Option<String>)],
}

/// Every `JoinGroup` the owner answered with a generation.
pub(super) fn joins(history: &History) -> Vec<Joined<'_>> {
    let mut found = Vec::new();
    for event in &history.events {
        let (
            Op::JoinGroup {
                group,
                member_id,
                instance_id,
                session_ms,
                rebalance_ms,
                ..
            },
            Answer::Joined {
                error_code: NONE,
                generation,
                leader,
                member_id: member,
                members,
                ..
            },
        ) = (&event.op, &event.answer)
        else {
            continue;
        };
        found.push(Joined {
            event,
            group,
            sent_member: member_id,
            instance: instance_id.as_deref(),
            session_ms: *session_ms,
            rebalance_ms: *rebalance_ms,
            generation: *generation,
            leader,
            member,
            members,
        });
    }
    found
}

/// The session and rebalance timeouts a member asked for in the join that was answered with its id.
pub(super) fn timeouts(joins: &[Joined<'_>], group: &str, member: &str) -> Option<(i32, i32)> {
    let own = joins
        .iter()
        .find(|j| j.group == group && j.member == member);
    own.map(|j| (j.session_ms, j.rebalance_ms))
}

/// Every `SyncGroup` the leader of a generation sent: one that names assignments.
pub(super) fn leader_syncs<'a>(
    history: &'a History,
    group: &'a str,
    generation: i32,
    leader: &'a str,
) -> impl Iterator<Item = (&'a Event, &'a [(String, Vec<u8>)])> {
    history
        .events
        .iter()
        .filter_map(move |event| match &event.op {
            Op::SyncGroup {
                group: g,
                member_id,
                generation: gen_sent,
                assignments,
                ..
            } if g == group
                && member_id == leader
                && *gen_sent == generation
                && !assignments.is_empty() =>
            {
                Some((event, assignments.as_slice()))
            }
            _ => None,
        })
}

/// A visible generation never falls, and is written again only as a stable record that a member
/// replacing another keeps.
///
/// Reads the `g/` records of each group in log order. It proves that a record is never at a lower
/// generation than the one before it, and that two records at one generation are both stable,
/// which only a static member taking over its place does. It cannot see which write was meant.
pub fn generations_never_fall(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let mut groups = Groups::default();
    for (i, commit) in history.group_commits.iter().enumerate() {
        for write in &commit.writes {
            let Write::Group {
                num,
                group: Some((name, record)),
            } = write
            else {
                continue;
            };
            let Some(before) = groups.by_num.get(num).and_then(|g| g.record.as_ref()) else {
                continue;
            };
            let at = format!(
                "group {name} ({}) at {} ms, log position {}",
                num.0, commit.sent_ms, commit.pos
            );
            if record.generation < before.generation {
                found.push(Violation::new(
                    FALLING,
                    format!(
                        "{at}: the record fell from generation {} to {}",
                        before.generation, record.generation
                    ),
                ));
            } else if record.generation == before.generation && !(record.stable && before.stable) {
                found.push(Violation::new(
                    FALLING,
                    format!(
                        "{at}: a record at generation {} was written again, as {}",
                        record.generation,
                        if record.stable { "stable" } else { "empty" }
                    ),
                ));
            }
        }
        groups.apply(i, commit);
    }
    found
}

/// The members a stable generation stores are the members the leader's `SyncGroup` named.
///
/// For each record that raises a group's generation, the member keys of that generation, once its
/// commit landed, are exactly the members named in the assignments of a `SyncGroup` that the
/// leader named in the record sent for it before. A replaced static member is not judged: its
/// record keeps its generation. It cannot see which of two `SyncGroup`s of a leader the owner used,
/// so it accepts any of them.
pub fn stored_members_are_the_leaders_sync(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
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
            let rises = before.get(num).is_none_or(|g| record.generation > *g);
            if !record.stable || !rises {
                continue;
            }
            let Some(stored) = groups.by_num.get(num) else {
                continue;
            };
            let have: BTreeSet<&str> = stored
                .members_of(record.generation)
                .map(|m| m.id.0.as_str())
                .collect();
            let named = |assignments: &[(String, Vec<u8>)]| {
                let named: BTreeSet<&str> = assignments.iter().map(|(m, _)| m.as_str()).collect();
                named == have
            };
            let syncs = leader_syncs(history, name, record.generation, &record.leader);
            let mut sent = syncs
                .filter(|(e, _)| e.start_ms <= commit.sent_ms)
                .peekable();
            if sent.peek().is_none() {
                found.push(Violation::new(
                    MEMBERS,
                    format!(
                        "group {name} ({}) was stored at generation {} led by {} at {} ms, and \
                         the leader sent no SyncGroup for it before",
                        num.0, record.generation, record.leader, commit.sent_ms
                    ),
                ));
            } else if !sent.any(|(_, a)| named(a)) {
                found.push(Violation::new(
                    MEMBERS,
                    format!(
                        "group {name} ({}) was stored at generation {} with members {have:?}, \
                         which no SyncGroup of its leader {} named",
                        num.0, record.generation, record.leader
                    ),
                ));
            }
        }
    }
    found
}

/// A group record that is Empty has no member keys under its generation, and a stable one has at
/// least one; and no `DescribeGroups` answer shows members of an Empty group or none of a stable one.
///
/// Reads the member keys right after each commit of a record, and the answers to `DescribeGroups`
/// that carry no error. It cannot see the owner's memory, so a group that is rebalancing is not
/// judged by its answer.
pub fn empty_groups_have_no_members(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let mut groups = Groups::default();
    for (i, commit) in history.group_commits.iter().enumerate() {
        groups.apply(i, commit);
        for num in Groups::nums_of(commit) {
            let Some(stored) = groups.by_num.get(&num) else {
                continue;
            };
            let Some(record) = &stored.record else {
                continue;
            };
            let members = stored.members_of(record.generation).count();
            let wrong = if record.stable {
                members == 0
            } else {
                members > 0
            };
            if wrong {
                found.push(Violation::new(
                    EMPTY,
                    format!(
                        "group {} ({}) was stored {} at generation {}, with {members} member keys \
                         under it, at {} ms",
                        stored.name,
                        num.0,
                        if record.stable { "stable" } else { "empty" },
                        record.generation,
                        commit.sent_ms
                    ),
                ));
            }
        }
    }
    for event in &history.events {
        let Answer::Described(described) = &event.answer else {
            continue;
        };
        for group in described.iter().filter(|g| g.error_code == NONE) {
            let wrong = match group.state.as_str() {
                "Empty" | "Dead" => !group.members.is_empty(),
                "Stable" | "CompletingRebalance" => group.members.is_empty(),
                _ => false,
            };
            if wrong {
                found.push(Violation::new(
                    EMPTY,
                    format!(
                        "client {} described group {} as {} with {} members at {} ms",
                        event.client,
                        group.group,
                        group.state,
                        group.members.len(),
                        event.start_ms
                    ),
                ));
            }
        }
    }
    found
}

/// A stable record's leader is one of its members, is the leader the join answers named, and no
/// two members of a stored generation share an instance id.
///
/// Reads each stable record and the members stored under its generation. For a record that raises
/// the generation it also reads the `JoinGroup` answers of that generation that the run which wrote
/// it gave. It cannot see a leader that no answer named.
pub fn stored_leaders_and_instances_are_sound(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let joins = joins(history);
    let mut groups = Groups::default();
    for (i, commit) in history.group_commits.iter().enumerate() {
        let before: BTreeMap<GroupNum, i32> = groups
            .by_num
            .iter()
            .filter_map(|(num, g)| Some((*num, g.record.as_ref()?.generation)))
            .collect();
        groups.apply(i, commit);
        for num in Groups::nums_of(commit) {
            let Some(stored) = groups.by_num.get(&num) else {
                continue;
            };
            let Some(record) = stored.record.as_ref().filter(|r| r.stable) else {
                continue;
            };
            let at = format!(
                "group {} ({}) at generation {}, {} ms",
                stored.name, num.0, record.generation, commit.sent_ms
            );
            let members: Vec<&MemberRecord> = stored.members_of(record.generation).collect();
            if !members.iter().any(|m| m.id.0 == record.leader) {
                found.push(Violation::new(
                    SOUND,
                    format!("{at}: the leader {} is not a stored member", record.leader),
                ));
            }
            let mut instances = BTreeSet::new();
            for instance in members.iter().filter_map(|m| m.instance_id.as_ref()) {
                if !instances.insert(&instance.0) {
                    found.push(Violation::new(
                        SOUND,
                        format!("{at}: two members share the instance id {}", instance.0),
                    ));
                }
            }
            let rises = before.get(&num).is_none_or(|g| record.generation > *g);
            let run = commit.sender.and_then(|s| s.run);
            let named: BTreeSet<&str> = joins
                .iter()
                .filter(|j| {
                    j.group == stored.name
                        && j.generation == record.generation
                        && run.is_some()
                        && j.event.run == run
                })
                .map(|j| j.leader)
                .collect();
            if rises && !named.is_empty() && !named.contains(record.leader.as_str()) {
                found.push(Violation::new(
                    SOUND,
                    format!(
                        "{at}: the stored leader {} is not the leader the answers named {named:?}",
                        record.leader
                    ),
                ));
            }
        }
    }
    found
}

/// The member keys of a group that are not of its visible generation: any key of an Empty group,
/// and the keys of every other generation of a stable one. A group with no record has none.
fn strays(stored: &Stored) -> Vec<(i32, &str)> {
    let Some(record) = &stored.record else {
        return Vec::new();
    };
    let keep = record.stable.then_some(record.generation);
    let keys = stored.members.keys();
    let others = keys.filter(|(generation, _)| Some(*generation) != keep);
    others
        .map(|(generation, id)| (*generation, id.as_str()))
        .collect()
}

/// A group's table holds member keys of its visible generation only: the keys of an older
/// generation, of a generation that never became visible, or of an Empty group do not stay for more
/// than a few passes of retention and a write.
///
/// Reads the member keys after each commit and when the log ends: it notes the first moment a group
/// had keys of another generation, and judges them when a commit comes a few passes later, or the
/// last answer a client got, with the keys still there. It cannot see the keys of a group whose
/// record was deleted; the check of deleted groups does.
pub fn old_generations_leave_no_member_keys(history: &History) -> Vec<Violation> {
    let (mut found, mut groups) = (Vec::new(), Groups::default());
    let mut since: BTreeMap<GroupNum, u64> = BTreeMap::new();
    for (i, commit) in history.group_commits.iter().enumerate() {
        groups.apply(i, commit);
        let now = commit.sent_ms;
        judge_strays(history, &groups, (&mut since, now), &mut found);
        for (num, stored) in &groups.by_num {
            if strays(stored).is_empty() {
                since.remove(num);
            } else {
                since.entry(*num).or_insert(now);
            }
        }
    }
    let end = ended_ms(history);
    judge_strays(history, &groups, (&mut since, end), &mut found);
    found
}

/// Reports each group whose strays have stayed for longer than a few passes of retention at `now`.
fn judge_strays(
    history: &History,
    groups: &Groups,
    (since, now): (&mut BTreeMap<GroupNum, u64>, u64),
    found: &mut Vec<Violation>,
) {
    for (num, stored) in &groups.by_num {
        let left = strays(stored);
        let (Some((generation, id)), Some(first)) = (left.first(), since.get(num).copied()) else {
            continue;
        };
        if now.saturating_sub(first) > quiet_ms(history) {
            let at = stored.record.as_ref().map_or(0, |r| r.generation);
            found.push(Violation::new(
                OLD_KEYS,
                format!(
                    "group {} ({}) is at generation {at}, and the member key {id} of generation \
                     {generation} had been stored since {first} ms and was still there at {now} ms",
                    stored.name, num.0
                ),
            ));
            since.remove(num);
        }
    }
}

/// A group whose name was deleted leaves no key of its number once a few passes of retention have
/// run, and the name does not get the same number again.
///
/// Reads the `gn/` writes for a deleted name and the keys left at the end of the log: its record,
/// members, offsets and its mark. It judges only a delete that is more than a few passes before the
/// last answer a client got. It cannot see what the owners were told to clear but had not yet
/// reached, which is why a delete near the end is left alone.
pub fn deleted_groups_leave_nothing(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let mut groups = Groups::default();
    let mut gone: BTreeMap<GroupNum, (String, u64)> = BTreeMap::new();
    let mut had: BTreeMap<&str, BTreeSet<GroupNum>> = BTreeMap::new();
    let mut now: BTreeMap<&str, GroupNum> = BTreeMap::new();
    for (i, commit) in history.group_commits.iter().enumerate() {
        for write in &commit.writes {
            let Write::GroupName { name, num } = write else {
                continue;
            };
            match num {
                Some(num) => {
                    if had
                        .get(name.as_str())
                        .is_some_and(|nums| nums.contains(num))
                        && now.get(name.as_str()) != Some(num)
                    {
                        found.push(Violation::new(
                            DELETED,
                            format!(
                                "the name {name} was given number {} again at {} ms, after it was \
                                 deleted",
                                num.0, commit.sent_ms
                            ),
                        ));
                    }
                    had.entry(name).or_default().insert(*num);
                    now.insert(name, *num);
                }
                None => {
                    if let Some(num) = now.remove(name.as_str()) {
                        let at = commit.seen_ms.unwrap_or(commit.sent_ms);
                        gone.insert(num, (name.clone(), at));
                    }
                }
            }
        }
        groups.apply(i, commit);
    }
    let end = ended_ms(history);
    for (num, (name, at)) in gone {
        let Some(stored) = groups.by_num.get(&num) else {
            continue;
        };
        if at.saturating_add(quiet_ms(history)) > end {
            continue;
        }
        let mut left = Vec::new();
        if stored.record.is_some() {
            left.push("its record".to_owned());
        }
        if stored.fence.is_some() {
            left.push("its fence".to_owned());
        }
        if !stored.members.is_empty() {
            left.push(format!("{} member keys", stored.members.len()));
        }
        if !stored.offsets.is_empty() {
            left.push(format!("{} offsets", stored.offsets.len()));
        }
        if stored.marked {
            left.push("its mark".to_owned());
        }
        if !left.is_empty() {
            found.push(Violation::new(
                DELETED,
                format!(
                    "group {name} ({}) was deleted by {at} ms and the table still held {} at \
                     {end} ms",
                    num.0,
                    left.join(", ")
                ),
            ));
        }
    }
    found
}
