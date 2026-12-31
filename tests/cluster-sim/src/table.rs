//! The `cluster` table replayed from its commits: the catalog after each log entry, when each
//! entry may have committed, and the live brokers over time.
use crate::history::{Commit, MembershipChange, RunRecord, TopicRecord, Write};
use mds_kafka_broker_core::cluster::BROKER_DEAD_AFTER;
use mds_kafka_broker_core::ids::{NodeId, RunId, TopicNum};
use std::collections::BTreeMap;

/// How long a broker record lives without a heartbeat, in milliseconds.
pub const DEAD_AFTER_MS: u64 = BROKER_DEAD_AFTER.as_secs() * 1000;

/// The topic catalog at one moment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Catalog {
    pub counter: u64,
    pub topics: BTreeMap<TopicNum, TopicRecord>,
    pub names: BTreeMap<String, TopicNum>,
    pub ids: BTreeMap<[u8; 16], TopicNum>,
    pub deleted: BTreeMap<TopicNum, TopicRecord>,
}

impl Catalog {
    pub fn apply(&mut self, write: &Write) {
        fn set<K: Ord, V>(map: &mut BTreeMap<K, V>, key: K, value: Option<V>) {
            match value {
                Some(value) => map.insert(key, value),
                None => map.remove(&key),
            };
        }
        match write {
            Write::Counter(n) => self.counter = *n,
            Write::Topic { num, topic } => set(&mut self.topics, *num, topic.clone()),
            Write::Name { name, num } => set(&mut self.names, name.clone(), *num),
            Write::Id { topic_id, num } => set(&mut self.ids, *topic_id, *num),
            Write::Deleted { num, topic } => set(&mut self.deleted, *num, topic.clone()),
            _ => {}
        }
    }

    /// The topic named `name`, through its name key.
    pub fn by_name(&self, name: &str) -> Option<&TopicRecord> {
        self.topics.get(self.names.get(name)?)
    }

    /// The topic with this id, through its id key.
    pub fn by_id(&self, id: &[u8; 16]) -> Option<&TopicRecord> {
        self.topics.get(self.ids.get(id)?)
    }
}

/// One log entry that holds commits, and when it may have committed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryTimes {
    pub pos: u64,
    /// No commit of this entry or an earlier one was sent after this, so it committed no
    /// earlier.
    pub earliest: u64,
    /// This entry or a later one was seen in pulicat by then, so it committed no later.
    pub latest: Option<u64>,
}

/// The catalog after each entry of the log.
#[derive(Clone, Debug)]
pub struct Timeline {
    /// `states[i]` is the catalog after the first `i` entries.
    pub states: Vec<Catalog>,
    pub entries: Vec<EntryTimes>,
    /// The entry of each commit, by the commit's index.
    pub entry_of: Vec<usize>,
}

impl Timeline {
    pub fn new(commits: &[Commit]) -> Self {
        let mut states = vec![Catalog::default()];
        let mut entries: Vec<EntryTimes> = Vec::new();
        let mut entry_of = Vec::with_capacity(commits.len());
        let mut catalog = Catalog::default();
        for (i, commit) in commits.iter().enumerate() {
            if entries.last().is_none_or(|e| e.pos != commit.pos) {
                if i > 0 {
                    states.push(catalog.clone());
                }
                entries.push(EntryTimes {
                    pos: commit.pos,
                    earliest: commit.sent_ms,
                    latest: commit.seen_ms,
                });
            }
            if let Some(entry) = entries.last_mut() {
                entry.earliest = entry.earliest.max(commit.sent_ms);
                entry.latest = min_some(entry.latest, commit.seen_ms);
            }
            entry_of.push(entries.len() - 1);
            for write in &commit.writes {
                catalog.apply(write);
            }
        }
        if !commits.is_empty() {
            states.push(catalog);
        }
        let mut earliest = 0;
        for entry in &mut entries {
            earliest = earliest.max(entry.earliest);
            entry.earliest = earliest;
        }
        let mut latest = None;
        for entry in entries.iter_mut().rev() {
            latest = min_some(latest, entry.latest);
            entry.latest = latest;
        }
        Self {
            states,
            entries,
            entry_of,
        }
    }

    /// The states a read made between `start_ms` and `end_ms` may have seen: it saw every entry
    /// that pulicat held before it started, and none that was sent after it ended.
    pub fn window(&self, start_ms: u64, end_ms: u64) -> std::ops::RangeInclusive<usize> {
        let lo = self
            .entries
            .iter()
            .take_while(|e| e.latest.is_some_and(|t| t < start_ms))
            .count();
        let hi = self
            .entries
            .iter()
            .take_while(|e| e.earliest <= end_ms)
            .count();
        lo..=hi.max(lo)
    }

    /// Whether some state in the window of a call satisfies `holds`.
    pub fn some_state(&self, start_ms: u64, end_ms: u64, holds: impl Fn(&Catalog) -> bool) -> bool {
        self.window(start_ms, end_ms)
            .filter_map(|i| self.states.get(i))
            .any(holds)
    }

    /// When the entry of commit `i` may have committed.
    pub fn times_of(&self, commit: usize) -> Option<EntryTimes> {
        self.entries.get(*self.entry_of.get(commit)?).copied()
    }
}

fn min_some(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The simulated time a heartbeat stamped `heartbeat_ms` by a process whose clock is
/// `offset_ms` ahead was taken at.
pub fn sim_time(heartbeat_ms: u64, offset_ms: i64) -> u64 {
    let at = i128::from(heartbeat_ms) - i128::from(offset_ms);
    u64::try_from(at.max(0)).unwrap_or(u64::MAX)
}

/// What the table says about one run: where it was registered and fenced, and its heartbeats.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunLife {
    pub node: Option<NodeId>,
    /// The commit that registered it.
    pub registered: Option<usize>,
    /// The commit that fenced it.
    pub fenced: Option<usize>,
    /// Every committed write of its broker record: the commit and the heartbeat, by the run's
    /// own clock.
    pub heartbeats: Vec<(usize, u64)>,
    /// The commit that removed its broker record, or gave the node to another run.
    pub removed: Option<usize>,
}

/// Every run the table knows of.
pub fn run_lives(commits: &[Commit]) -> BTreeMap<RunId, RunLife> {
    let mut lives: BTreeMap<RunId, RunLife> = BTreeMap::new();
    let mut holder: BTreeMap<NodeId, RunId> = BTreeMap::new();
    for (i, commit) in commits.iter().enumerate() {
        for write in &commit.writes {
            match write {
                Write::Run { run, node, .. } => {
                    let life = lives.entry(*run).or_default();
                    life.node = Some(*node);
                    life.registered.get_or_insert(i);
                }
                Write::Fence { run, .. } => {
                    lives.entry(*run).or_default().fenced.get_or_insert(i);
                }
                Write::Broker { node, held } => {
                    let new = held.map(|(run, _)| run);
                    if let Some(old) = holder.get(node).copied()
                        && Some(old) != new
                    {
                        lives.entry(old).or_default().removed.get_or_insert(i);
                    }
                    match held {
                        Some((run, heartbeat)) => {
                            let life = lives.entry(*run).or_default();
                            life.node.get_or_insert(*node);
                            life.heartbeats.push((i, *heartbeat));
                            holder.insert(*node, *run);
                        }
                        None => {
                            holder.remove(node);
                        }
                    }
                }
                _ => {}
            }
        }
    }
    lives
}

/// Every change of the live set, from the table and the runs.
///
/// A node is live while one of its runs is: from the commit that put its broker record to the
/// moment the run stopped. A run stopped when its broker record was removed or given to another
/// run, or at the start of its last committed heartbeat, whichever came first: no other broker
/// finds its record unchanged for 9 s until 9 s after that; the clock spread is allowed on top. A
/// change may take effect from `from_ms`; it happened by `at_ms`. A stop is never counted before
/// the join of its run: a run whose only heartbeat is its registration took it before the
/// registration was seen, so its stop happens by the join's `at_ms` instead.
pub fn membership(
    commits: &[Commit],
    runs: &[RunRecord],
    clock_spread_ms: u64,
) -> Vec<MembershipChange> {
    let timeline = Timeline::new(commits);
    let offsets: BTreeMap<RunId, i64> = runs.iter().map(|r| (r.run, r.clock_offset_ms)).collect();
    let mut changes: Vec<(u64, u64, NodeId, i64)> = Vec::new();
    for (run, life) in run_lives(commits) {
        let (Some(node), Some(&(first, _))) = (life.node, life.heartbeats.first()) else {
            continue;
        };
        let Some(joined) = timeline.times_of(first) else {
            continue;
        };
        let joined_at = joined.latest.unwrap_or(u64::MAX);
        changes.push((joined.earliest, joined_at, node, 1));
        let offset = offsets.get(&run).copied().unwrap_or_default();
        let last = life
            .heartbeats
            .last()
            .map_or(0, |(_, h)| sim_time(*h, offset));
        let (mut from, mut at) = ((last + DEAD_AFTER_MS).saturating_sub(clock_spread_ms), last);
        if let Some(removed) = life.removed.and_then(|i| timeline.times_of(i)) {
            from = from.min(removed.earliest);
            at = at.min(removed.latest.unwrap_or(u64::MAX));
        }
        changes.push((from, at.max(joined_at), node, -1));
    }
    // At one `at_ms`, joins come before stops, so that no run stops before it joined.
    changes.sort_by_key(|(from, at, node, delta)| (*at, -*delta, *from, *node));
    let mut count: BTreeMap<NodeId, i64> = BTreeMap::new();
    changes
        .into_iter()
        .map(|(from_ms, at_ms, node, delta)| {
            *count.entry(node).or_default() += delta;
            MembershipChange {
                from_ms,
                at_ms,
                live: count
                    .iter()
                    .filter(|(_, n)| **n > 0)
                    .map(|(k, _)| *k)
                    .collect(),
            }
        })
        .collect()
}
