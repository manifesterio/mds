//! A black box linearizability check: a Wing-Gong search with Lowe's memoisation over the
//! submits and linearizable reads of a history, against a sequential model of the table. The
//! check sees only what clients sent and were told, never a log position.
//!
//! The model maps each key to the write that last set it. Every write carries a value no other
//! write carries, so a value names its write, and a version condition (which names the write the
//! client saw the version on) holds exactly while that write is current.
use crate::history::{Cond, Event, Outcome, Violation};
use std::collections::{BTreeMap, HashSet};

const CHECKER: &str = "linearizability";
/// What a check that gave up for lack of steps says.
pub const LIN_OUT_OF_STEPS: &str = "the search ran out of steps";
/// The detail of the violation for a history longer than the search can hold.
pub const LIN_TOO_LONG: &str = "more operations than the checker holds";
/// The most operations one history may hold: the search marks them in a 128-bit set.
const MAX_OPS: usize = 128;
/// The most search steps before the check gives up and reports that.
const MAX_STEPS: u64 = 20_000_000;
/// The most keys the search state holds.
const MAX_KEYS: usize = 8;

type State = [u32; MAX_KEYS];

#[derive(Clone, Copy, Debug)]
enum Need {
    None,
    NotExists,
    Exists,
    /// The key holds this write (an id from the value table).
    Holds(u32),
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    /// A committed submit: the condition must hold.
    Commit,
    /// An aborted submit: the condition must fail.
    Abort,
    /// A submit with an unknown outcome: it applies if the condition holds, or never happened.
    Maybe,
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Put {
        key: usize,
        value: u32,
        need: Need,
        kind: Kind,
    },
    Read {
        key: usize,
        value: u32,
    },
}

#[derive(Clone, Debug)]
struct Op {
    start: u64,
    end: u64,
    step: Step,
    label: String,
}

fn holds(state: &State, key: usize, need: Need) -> bool {
    let current = state.get(key).copied().unwrap_or(0);
    match need {
        Need::None => true,
        Need::NotExists => current == 0,
        Need::Exists => current != 0,
        Need::Holds(write) => current == write,
    }
}

/// The operations of a history, with keys and values numbered.
fn operations(history: &[Event]) -> Result<Vec<Op>, Violation> {
    let mut keys: BTreeMap<&str, usize> = BTreeMap::new();
    let mut values: BTreeMap<&[u8], u32> = BTreeMap::new();
    let mut ops = Vec::new();
    for event in history {
        let Some(key) = event.keys.first() else {
            continue;
        };
        let next = keys.len();
        let key_id = *keys.entry(key.as_str()).or_insert(next);
        if key_id >= MAX_KEYS {
            return Err(Violation::new(CHECKER, "more keys than the checker holds"));
        }
        let step = match (&event.op, &event.outcome, &event.write) {
            (&"put", outcome, Some(write)) => {
                let kind = match outcome {
                    Outcome::Committed { .. } => Kind::Commit,
                    Outcome::Aborted(_) => Kind::Abort,
                    Outcome::Unknown => Kind::Maybe,
                    _ => continue,
                };
                let next = u32::try_from(values.len())
                    .unwrap_or(u32::MAX)
                    .saturating_add(1);
                let value = *values.entry(write.value.as_slice()).or_insert(next);
                let need = match &write.cond {
                    Cond::None => Need::None,
                    Cond::NotExists => Need::NotExists,
                    Cond::Exists => Need::Exists,
                    Cond::Version { written, .. } => {
                        let next = u32::try_from(values.len())
                            .unwrap_or(u32::MAX)
                            .saturating_add(1);
                        Need::Holds(*values.entry(written.as_slice()).or_insert(next))
                    }
                };
                Step::Put {
                    key: key_id,
                    value,
                    need,
                    kind,
                }
            }
            (&"get_linearizable", Outcome::Value { value, .. }, _) => {
                let id = match value {
                    None => 0,
                    Some(bytes) => {
                        let next = u32::try_from(values.len())
                            .unwrap_or(u32::MAX)
                            .saturating_add(1);
                        *values.entry(bytes.as_slice()).or_insert(next)
                    }
                };
                Step::Read {
                    key: key_id,
                    value: id,
                }
            }
            _ => continue,
        };
        let end = if matches!(event.outcome, Outcome::Unknown) {
            u64::MAX
        } else {
            event.end_ms
        };
        ops.push(Op {
            start: event.start_ms,
            end,
            step,
            label: format!(
                "client {} {} {:?} [{}..{}] {:?}",
                event.client, event.op, event.keys, event.start_ms, event.end_ms, event.outcome
            ),
        });
    }
    if ops.len() > MAX_OPS {
        return Err(Violation::new(CHECKER, LIN_TOO_LONG));
    }
    Ok(ops)
}

struct Search<'a> {
    ops: &'a [Op],
    /// For each op, the ops that finished before it started: they must go first.
    before: Vec<u128>,
    required: u128,
    seen: HashSet<(u128, State)>,
    steps: u64,
    deepest: u128,
}

impl Search<'_> {
    /// The mark of a read that has nothing left to wait for and finds `state` as it saw it.
    fn free_read(&self, done: u128, state: State) -> Option<u128> {
        self.ops.iter().enumerate().find_map(|(i, op)| {
            let bit = 1_u128 << i;
            let waiting = done & bit != 0 || self.before.get(i).copied().unwrap_or(0) & !done != 0;
            match op.step {
                Step::Read { key, value }
                    if !waiting && state.get(key).copied().unwrap_or(0) == value =>
                {
                    Some(bit)
                }
                _ => None,
            }
        })
    }

    fn go(&mut self, done: u128, state: State) -> Option<bool> {
        if done & self.required == self.required {
            return Some(true);
        }
        if done.count_ones() > self.deepest.count_ones() {
            self.deepest = done;
        }
        if !self.seen.insert((done, state)) {
            return Some(false);
        }
        self.steps += 1;
        if self.steps > MAX_STEPS {
            return None;
        }
        // A read that can be placed now is placed now: it changes nothing, and placing it later
        // can only be harder. This keeps a crowd of concurrent reads from being tried in every
        // order.
        if let Some(bit) = self.free_read(done, state) {
            return self.go(done | bit, state);
        }
        for (i, op) in self.ops.iter().enumerate() {
            let bit = 1_u128 << i;
            if done & bit != 0 || self.before.get(i).copied().unwrap_or(0) & !done != 0 {
                continue;
            }
            let next = match op.step {
                Step::Read { key, value } => {
                    (state.get(key).copied().unwrap_or(0) == value).then_some(state)
                }
                Step::Put {
                    key,
                    value,
                    need,
                    kind,
                } => {
                    let ok = holds(&state, key, need);
                    match kind {
                        Kind::Commit | Kind::Maybe if ok => {
                            let mut next = state;
                            if let Some(slot) = next.get_mut(key) {
                                *slot = value;
                            }
                            Some(next)
                        }
                        Kind::Abort if !ok => Some(state),
                        _ => None,
                    }
                }
            };
            if let Some(next) = next {
                match self.go(done | bit, next) {
                    Some(false) => {}
                    found => return found,
                }
            }
        }
        Some(false)
    }
}

/// Whether some order of the history's submits and linearizable reads, consistent with real time,
/// takes the model from an empty table through every answer a client was given. A submit with an
/// unknown outcome may take effect at any time after it started, or not at all.
pub fn check_linearizable(history: &[Event]) -> Result<(), Violation> {
    let ops = operations(history)?;
    let before = ops
        .iter()
        .map(|op| {
            ops.iter()
                .enumerate()
                .filter(|(_, other)| other.end < op.start)
                .fold(0_u128, |mask, (j, _)| mask | (1 << j))
        })
        .collect();
    let required = ops
        .iter()
        .enumerate()
        .filter(|(_, op)| {
            !matches!(
                op.step,
                Step::Put {
                    kind: Kind::Maybe,
                    ..
                }
            )
        })
        .fold(0_u128, |mask, (i, _)| mask | (1 << i));
    let mut search = Search {
        ops: &ops,
        before,
        required,
        seen: HashSet::new(),
        steps: 0,
        deepest: 0,
    };
    match search.go(0, [0; MAX_KEYS]) {
        Some(true) => Ok(()),
        Some(false) => {
            let stuck = ops
                .iter()
                .enumerate()
                .filter(|(i, _)| required & (1 << i) != 0 && search.deepest & (1 << i) == 0)
                .map(|(_, op)| op.label.as_str())
                .take(3)
                .collect::<Vec<_>>();
            Err(Violation::new(
                CHECKER,
                format!(
                    "no order explains the history; after the longest prefix found ({} ops) these could not be placed: {stuck:?}",
                    search.deepest.count_ones()
                ),
            ))
        }
        None => Err(Violation::new(CHECKER, LIN_OUT_OF_STEPS)),
    }
}
