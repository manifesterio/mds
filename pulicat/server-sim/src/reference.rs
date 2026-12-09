//! The white box check: the durable log, read from the stores and replayed one transaction at a
//! time by the reference model, against every answer the clients were given.
use crate::history::{AbortKind, Event, Outcome, Violation};
use crate::invariants::ChainHistory;
use crate::stores::SimStore;
use pulicat_core::{
    AbortReason, DEDUP_WINDOW, DataEntry, Entry, EntryV, LogPos, Op, StoreKey, TxnId, TxnOutcome,
    Version, chain_key, decode_entry,
};
use pulicat_sim::{RefModel, RefStats};
use std::collections::{BTreeMap, BTreeSet};

const CHECKER: &str = "reference";

fn fail(detail: impl Into<String>) -> Violation {
    Violation::new(CHECKER, detail)
}

/// The committed log: every data entry that was written, read from the journal of the stores
/// (so trim does not remove it), from position zero up to the first position that holds none.
/// The loglet that owns a position is the one the chain named for it when it last listed it.
pub fn durable_log(
    meta: &SimStore,
    loglets: &SimStore,
) -> Result<Vec<(LogPos, DataEntry)>, Violation> {
    let history = ChainHistory::from_values(&meta.journal(&chain_key()))
        .map_err(|e| fail(format!("chain: {e:?}")))?;
    let spans = history.segments();
    let mut log = Vec::new();
    loop {
        let pos = LogPos::new(u64::try_from(log.len()).unwrap_or(u64::MAX));
        let owner = spans
            .iter()
            .find(|(_, (start, end))| *start <= pos && end.is_none_or(|end| pos < end));
        let Some((loglet, _)) = owner else { break };
        let slot = StoreKey::for_slot(*loglet, pos);
        let Some(value) = loglets.journal(&slot).pop() else {
            break;
        };
        match decode_entry(&value) {
            Ok(EntryV::V1(Entry::Data(data))) => log.push((pos, data)),
            Ok(EntryV::V1(Entry::Seal)) => break,
            Err(e) => return Err(fail(format!("entry {pos:?}: {e:?}"))),
        }
    }
    Ok(log)
}

/// What the model holds for the keys the clients used, at one log position.
type Table = BTreeMap<String, Option<(Version, Vec<u8>)>>;

fn abort_kind(reason: AbortReason) -> AbortKind {
    match reason {
        AbortReason::KeyExists => AbortKind::KeyExists,
        AbortReason::KeyMissing => AbortKind::KeyMissing,
        AbortReason::VersionMismatch { actual } => {
            AbortKind::VersionMismatch(actual.map(|v| (v.pos().get(), u32::from(v.idx()))))
        }
        AbortReason::NotACounter | AbortReason::CounterOverflow => {
            unimplemented!("the simulation does not send appends yet")
        }
    }
}

/// Everything the log says, indexed for the checks.
struct Replay {
    /// The table before each position: entry `p` is the state a read at `p` must see.
    tables: Vec<Table>,
    model: RefModel,
}

impl Replay {
    fn new(log: &[(LogPos, DataEntry)], keys: &BTreeSet<String>) -> Result<Self, Violation> {
        let mut model = RefModel::new(DEDUP_WINDOW);
        let table = |model: &RefModel| -> Table {
            keys.iter()
                .map(|key| {
                    let found = pulicat_core::Key::try_from(key.as_bytes().to_vec())
                        .ok()
                        .and_then(|k| model.get(&k).cloned())
                        .map(|(version, value)| (version, value.as_bytes().to_vec()));
                    (key.clone(), found)
                })
                .collect()
        };
        let mut tables = vec![table(&model)];
        for (pos, entry) in log {
            if *pos != model.next() {
                return Err(fail(format!(
                    "the log skips from {:?} to {pos:?}",
                    model.next()
                )));
            }
            model.apply(*pos, entry);
            tables.push(table(&model));
        }
        Ok(Self { tables, model })
    }

    fn outcomes(&self, id: [u8; 16]) -> Vec<TxnOutcome> {
        self.model.applied_outcomes(&TxnId::new(id)).collect()
    }
}

fn commits(outcomes: &[TxnOutcome]) -> impl Iterator<Item = Version> + '_ {
    outcomes.iter().filter_map(|o| match o {
        TxnOutcome::Committed { version, .. } => Some(*version),
        TxnOutcome::Aborted { .. } => None,
    })
}

/// Checks the answers in `history` against the log. Returns how often the model took each path.
pub fn check_reference(
    history: &[Event],
    log: &[(LogPos, DataEntry)],
) -> Result<RefStats, Violation> {
    let keys: BTreeSet<String> = history.iter().flat_map(|e| e.keys.clone()).collect();
    let replay = Replay::new(log, &keys)?;
    let owner: BTreeMap<[u8; 16], &Event> = history
        .iter()
        .flat_map(|e| e.txn_ids.iter().map(move |id| (*id, e)))
        .collect();
    for (pos, entry) in log {
        for txn in entry.txns() {
            if !owner.contains_key(&txn.id().get()) {
                return Err(fail(format!(
                    "the log holds a transaction at {pos:?} that no client sent"
                )));
            }
        }
    }
    for event in history {
        match event.op {
            "put" => check_submit(event, &replay)?,
            "get_linearizable" | "get_at_least" => {
                check_read(event, history, log, &replay, &owner)?;
            }
            _ => {}
        }
    }
    Ok(replay.model.stats())
}

fn check_submit(event: &Event, replay: &Replay) -> Result<(), Violation> {
    let all: Vec<TxnOutcome> = event
        .txn_ids
        .iter()
        .flat_map(|id| replay.outcomes(*id))
        .collect();
    let applied = commits(&all).count();
    if applied > 1 {
        return Err(fail(format!(
            "a put by client {} at {} ms committed {applied} times: {:?}",
            event.client, event.start_ms, event.keys
        )));
    }
    match &event.outcome {
        Outcome::Committed { pos, idx } => {
            let told = Version::new(LogPos::new(*pos), u16::try_from(*idx).unwrap_or(u16::MAX));
            if !commits(&all).any(|v| v == told) {
                return Err(fail(format!(
                    "a commit at {pos}.{idx} told to client {} ({:?}, {} ms) is not in the log: the log committed {:?}",
                    event.client,
                    event.keys,
                    event.start_ms,
                    commits(&all).collect::<Vec<_>>()
                )));
            }
        }
        Outcome::Aborted(info) => {
            let told = all.iter().any(|o| match o {
                TxnOutcome::Aborted { failed_op, reason } => {
                    u32::from(failed_op.get()) == info.failed_op && abort_kind(*reason) == info.kind
                }
                TxnOutcome::Committed { .. } => false,
            });
            if !told {
                return Err(fail(format!(
                    "an abort told to client {} ({:?}, {} ms) is not what the log did: {all:?}",
                    event.client, event.keys, event.start_ms
                )));
            }
        }
        _ => {}
    }
    Ok(())
}

fn check_read(
    event: &Event,
    history: &[Event],
    log: &[(LogPos, DataEntry)],
    replay: &Replay,
    owner: &BTreeMap<[u8; 16], &Event>,
) -> Result<(), Violation> {
    let Outcome::Value { at, version, value } = &event.outcome else {
        return Ok(());
    };
    let who = format!(
        "{} of {:?} by client {} at {} ms",
        event.op, event.keys, event.client, event.start_ms
    );
    let Some(table) = usize::try_from(*at).ok().and_then(|a| replay.tables.get(a)) else {
        return Err(fail(format!(
            "{who} reflects position {at}, beyond the {} entries logged",
            log.len()
        )));
    };
    let key = event.keys.first().cloned().unwrap_or_default();
    let expected = table
        .get(&key)
        .cloned()
        .flatten()
        .map(|(v, bytes)| ((v.pos().get(), u32::from(v.idx())), bytes));
    let seen = version.zip(value.clone());
    if seen != expected {
        return Err(fail(format!(
            "{who} found {seen:?} but the log at {at} holds {expected:?}"
        )));
    }
    if let Some(floor) = event.floor
        && *at <= floor
    {
        return Err(fail(format!(
            "{who} reflects {at}, not above the {floor} it asked for"
        )));
    }
    if event.op == "get_linearizable" {
        let stale = history.iter().find(|put| {
            matches!(put.outcome, Outcome::Committed { pos, .. } if pos >= *at)
                && put.end_ms < event.start_ms
        });
        if let Some(put) = stale {
            return Err(fail(format!(
                "{who} reflects {at}, below a commit acknowledged at {} ms: {:?}",
                put.end_ms, put.outcome
            )));
        }
    }
    for (pos, entry) in log.iter().take(usize::try_from(*at).unwrap_or(usize::MAX)) {
        for txn in entry.txns() {
            if let Some(sender) = owner.get(&txn.id().get())
                && sender.start_ms > event.end_ms
            {
                return Err(fail(format!(
                    "{who} ended at {} ms but reflects the transaction at {pos:?}, sent at {} ms",
                    event.end_ms, sender.start_ms
                )));
            }
        }
    }
    Ok(())
}

/// Whether a put the client gave up on is in the log.
pub fn landed(event: &Event, log: &[(LogPos, DataEntry)]) -> bool {
    log.iter().any(|(_, entry)| {
        entry.txns().iter().any(|txn| {
            event.txn_ids.contains(&txn.id().get())
                && txn.ops().iter().any(|op| matches!(op, Op::Put { .. }))
        })
    })
}
