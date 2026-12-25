//! Incremental checks of replica answers against the reference model.
use super::ledger::{Mark, ReplicaLedger, Told};
use super::model::{Applied, RefModel, RefStats};
use super::scan::{counter_text, entry_key_of, in_scan, page_of, read_counter};
use super::{ReplicaCheck, ReplicaView, ReplicaViolationKind, ScanRow, violation};
use pulicat_core::{
    DataEntry, Instant, Key, LogPos, Op, ReadConsistency, ReplicaId, Scan, Txn, TxnId, TxnOutcome,
    Value, Version,
};
use std::collections::BTreeMap;
use std::ops::Bound;

type KeyState = Option<(Version, Value)>;

/// How the clients whose answers a watch checks use transaction ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnIds {
    /// Every transaction id is used for one transaction for the whole run, so every answer for
    /// an id must be the same outcome.
    Unique,
    /// A client may reuse an id once the dedup window has passed, and a reapplied id may get a
    /// new outcome, so the same-outcome rule does not hold and is not checked. Each answer is
    /// still checked against the reference model.
    ReusedAfterWindow,
}

/// Checks the rules on its steps below incrementally: each `check` looks only at what was added
/// to the ledger and the log since the last check that passed, and keeps what it needs from
/// before. Ledger entries must be appended in time order.
#[derive(Clone, Debug)]
pub struct ReplicaWatch {
    window: u64,
    ids: TxnIds,
    /// The end of the ledger as the last passing check saw it.
    mark: Mark,
    first: BTreeMap<TxnId, TxnOutcome>,
    /// Running maximum of committed positions, with the time each commit was told.
    commits: Vec<(Instant, LogPos)>,
    /// Per replica: running maximum of the positions its stale reads reflected, by time told.
    stale: BTreeMap<ReplicaId, Vec<(Instant, LogPos)>>,
    global: RefModel,
    /// For each key, its state after each transaction that changed it, in log order.
    keys: BTreeMap<Key, Vec<(Version, KeyState)>>,
    /// The counters Appends returned to clients, with the version of the transaction.
    returned: BTreeMap<(Key, u64), Version>,
    /// What the scans checked so far reached.
    scans: RefStats,
    /// Per replica: its reference model, and the position at which the state last agreed.
    views: BTreeMap<ReplicaId, (RefModel, Option<LogPos>)>,
}

impl ReplicaWatch {
    pub fn new(window: u64, ids: TxnIds) -> Self {
        Self {
            window,
            ids,
            mark: Mark::default(),
            first: BTreeMap::new(),
            commits: Vec::new(),
            stale: BTreeMap::new(),
            global: RefModel::new(window),
            keys: BTreeMap::new(),
            returned: BTreeMap::new(),
            scans: RefStats::default(),
            views: BTreeMap::new(),
        }
    }
    /// The reference model over the whole log seen so far.
    pub fn model(&self) -> &RefModel {
        &self.global
    }
    /// What the model and the checked scans reached.
    pub fn stats(&self) -> RefStats {
        let mut stats = self.global.stats();
        stats.add(&self.scans);
        stats
    }

    /// Checks `views`, the log's new entries, and the answers `ledger` recorded since the last
    /// check that passed, against every rule of the steps below, in order. `log` must hold the
    /// whole committed log.
    pub fn check(
        &mut self,
        log: &[(LogPos, DataEntry)],
        views: &[ReplicaView],
        ledger: &ReplicaLedger,
    ) -> ReplicaCheck {
        let told = ledger.since(self.mark);
        self.against_model(log, views, &told)?;
        if self.ids == TxnIds::Unique {
            self.outcomes(&told)?;
        }
        self.linearizable(&told)?;
        Self::at_least(&told)?;
        self.stale(&told)?;
        self.mark = ledger.mark();
        Ok(())
    }

    /// Every answer told for one transaction id, through any replica, is the same outcome.
    fn outcomes(&mut self, told: &Told<'_>) -> ReplicaCheck {
        for t in told.txns {
            match self.first.get(&t.txn) {
                Some(first) if *first != t.outcome => {
                    return Err(violation(
                        ReplicaViolationKind::OutcomeDisagrees,
                        Some(t.replica),
                        None,
                    ));
                }
                Some(_) => {}
                None => {
                    self.first.insert(t.txn, t.outcome.clone());
                }
            }
        }
        Ok(())
    }

    /// A linearizable read reflects every transaction acknowledged before the read started.
    ///
    /// For a read started at `t`, take every transaction told `Committed` at a time before `t`.
    /// The read's position must be above the position of each one's version, so the read's
    /// state includes it. Each key's answer is also checked against the reference model's state
    /// at that position, so for every key read the answer is the value of the last write to it
    /// that had been acknowledged before `t`, or of a later one. The rule is about
    /// acknowledgements, not about which keys the transaction wrote, so a read of other keys is
    /// held to it too.
    fn linearizable(&mut self, told: &Told<'_>) -> ReplicaCheck {
        for t in told.txns {
            if let TxnOutcome::Committed { version: v, .. } = t.outcome {
                let high = self.commits.last().map_or(v.pos(), |c| c.1.max(v.pos()));
                self.commits.push((t.at, high));
            }
        }
        for (r, _) in &told.reads {
            if r.consistency != ReadConsistency::Linearizable {
                continue;
            }
            let n = self.commits.partition_point(|(at, _)| *at < r.started);
            let acked = n.checked_sub(1).and_then(|i| self.commits.get(i));
            if let Some((_, pos)) = acked
                && r.at <= *pos
            {
                return Err(violation(
                    ReplicaViolationKind::MissedAck,
                    Some(r.replica),
                    Some(*pos),
                ));
            }
        }
        Ok(())
    }

    /// An at-least read reflects a state at a position above the one it asked for.
    fn at_least(told: &Told<'_>) -> ReplicaCheck {
        for (r, _) in &told.reads {
            if let ReadConsistency::AtLeast(pos) = r.consistency
                && r.at <= pos
            {
                return Err(violation(
                    ReplicaViolationKind::BehindRequested,
                    Some(r.replica),
                    Some(pos),
                ));
            }
        }
        Ok(())
    }

    /// A stale read of one replica incarnation never reflects a lower position than a stale
    /// read of the same replica that was told before it started.
    fn stale(&mut self, told: &Told<'_>) -> ReplicaCheck {
        for (r, _) in &told.reads {
            if r.consistency != ReadConsistency::Stale {
                continue;
            }
            let earlier = self.stale.entry(r.replica).or_default();
            let n = earlier.partition_point(|(at, _)| *at < r.started);
            let high = n.checked_sub(1).and_then(|i| earlier.get(i));
            if let Some((_, pos)) = high
                && r.at < *pos
            {
                return Err(violation(
                    ReplicaViolationKind::WentBackwards,
                    Some(r.replica),
                    Some(r.at),
                ));
            }
            let top = earlier.last().map_or(r.at, |e| e.1.max(r.at));
            earlier.push((r.told, top));
        }
        Ok(())
    }

    /// The state of `key` with every entry below `at` applied.
    fn key_at(&self, key: &Key, at: LogPos) -> KeyState {
        let history = self.keys.get(key)?;
        let n = history.partition_point(|(v, _)| v.pos() < at);
        n.checked_sub(1)
            .and_then(|i| history.get(i))
            .and_then(|(_, state)| state.clone())
    }

    /// The state of `key` just before the transaction at `version` ran (`after` false), or just
    /// after it (`after` true).
    fn key_around(&self, key: &Key, version: Version, after: bool) -> KeyState {
        let history = self.keys.get(key)?;
        let n = history.partition_point(|(v, _)| if after { *v <= version } else { *v < version });
        n.checked_sub(1)
            .and_then(|i| history.get(i))
            .and_then(|(_, state)| state.clone())
    }

    /// The page the reference gives `scan` at position `at`.
    fn page_at(&self, scan: &Scan, at: LogPos) -> (Vec<ScanRow>, Option<Key>) {
        let first = Key::try_from(scan.prefix().as_bytes().to_vec()).ok();
        let from = first.as_ref().map_or(Bound::Unbounded, Bound::Included);
        let rows = (self.keys.range::<Key, _>((from, Bound::Unbounded)))
            .take_while(|(key, _)| key.as_bytes().starts_with(scan.prefix().as_bytes()))
            .filter(|(key, _)| in_scan(scan, key))
            .filter_map(|(key, _)| {
                let (version, value) = self.key_at(key, at)?;
                Some((key.clone(), version, value))
            });
        page_of(rows, scan.limit().get())
    }

    /// Takes the log's new entries into the reference model, and checks each committed Append
    /// against the writes the model made.
    fn advance(&mut self, log: &[(LogPos, DataEntry)]) -> ReplicaCheck {
        while let Some((pos, entry)) = usize::try_from(self.global.next().get())
            .ok()
            .and_then(|i| log.get(i))
        {
            let Applied { outcomes, writes } = self.global.apply(*pos, entry);
            for (version, key, value) in writes {
                let state = value.map(|v| (version, v));
                let history = self.keys.entry(key).or_default();
                if history.last().is_none_or(|(_, last)| *last != state) {
                    history.push((version, state));
                }
            }
            for (i, (txn, outcome)) in entry.txns().iter().zip(&outcomes).enumerate() {
                let fresh = Version::new(*pos, u16::try_from(i).unwrap_or(u16::MAX));
                if let TxnOutcome::Committed { version, counters } = outcome
                    && *version == fresh
                {
                    self.appends_hold(txn, *version, counters)?;
                }
            }
        }
        Ok(())
    }

    /// A transaction committed at `version` with `counters`: each Append took its counter from
    /// the counter before it, by `n`, upward only; its entry key was absent before and holds
    /// the Append's value and the version after; and the counter key holds the new counter.
    fn appends_hold(&self, txn: &Txn, version: Version, counters: &[u64]) -> ReplicaCheck {
        let bad = || violation(ReplicaViolationKind::BadCounter, None, Some(version.pos()));
        let appends = txn.ops().iter().filter_map(|op| match op {
            Op::Append {
                key,
                value,
                n,
                also,
                put_if,
            } => Some((key.as_key(), value, n.get(), also, put_if)),
            _ => None,
        });
        let wanted: usize = appends.clone().map(|a| a.3.len().saturating_add(1)).sum();
        if wanted != counters.len() {
            return Err(bad());
        }
        let after = |k: &Key| self.key_around(k, version, true);
        let mut returned = counters.iter();
        let moved = |key: &Key, n: u64, counter: u64| {
            let old = match self.key_around(key, version, false) {
                None => Some(0),
                Some((_, v)) => read_counter(&v),
            };
            old.is_some_and(|old| old < counter && old.checked_add(n) == Some(counter))
                && after(key) == Some((version, counter_text(counter)))
        };
        for (key, value, n, also, put_if) in appends {
            let counter = *returned.next().ok_or_else(bad)?;
            let entry = entry_key_of(key, counter);
            let entry_new = self.key_around(&entry, version, false).is_none();
            let entry_kept = after(&entry) == Some((version, value.clone()));
            let also_ok = also.iter().all(|(extra, m)| {
                returned
                    .next()
                    .is_some_and(|c| moved(extra.as_key(), m.get(), *c))
            });
            let put_if_ok = put_if
                .iter()
                .all(|p| after(&p.key) == Some((version, p.value.clone())));
            if !(moved(key, n, counter) && entry_new && entry_kept && also_ok && put_if_ok) {
                return Err(bad());
            }
        }
        Ok(())
    }

    /// Each counter an Append returned to a client was returned for one transaction only.
    fn returned_once(&mut self, told: &Told<'_>, log: &[(LogPos, DataEntry)]) -> ReplicaCheck {
        for t in told.txns {
            let TxnOutcome::Committed { version, counters } = &t.outcome else {
                continue;
            };
            let txn = usize::try_from(version.pos().get())
                .ok()
                .and_then(|i| log.get(i))
                .and_then(|(_, e)| e.txns().get(usize::from(version.idx())))
                .filter(|txn| txn.id() == t.txn);
            let Some(txn) = txn else {
                return Err(violation(
                    ReplicaViolationKind::BadCounter,
                    Some(t.replica),
                    Some(version.pos()),
                ));
            };
            // Only an Append's own counters never repeat: a Put can set an `also` counter back.
            let mut rest = counters.iter();
            let mut own = Vec::new();
            for op in txn.ops() {
                if let Op::Append { key, also, .. } = op {
                    own.extend(rest.next().map(|c| (key.as_key(), c)));
                    rest.by_ref().take(also.len()).for_each(drop);
                }
            }
            for (key, counter) in own {
                let earlier = self.returned.insert((key.clone(), *counter), *version);
                if earlier.is_some_and(|v| v != *version) {
                    return Err(violation(
                        ReplicaViolationKind::BadCounter,
                        Some(t.replica),
                        Some(version.pos()),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Compares every replica, and every answer in `told`, with the reference model of `log`,
    /// which must hold the whole committed log. Replicas are compared only if they are new or
    /// changed.
    fn against_model(
        &mut self,
        log: &[(LogPos, DataEntry)],
        views: &[ReplicaView],
        told: &Told<'_>,
    ) -> ReplicaCheck {
        self.advance(log)?;
        self.views
            .retain(|id, _| views.iter().any(|v| v.replica == *id));
        for view in views {
            let applied = view.state.applied();
            let (model, agreed) = self
                .views
                .entry(view.replica)
                .or_insert_with(|| (RefModel::new(self.window), None));
            while model.next() < applied {
                let entry = usize::try_from(model.next().get())
                    .ok()
                    .and_then(|i| log.get(i));
                let Some((pos, entry)) = entry else {
                    break;
                };
                model.apply(*pos, entry);
            }
            if *agreed != Some(applied) {
                if model.next() != applied || !model.agrees(view.state) {
                    return Err(violation(
                        ReplicaViolationKind::ModelMismatch,
                        Some(view.replica),
                        Some(applied),
                    ));
                }
                *agreed = Some(applied);
            }
        }
        for t in told.txns {
            if !self.global.applied_outcomes(&t.txn).any(|o| o == t.outcome) {
                return Err(violation(
                    ReplicaViolationKind::ModelMismatch,
                    Some(t.replica),
                    None,
                ));
            }
        }
        self.returned_once(told, log)?;
        for &(r, page) in &told.reads {
            let wrong = match page {
                Some(page) => {
                    let expected = self.page_at(&page.scan, r.at);
                    let same = expected.0 == page.items && expected.1 == page.cursor;
                    if same {
                        self.scans.note_scan(r.consistency, page);
                    }
                    r.at > self.global.next() || !same
                }
                None => {
                    r.at > self.global.next()
                        || r.keys.len() != r.found.len()
                        || r.keys
                            .iter()
                            .zip(&r.found)
                            .any(|(k, f)| self.key_at(k, r.at) != *f)
                }
            };
            if wrong {
                return Err(violation(
                    ReplicaViolationKind::ModelMismatch,
                    Some(r.replica),
                    Some(r.at),
                ));
            }
        }
        Ok(())
    }
}
