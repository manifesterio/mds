//! Random logs applied with `KvState` and with the naive `RefModel`, compared after every entry.
use pulicat_core::{
    BatchId, Condition, DataEntry, Instant, Key, KvBug, KvState, LogPos, NotNext, Op, ReplicaId,
    Txn, TxnId, Value, Version,
};
use pulicat_sim::{
    RefModel, RefStats, ReplicaLedger, ReplicaSnapshot, ReplicaView, Rng, TxnTold,
    commits_at_most_once, matches_reference,
};

/// Seeds per sweep: the `SIM_SEEDS` environment variable, or 100.
fn seed_count() -> u64 {
    std::env::var("SIM_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(100)
}

#[derive(Debug)]
struct Fail {
    pos: u64,
    what: &'static str,
}

struct Run {
    stats: RefStats,
    not_next: u64,
}

struct Gen {
    rng: Rng,
    keys: u64,
    ids: Vec<TxnId>,
}

impl Gen {
    fn key(k: u64) -> Key {
        Key::try_from(vec![u8::try_from(k).unwrap_or(0)]).unwrap()
    }

    fn txn_id(&mut self) -> TxnId {
        let recent = self.rng.chance(500_000);
        if !self.ids.is_empty() && self.rng.chance(150_000) {
            let len = self.ids.len() as u64;
            let span = if recent { len.min(8) } else { len };
            let back = usize::try_from(self.rng.below(span)).unwrap();
            return self.ids[self.ids.len() - 1 - back];
        }
        let mut raw = [0; 16];
        raw[..8].copy_from_slice(&(self.ids.len() as u64).to_le_bytes());
        raw[8] = 1;
        // Fresh ids are numbered by how many fresh ids exist, so they never collide.
        let id = TxnId::new(raw);
        self.ids.push(id);
        id
    }

    fn cond(
        &mut self,
        model: &RefModel,
        pos: u64,
        key: &Key,
        allow_none: bool,
    ) -> Option<Condition> {
        let pick = self.rng.below(if allow_none { 5 } else { 3 });
        match if allow_none { pick } else { pick + 2 } {
            0 | 1 => None,
            2 => Some(Condition::Exists),
            3 => Some(Condition::NotExists),
            _ => {
                let current = model.state().get(key).map(|e| e.0);
                Some(Condition::VersionEq(match current {
                    Some(v) if self.rng.chance(600_000) => v,
                    _ => Version::new(
                        LogPos::new(self.rng.below(pos + 1)),
                        u16::try_from(self.rng.below(4)).unwrap(),
                    ),
                }))
            }
        }
    }

    fn txn(&mut self, model: &RefModel, pos: u64) -> Txn {
        let id = self.txn_id();
        let mut chosen: Vec<u64> = Vec::new();
        let want = self.rng.range(1, self.keys.min(4));
        while (chosen.len() as u64) < want {
            let k = self.rng.below(self.keys);
            if !chosen.contains(&k) {
                chosen.push(k);
            }
        }
        let ops = chosen
            .into_iter()
            .map(|k| {
                let key = Self::key(k);
                match self.rng.below(3) {
                    0 => Op::Put {
                        cond: self.cond(model, pos, &key, true),
                        value: Value::try_from(vec![u8::try_from(self.rng.below(256)).unwrap()])
                            .unwrap(),
                        key,
                    },
                    1 => Op::Delete {
                        cond: self.cond(model, pos, &key, true),
                        key,
                    },
                    _ => Op::Check {
                        cond: self.cond(model, pos, &key, false).unwrap(),
                        key,
                    },
                }
            })
            .collect();
        Txn::new(id, ops).unwrap()
    }

    fn entry(&mut self, model: &RefModel, pos: u64) -> DataEntry {
        let n = self.rng.range(1, 8);
        let txns = (0..n).map(|_| self.txn(model, pos)).collect();
        DataEntry::new(BatchId::new(ReplicaId::new(1), pos), txns).unwrap()
    }
}

fn run_seed(seed: u64, bug: Option<KvBug>) -> Result<Run, Fail> {
    let mut rng = Rng::new(seed);
    let window = rng.range(8, 64);
    let keys = rng.range(2, 6);
    let entries = rng.range(30, 150);
    let mut kv = KvState::new(window);
    if let Some(bug) = bug {
        kv = kv.with_bug(bug);
    }
    let mut model = RefModel::new(window);
    let mut g = Gen {
        rng,
        keys,
        ids: Vec::new(),
    };
    let replica = ReplicaId::new(1);
    let (mut log, mut ledger, mut not_next) = (Vec::new(), ReplicaLedger::new(), 0);
    for pos in 0..entries {
        let entry = g.entry(&model, pos);
        if g.rng.chance(50_000) {
            let wrong = if pos > 0 && g.rng.chance(500_000) {
                pos - 1
            } else {
                pos + 1
            };
            let expected = NotNext {
                expected: LogPos::new(pos),
            };
            if kv.apply_entry(LogPos::new(wrong), &entry) != Err(expected) {
                return Err(Fail {
                    pos,
                    what: "wrong position accepted",
                });
            }
            not_next += 1;
        }
        let at = LogPos::new(pos);
        let got = kv.apply_entry(at, &entry).map_err(|_| Fail {
            pos,
            what: "right position refused",
        })?;
        if got != model.apply(at, &entry) {
            return Err(Fail {
                pos,
                what: "outcomes differ",
            });
        }
        if !model.agrees(&kv) {
            return Err(Fail {
                pos,
                what: "state differs",
            });
        }
        for (txn, outcome) in entry.txns().iter().zip(got) {
            ledger.txn_told(TxnTold {
                replica,
                txn: txn.id(),
                outcome,
                at: Instant::new(pos),
            });
        }
        log.push((at, entry));
    }
    let mut snapshot = ReplicaSnapshot::new(&log, window);
    snapshot.add_view(ReplicaView {
        replica,
        state: &kv,
    });
    matches_reference(&snapshot, &ledger).map_err(|_| Fail {
        pos: entries,
        what: "matches_reference",
    })?;
    commits_at_most_once(&snapshot, &ledger).map_err(|_| Fail {
        pos: entries,
        what: "commits_at_most_once",
    })?;
    Ok(Run {
        stats: model.stats(),
        not_next,
    })
}

#[test]
fn kv_matches_reference() {
    let n = seed_count();
    let mut total = RefStats::default();
    let mut not_next = 0;
    let mut mismatches = 0;
    for seed in 0..n {
        match run_seed(seed, None) {
            Ok(run) => {
                total.add(&run.stats);
                not_next += run.not_next;
            }
            Err(f) => {
                mismatches += 1;
                eprintln!("seed {seed}: {f:?}");
            }
        }
    }
    eprintln!("kv sweep: {n} seeds, {mismatches} mismatches");
    eprintln!("coverage: {total:?} not_next={not_next}");
    assert_eq!(mismatches, 0);
    let counts = [
        total.commits,
        total.key_exists,
        total.key_missing,
        total.version_mismatch,
        total.dup_same_entry,
        total.dup_earlier_entry,
        total.reapplied_after_expiry,
        total.delete_missing,
        total.checks,
        not_next,
    ];
    assert!(counts.iter().all(|c| *c > 0), "a case was never reached");
}

fn planted_sweep(name: &str, bug: KvBug) {
    let n = seed_count();
    let hits: Vec<(u64, Fail)> = (0..n)
        .filter_map(|s| run_seed(s, Some(bug)).err().map(|f| (s, f)))
        .collect();
    eprintln!(
        "{name}: caught in {} of {n} seeds ({}/10000)",
        hits.len(),
        hits.len() as u64 * 10_000 / n
    );
    let (seed, fail) = hits.first().expect("bug not caught");
    eprintln!("{name}: first seed={seed} pos={} {}", fail.pos, fail.what);
    let again = run_seed(*seed, Some(bug)).err().expect("not reproduced");
    assert_eq!((again.pos, again.what), (fail.pos, fail.what));
}

#[test]
fn stale_conditions_are_caught() {
    planted_sweep("stale-conditions", KvBug::StaleConditions);
}

#[test]
fn partial_writes_are_caught() {
    planted_sweep("keep-partial-writes", KvBug::KeepPartialWrites);
}

#[test]
fn skipped_dedup_is_caught() {
    planted_sweep("skip-dedup", KvBug::SkipDedup);
}
