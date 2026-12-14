//! Random logs applied with `KvState` and with the naive `RefModel`, compared after every entry.
#![allow(clippy::too_many_lines)]
use pulicat_core::{
    BatchId, Condition, CounterKey, DataEntry, Instant, Key, KvBug, KvState, LogPos, NotNext, Op,
    PutIf, ReadConsistency, ReplicaId, Scan, ScanLimit, ScanPrefix, Txn, TxnError, TxnId, Value,
    Version,
};
use pulicat_sim::{
    ReadTold, RefModel, RefStats, ReplicaLedger, ReplicaSnapshot, ReplicaView, ReplicaWatch, Rng,
    ScanPage, TxnTold, commits_at_most_once, matches_reference, random_scan,
};
use std::num::NonZeroU64;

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
    refused_overlap: u64,
    refused_duplicate: u64,
}

/// Keys beyond the scanned ones, which `also` and `put_if` reach as often as the others.
const SIDE_KEYS: u64 = 3;

struct Gen {
    rng: Rng,
    keys: u64,
    /// Every transaction made so far, so a retry can send one again.
    sent: Vec<Txn>,
    fresh: u64,
    /// Counters go huge and near the top of `u64` in these seeds.
    wild: bool,
    /// Appends carry large values in these seeds, so scan pages reach the byte limit.
    fat: bool,
    /// The step of the large Appends of a wild seed.
    big_n: u64,
    refused_overlap: u64,
    refused_duplicate: u64,
    /// A transaction that had to be refused was accepted.
    accepted_bad: bool,
}

/// One in 32 seeds is wild, and one in 32 is fat: a bug that fires only there fires in about 3%.
fn is_wild(seed: u64) -> bool {
    seed % 32 == 5
}

fn is_fat(seed: u64) -> bool {
    seed % 32 == 21
}

impl Gen {
    fn key(k: u64) -> Key {
        Key::try_from(vec![u8::try_from(k).unwrap_or(0)]).unwrap()
    }

    fn text(counter: u64) -> Value {
        Value::try_from(format!("{counter:020}").into_bytes()).unwrap()
    }

    fn entry_key(k: u64, counter: u64) -> Key {
        let mut bytes = vec![u8::try_from(k).unwrap_or(0), b'/'];
        bytes.extend(format!("{counter:020}").bytes());
        Key::try_from(bytes).unwrap()
    }

    fn fresh_id(&mut self) -> TxnId {
        let mut raw = [0; 16];
        raw[..8].copy_from_slice(&self.fresh.to_le_bytes());
        raw[8] = 1;
        // Fresh ids are numbered by how many fresh ids exist, so they never collide.
        self.fresh += 1;
        TxnId::new(raw)
    }

    /// The value of a Put: often a counter, sometimes near the top of `u64` or not a counter.
    fn put_value(&mut self) -> Value {
        let top = if self.wild {
            u64::MAX - self.rng.below(6)
        } else {
            self.rng.range(1, 40)
        };
        let big = self.big_n.saturating_mul(self.rng.range(1, 3));
        match self.rng.below(100) {
            0..=24 => Value::try_from(vec![u8::try_from(self.rng.below(256)).unwrap()]).unwrap(),
            25..=59 => Self::text(self.rng.range(1, 40)),
            60..=79 => Self::text(if self.wild && self.rng.chance(500_000) {
                big
            } else {
                top
            }),
            80..=84 => Value::try_from(b"99999999999999999999".to_vec()).unwrap(),
            85..=89 => Value::try_from(b"0000000000000000000a".to_vec()).unwrap(),
            90..=94 => Value::try_from(b"3".to_vec()).unwrap(),
            _ => Value::try_from(Vec::new()).unwrap(),
        }
    }

    fn step(&mut self) -> u64 {
        let pick = self.rng.below(100);
        if self.wild && pick < 35 {
            self.big_n
        } else if pick < 55 || self.wild && pick < 65 {
            1
        } else if pick < 90 {
            self.rng.range(2, 4)
        } else {
            self.rng.range(5, 1000)
        }
    }

    fn append(&mut self, k: u64) -> Op {
        self.append_with(k, &[], &[])
    }

    /// An Append on key `k` that also adds to the counters `also`, and writes the keys of
    /// `put_if` if their conditions hold.
    fn append_with(&mut self, k: u64, also: &[u64], put_if: &[(Key, Condition)]) -> Op {
        let len = if self.fat { 60_000 } else { 1 };
        let counter = |k: u64| CounterKey::try_from(vec![u8::try_from(k).unwrap_or(0)]).unwrap();
        let also = also
            .iter()
            .map(|c| (counter(*c), NonZeroU64::new(self.step()).unwrap()))
            .collect();
        let put_if = put_if
            .iter()
            .map(|(key, cond)| PutIf {
                key: key.clone(),
                cond: *cond,
                value: self.put_value(),
            })
            .collect();
        Op::Append {
            key: counter(k),
            value: Value::try_from(vec![u8::try_from(k).unwrap_or(0); len]).unwrap(),
            n: NonZeroU64::new(self.step()).unwrap(),
            also,
            put_if,
        }
    }

    fn take(&mut self, free: &mut Vec<u64>) -> Option<u64> {
        let last = u64::try_from(free.len()).ok()?.checked_sub(1)?;
        Some(free.swap_remove(usize::try_from(self.rng.below(last + 1)).ok()?))
    }

    /// The condition of a `put_if` on `key`; in a wild seed a stale version is often one that
    /// the log never reaches.
    fn put_cond(&mut self, model: &RefModel, pos: u64, key: &Key) -> Condition {
        match self.cond(model, pos, key, false) {
            Some(Condition::VersionEq(_)) if self.wild && self.rng.chance(400_000) => {
                Condition::VersionEq(Version::new(LogPos::new(self.big_n), 0))
            }
            Some(cond) => cond,
            None => Condition::Exists,
        }
    }

    /// An Append on `k` that in a fair share of cases adds to other counters and writes other
    /// keys on a condition, all taken from `free`.
    fn rich_append(&mut self, model: &RefModel, pos: u64, k: u64, free: &mut Vec<u64>) -> Op {
        let (mut also, mut put_if) = (Vec::new(), Vec::new());
        if self.rng.chance(350_000) {
            let kind = self.rng.below(3);
            for _ in 0..if kind == 1 { 0 } else { self.rng.range(1, 3) } {
                also.extend(self.take(free));
            }
            for _ in 0..if kind == 0 { 0 } else { self.rng.range(1, 2) } {
                if let Some(j) = self.take(free) {
                    let key = Self::key(j);
                    put_if.push((key.clone(), self.put_cond(model, pos, &key)));
                }
            }
        }
        self.append_with(k, &also, &put_if)
    }

    /// A transaction that `Txn::new` must refuse: it is counted, and sent nowhere.
    fn refused(&mut self) {
        let k = self.rng.below(self.keys);
        let key = Self::key(k);
        let j = (k + 1) % self.keys;
        let put = |key: Key| Op::Put {
            key,
            value: Self::text(1),
            cond: None,
        };
        let (ops, want) = if self.rng.chance(400_000) {
            match self.rng.below(7) {
                0 => (vec![self.append_with(k, &[k], &[])], TxnError::DuplicateKey),
                1 => (
                    vec![self.append_with(k, &[j, j], &[])],
                    TxnError::DuplicateKey,
                ),
                2 => (
                    vec![self.append_with(k, &[j], &[]), put(Self::key(j))],
                    TxnError::DuplicateKey,
                ),
                3 => {
                    let ops = vec![
                        self.append_with(k, &[], &[(Self::key(j), Condition::Exists)]),
                        put(Self::key(j)),
                    ];
                    (ops, TxnError::AppendOverlap)
                }
                4 => {
                    let both = [
                        (Self::key(j), Condition::Exists),
                        (Self::key(j), Condition::Exists),
                    ];
                    (
                        vec![self.append_with(k, &[], &both)],
                        TxnError::AppendOverlap,
                    )
                }
                5 => {
                    let under = Key::try_from([key.as_bytes(), b"/x"].concat()).unwrap();
                    let at = [(under, Condition::NotExists)];
                    (vec![self.append_with(k, &[], &at)], TxnError::AppendOverlap)
                }
                _ => {
                    let under = Self::entry_key(j, 1);
                    let ops = vec![self.append_with(k, &[j], &[]), put(under)];
                    (ops, TxnError::AppendOverlap)
                }
            }
        } else if self.rng.chance(500_000) {
            let under = if self.rng.chance(500_000) {
                Self::entry_key(k, self.rng.range(1, 6))
            } else {
                Key::try_from([key.as_bytes(), b"/x"].concat()).unwrap()
            };
            let other = if self.rng.chance(500_000) {
                Op::Put {
                    key: under,
                    value: Self::text(1),
                    cond: None,
                }
            } else {
                Op::Check {
                    key: under,
                    cond: Condition::Exists,
                }
            };
            (vec![self.append(k), other], TxnError::AppendOverlap)
        } else {
            (vec![self.append(k), self.append(k)], TxnError::DuplicateKey)
        };
        let id = self.fresh_id();
        match Txn::new(id, ops) {
            Err(e) if e == want => {
                if want == TxnError::AppendOverlap {
                    self.refused_overlap += 1;
                } else {
                    self.refused_duplicate += 1;
                }
            }
            _ => self.accepted_bad = true,
        }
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
                let current = model.get(key).map(|e| e.0);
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
        if self.rng.chance(20_000) {
            self.refused();
        }
        let mut id = None;
        if !self.sent.is_empty() && self.rng.chance(150_000) {
            let len = self.sent.len() as u64;
            let span = if self.rng.chance(500_000) {
                len.min(8)
            } else {
                len
            };
            let back = usize::try_from(self.rng.below(span)).unwrap();
            let old = self.sent[self.sent.len() - 1 - back].clone();
            if self.rng.chance(600_000) {
                return old;
            }
            id = Some(old.id());
        }
        let id = id.unwrap_or_else(|| self.fresh_id());
        let mut chosen: Vec<u64> = Vec::new();
        let want = self.rng.range(1, self.keys.min(4));
        while (chosen.len() as u64) < want {
            let k = self.rng.below(self.keys + SIDE_KEYS);
            if !chosen.contains(&k) {
                chosen.push(k);
            }
        }
        let mut free: Vec<u64> = (0..self.keys + SIDE_KEYS)
            .filter(|k| !chosen.contains(k))
            .collect();
        let mut ops: Vec<Op> = chosen
            .into_iter()
            .map(|k| {
                let key = Self::key(k);
                match self.rng.below(100) {
                    0..=19 => Op::Put {
                        cond: self.cond(model, pos, &key, true),
                        value: self.put_value(),
                        key,
                    },
                    20..=34 => Op::Delete {
                        cond: self.cond(model, pos, &key, true),
                        key,
                    },
                    35..=49 => Op::Check {
                        cond: self.cond(model, pos, &key, false).unwrap(),
                        key,
                    },
                    _ => self.rich_append(model, pos, k, &mut free),
                }
            })
            .collect();
        if self.rng.chance(60_000) {
            // An entry key that may be taken before an Append reaches it.
            let k = self.rng.below(self.keys);
            let counter = if self.wild && self.rng.chance(500_000) {
                self.big_n.saturating_mul(self.rng.range(1, 3))
            } else {
                self.rng.range(1, 8)
            };
            let key = Self::entry_key(k, counter);
            let clear = ops.iter().all(|op| match op {
                Op::Append { key: a, also, .. } => {
                    a.as_key() != &Self::key(k)
                        && also.iter().all(|(c, _)| c.as_key() != &Self::key(k))
                }
                _ => true,
            });
            if clear {
                ops.push(if self.rng.chance(700_000) {
                    Op::Put {
                        key,
                        value: Self::text(1),
                        cond: None,
                    }
                } else {
                    Op::Check {
                        key,
                        cond: Condition::NotExists,
                    }
                });
            }
        }
        let txn = Txn::new(id, ops).unwrap();
        self.sent.push(txn.clone());
        txn
    }

    fn entry(&mut self, model: &RefModel, pos: u64) -> DataEntry {
        let n = self.rng.range(1, 8);
        let txns = (0..n).map(|_| self.txn(model, pos)).collect();
        DataEntry::new(BatchId::new(ReplicaId::new(1), pos), txns).unwrap()
    }
}

/// Sometimes sets the limit to the number of rows the scan lists, so the page ends exactly at
/// the last key.
fn exact_limit(rng: &mut Rng, model: &RefModel, scan: Scan) -> Scan {
    if !rng.chance(250_000) {
        return scan;
    }
    let all = ScanLimit::try_from(1000).unwrap();
    let wide = Scan::new(scan.prefix().clone(), scan.start().cloned(), all).unwrap();
    let rows = u32::try_from(model.scan(&wide).0.len()).unwrap_or(0);
    match ScanLimit::try_from(rows) {
        Ok(limit) => Scan::new(scan.prefix().clone(), scan.start().cloned(), limit).unwrap(),
        Err(_) => scan,
    }
}

/// Scans the table a few times, as a stale read: each page must equal the model's, and is
/// recorded for the checks over the whole run.
fn scan_step(
    rng: &mut Rng,
    alphabet: &[u8],
    resume: &mut Option<(ScanPrefix, Key)>,
    (kv, model): (&KvState, &RefModel),
    ledger: &mut ReplicaLedger,
    pos: u64,
) -> Result<(), Fail> {
    for _ in 0..rng.range(1, 3) {
        let scan = random_scan(rng, alphabet, resume.as_ref().map(|(p, c)| (p, c)));
        let scan = exact_limit(rng, model, scan);
        let (items, cursor) = kv.scan(&scan);
        if (items.clone(), cursor.clone()) != model.scan(&scan) {
            return Err(Fail {
                pos,
                what: "scan differs",
            });
        }
        *resume = cursor.clone().map(|c| (scan.prefix().clone(), c));
        let now = Instant::new(pos);
        let told = ReadTold {
            replica: ReplicaId::new(1),
            consistency: ReadConsistency::Stale,
            started: now,
            told: now,
            at: kv.applied(),
            keys: Vec::new(),
            found: Vec::new(),
        };
        let page = ScanPage {
            scan,
            items,
            cursor,
        };
        ledger.scan_told(told, page);
    }
    Ok(())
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
    let big_n = (1 << 33) + rng.below(1 << 20);
    let mut g = Gen {
        rng,
        keys,
        sent: Vec::new(),
        fresh: 0,
        wild: is_wild(seed),
        fat: is_fat(seed),
        big_n,
        refused_overlap: 0,
        refused_duplicate: 0,
        accepted_bad: false,
    };
    let alphabet: Vec<u8> = (0..keys).map(|k| u8::try_from(k).unwrap_or(0)).collect();
    let mut resume: Option<(ScanPrefix, Key)> = None;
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
        if g.accepted_bad {
            return Err(Fail {
                pos,
                what: "a refused txn was accepted",
            });
        }
        if g.rng.chance(250_000) {
            scan_step(
                &mut g.rng,
                &alphabet,
                &mut resume,
                (&kv, &model),
                &mut ledger,
                pos,
            )?;
        }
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
    let mut watch = ReplicaWatch::new(window);
    let view = ReplicaView {
        replica,
        state: &kv,
    };
    watch
        .against_model(&log, &[view], &ledger)
        .and_then(|()| watch.stale(&ledger))
        .map_err(|_| Fail {
            pos: entries,
            what: "against_model",
        })?;
    Ok(Run {
        stats: watch.stats(),
        not_next,
        refused_overlap: g.refused_overlap,
        refused_duplicate: g.refused_duplicate,
    })
}

#[test]
fn kv_matches_reference() {
    let n = seed_count();
    let mut total = RefStats::default();
    let mut not_next = 0;
    let (mut overlap, mut duplicate) = (0, 0);
    let mut mismatches = 0;
    for seed in 0..n {
        match run_seed(seed, None) {
            Ok(run) => {
                total.add(&run.stats);
                not_next += run.not_next;
                overlap += run.refused_overlap;
                duplicate += run.refused_duplicate;
            }
            Err(f) => {
                mismatches += 1;
                eprintln!("seed {seed}: {f:?}");
            }
        }
    }
    eprintln!("kv sweep: {n} seeds, {mismatches} mismatches");
    eprintln!(
        "coverage: {total:?} not_next={not_next} refused_overlap={overlap} refused_duplicate={duplicate}"
    );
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
        total.also_commits,
        total.put_if_commits,
        not_next,
    ];
    assert!(counts.iter().all(|c| *c > 0), "a case was never reached");
    if n >= 200 {
        let rare = [
            ("appends", total.appends),
            ("multi append", total.multi_append),
            ("same entry appends", total.same_entry_appends),
            ("append retry", total.append_retry),
            ("not a counter", total.not_a_counter),
            ("digits above max", total.digits_above_max),
            ("counter overflow", total.counter_overflow),
            ("counter at max", total.counter_at_max),
            ("entry exists", total.entry_exists),
            ("entry exists, no counter", total.entry_exists_no_counter),
            ("abort by an also counter", total.also_aborts),
            ("abort by a put_if condition", total.put_if_aborts),
            ("refused overlap", overlap),
            ("refused duplicate", duplicate),
            ("scans", total.scans_stale),
            ("scan empty prefix", total.scan_empty_prefix),
            ("scan from", total.scan_from),
            ("scan after", total.scan_after),
            ("scan cursor", total.scan_cursor),
            ("scan limit exact", total.scan_limit_exact),
            ("scan byte cut", total.scan_byte_cut),
            ("scan empty", total.scan_empty),
        ];
        for (name, v) in rare {
            assert!(v > 0, "no coverage: {name}");
        }
    }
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

#[test]
fn append_step_of_one_is_caught() {
    planted_sweep("append-steps-one", KvBug::AppendStepsOne);
}

#[test]
fn append_overwriting_an_entry_is_caught() {
    planted_sweep("append-overwrites", KvBug::AppendOverwrites);
}

#[test]
fn scan_dropping_the_cut_item_is_caught() {
    planted_sweep("scan-drops-cut", KvBug::ScanDropsCut);
}

#[test]
fn also_counter_skipping_its_add_is_caught() {
    planted_sweep("also-skips-add", KvBug::AlsoSkipsAdd);
}

#[test]
fn put_if_ignoring_a_stale_version_is_caught() {
    planted_sweep("put-if-ignores-version", KvBug::PutIfIgnoresVersion);
}

#[test]
fn abort_moving_an_also_counter_is_caught() {
    planted_sweep("abort-moves-also", KvBug::AbortMovesAlso);
}
