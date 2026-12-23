//! Client workload state and transaction generation.
use super::admin::{SnapJob, TrimJob};
use super::cluster::{Addr, Cluster, Msg, What};
use super::plan::TIMEOUT;
use pulicat_core::{
    CallId, Condition, CounterKey, Instant, Key, LogPos, Op, Outbox, PutIf, ReadConsistency,
    ReadKeys, ReplicaRequest, Scan, Txn, TxnError, TxnId, Value, Version,
};
use pulicat_sim::{Rng, random_scan};
use std::collections::BTreeMap;
use std::num::NonZeroU64;

/// Keys are one byte, from 1 to this.
pub(crate) const KEYS: u8 = 12;
/// Appends count on the keys from 1 to this.
pub(crate) const COUNTERS: u8 = 4;
pub(crate) const CLIENT_SHIFT: u32 = 40;

#[derive(Clone, Debug)]
pub(crate) struct PendingTxn {
    txn: Txn,
    first: u8,
    replica: u8,
    attempt: u32,
    sent: u64,
    call: CallId,
    /// Ask again at the next tick, as the replica refused.
    now: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct PendingRead {
    call: CallId,
    req: ReplicaRequest,
    consistency: ReadConsistency,
    keys: Vec<Key>,
    /// The scan this read asks, if it is one.
    scan: Option<Scan>,
    first: u8,
    attempt: u32,
    sent: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Writer,
    Reader,
    /// Extends the log and takes snapshots.
    Admin,
    /// Deletes what the chain lists as garbage once it is old enough.
    Janitor,
}

/// What an admin or a janitor is in the middle of. It dies with the client, so a crash loses
/// the work and the chain alone says what is left to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Work {
    Idle,
    Snapshot(super::plan::SnapStep),
    Trim(super::admin::TrimStep),
}

pub(crate) struct Client {
    kind: Kind,
    work: Work,
    snap: Option<SnapJob>,
    trim: Option<TrimJob>,
    /// Numbers calls and transaction ids; it survives a crash so neither repeats.
    seq: u64,
    txns: BTreeMap<TxnId, PendingTxn>,
    reads: Vec<PendingRead>,
    last_commit: Option<LogPos>,
    known: BTreeMap<Key, Version>,
    /// The prefix and cursor of the last scan page that had a cursor.
    resume: Option<(pulicat_core::ScanPrefix, Key)>,
}

impl Client {
    pub(crate) fn new(kind: Kind) -> Self {
        Self {
            kind,
            work: Work::Idle,
            snap: None,
            trim: None,
            seq: 0,
            txns: BTreeMap::new(),
            reads: Vec::new(),
            last_commit: None,
            known: BTreeMap::new(),
            resume: None,
        }
    }

    pub(crate) fn kind(&self) -> Kind {
        self.kind
    }

    pub(crate) fn work(&self) -> Work {
        self.work
    }

    pub(crate) fn set_work(&mut self, work: Work) {
        self.work = work;
    }

    pub(crate) fn seq(&self) -> u64 {
        self.seq
    }

    pub(crate) fn bump_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    pub(crate) fn crash_keep_seq(&mut self) {
        *self = Client {
            seq: self.seq,
            ..Client::new(self.kind)
        };
    }

    pub(crate) fn snapshotting(&self) -> bool {
        self.kind == Kind::Admin && matches!(self.work, Work::Snapshot(_))
    }

    pub(crate) fn has_snap(&self) -> bool {
        self.snap.is_some()
    }

    pub(crate) fn snap(&self) -> Option<&SnapJob> {
        self.snap.as_ref()
    }

    pub(crate) fn snap_mut(&mut self) -> Option<&mut SnapJob> {
        self.snap.as_mut()
    }

    pub(crate) fn set_snap(&mut self, snap: Option<SnapJob>) {
        self.snap = snap;
    }

    pub(crate) fn has_trim(&self) -> bool {
        self.trim.is_some()
    }

    pub(crate) fn trim(&self) -> Option<&TrimJob> {
        self.trim.as_ref()
    }

    pub(crate) fn trim_mut(&mut self) -> Option<&mut TrimJob> {
        self.trim.as_mut()
    }

    pub(crate) fn set_trim(&mut self, trim: Option<TrimJob>) {
        self.trim = trim;
    }

    pub(crate) fn take_trim(&mut self) -> Option<TrimJob> {
        self.trim.take()
    }

    fn known_version(&self, key: &Key) -> Option<Version> {
        self.known.get(key).copied()
    }

    fn insert_txn(&mut self, id: TxnId, pending: PendingTxn) {
        self.txns.insert(id, pending);
    }

    fn push_read(&mut self, pending: PendingRead) {
        self.reads.push(pending);
    }

    fn late_txns(&self, now: Instant) -> Vec<TxnId> {
        self.txns
            .iter()
            .filter(|(_, p)| p.now || now.get().saturating_sub(p.sent) >= TIMEOUT)
            .map(|(id, _)| *id)
            .collect()
    }

    fn txn(&self, id: TxnId) -> Option<PendingTxn> {
        self.txns.get(&id).cloned()
    }

    fn retarget_txn(&mut self, id: TxnId, call: CallId, replica: u8, attempt: u32, now: Instant) {
        if let Some(p) = self.txns.get_mut(&id) {
            (p.call, p.replica, p.attempt, p.sent, p.now) =
                (call, replica, attempt, now.get(), false);
        }
    }

    fn late_reads(&self, now: Instant) -> Vec<usize> {
        self.reads
            .iter()
            .enumerate()
            .filter(|(_, r)| now.get().saturating_sub(r.sent) >= TIMEOUT)
            .map(|(i, _)| i)
            .collect()
    }

    fn read(&self, i: usize) -> PendingRead {
        self.reads[i].clone()
    }

    fn retarget_read(&mut self, i: usize, call: CallId, attempt: u32, now: Instant) {
        let r = &mut self.reads[i];
        (r.call, r.sent, r.attempt) = (call, now.get(), attempt);
    }

    fn txn_len(&self) -> usize {
        self.txns.len()
    }

    fn read_len(&self) -> usize {
        self.reads.len()
    }

    pub(crate) fn take_txn(&mut self, id: &TxnId) -> Option<PendingTxn> {
        self.txns.remove(id)
    }

    pub(crate) fn retry_txn_now(&mut self, id: &TxnId, call: CallId) {
        if let Some(p) = self.txns.get_mut(id)
            && p.call == call
        {
            p.now = true;
        }
    }

    pub(crate) fn note_commit(&mut self, version: Version, txn: &Txn) {
        self.last_commit = self.last_commit.max(Some(version.pos()));
        for op in txn.ops() {
            match op {
                Op::Put { key, .. } => {
                    self.known.insert(key.clone(), version);
                }
                Op::Delete { key, .. } => {
                    self.known.remove(key);
                }
                Op::Check { .. } => {}
                Op::Append {
                    key, also, put_if, ..
                } => {
                    let mut keys = vec![key.as_key().clone()];
                    keys.extend(also.iter().map(|(c, _)| c.as_key().clone()));
                    keys.extend(put_if.iter().map(|p| p.key.clone()));
                    for k in keys {
                        self.known.insert(k, version);
                    }
                }
            }
        }
    }

    pub(crate) fn note_read(
        &mut self,
        keys: &[Key],
        found: &[Option<(Version, Value)>],
        call: CallId,
    ) {
        for (key, f) in keys.iter().zip(found) {
            if let Some((v, _)) = f {
                self.known.insert(key.clone(), *v);
            }
        }
        self.reads.retain(|r| r.keys != *keys || r.call != call);
    }

    pub(crate) fn note_scan(&mut self, call: CallId, scan: &Scan, cursor: Option<Key>) {
        self.reads.retain(|r| r.call != call);
        self.resume = cursor.map(|k| (scan.prefix().clone(), k));
    }

    pub(crate) fn drop_read(&mut self, call: CallId) {
        self.reads.retain(|r| r.call != call);
    }
}

impl PendingTxn {
    pub(crate) fn txn(&self) -> &Txn {
        &self.txn
    }
    pub(crate) fn call(&self) -> CallId {
        self.call
    }
    pub(crate) fn replica(&self) -> u8 {
        self.replica
    }
    pub(crate) fn first(&self) -> u8 {
        self.first
    }
    pub(crate) fn attempt(&self) -> u32 {
        self.attempt
    }
}

impl PendingRead {
    pub(crate) fn call(&self) -> CallId {
        self.call
    }
    pub(crate) fn req(&self) -> ReplicaRequest {
        self.req.clone()
    }
    pub(crate) fn consistency(&self) -> ReadConsistency {
        self.consistency
    }
    pub(crate) fn keys(&self) -> Vec<Key> {
        self.keys.clone()
    }
    pub(crate) fn first(&self) -> u8 {
        self.first
    }
    pub(crate) fn attempt(&self) -> u32 {
        self.attempt
    }
    pub(crate) fn scan(&self) -> Option<Scan> {
        self.scan.clone()
    }
}

pub(crate) fn key_of(k: u8) -> Key {
    Key::try_from(vec![k]).unwrap()
}

pub(crate) fn counter_text(n: u64) -> Value {
    Value::try_from(format!("{n:020}").into_bytes()).unwrap()
}

pub(crate) fn entry_key(k: u8, n: u64) -> Key {
    let mut bytes = vec![k, b'/'];
    bytes.extend(format!("{n:020}").bytes());
    Key::try_from(bytes).unwrap()
}

/// The step of an Append: mostly 1 or a few, sometimes large, and huge in a wild run.
fn step(rng: &mut Rng, wild: bool) -> NonZeroU64 {
    let pick = rng.below(100);
    let n = if wild && pick < 35 {
        1 << 33
    } else if pick < 55 || wild && pick < 65 {
        1
    } else if pick < 90 {
        rng.range(2, 4)
    } else {
        rng.range(5, 1000)
    };
    NonZeroU64::new(n).unwrap_or(NonZeroU64::MIN)
}

/// The value of a Put on `k`: on a counter key often a counter, sometimes close to the top
/// of `u64` or not a counter at all.
fn put_value(rng: &mut Rng, wild: bool, k: u8) -> Option<Value> {
    if k > COUNTERS {
        let len = usize::try_from(1 + rng.below(8)).unwrap_or(1);
        let byte = u8::try_from(rng.below(256)).unwrap_or(0);
        return Value::try_from(vec![byte; len]).ok();
    }
    let top = if wild {
        u64::MAX - rng.below(6)
    } else {
        rng.range(1, 40)
    };
    let junk: [&[u8]; 5] = [
        b"99999999999999999999",
        b"0000000000000000000a",
        b"3",
        b"",
        b"abc",
    ];
    match rng.below(100) {
        0..=44 => Some(counter_text(rng.range(1, 40))),
        45..=69 => Some(counter_text(top)),
        70..=79 if wild => Some(counter_text((1 << 33) * rng.range(1, 3))),
        _ => {
            let at = usize::try_from(rng.below(junk.len() as u64)).unwrap_or(0);
            Value::try_from(junk.get(at).copied().unwrap_or(b"").to_vec()).ok()
        }
    }
}

/// An Append on a counter key: `k` if it is one, else a counter key not in `used`.
fn append_op(rng: &mut Rng, wild: bool, fat: bool, k: u8, used: &mut Vec<u8>) -> Option<Op> {
    let k = if k <= COUNTERS {
        k
    } else {
        let free: Vec<u8> = (1..=COUNTERS).filter(|c| !used.contains(c)).collect();
        let at = usize::try_from(rng.below(free.len() as u64)).ok()?;
        let k = *free.get(at)?;
        used.push(k);
        k
    };
    let len = if fat && rng.chance(500_000) {
        60_000
    } else {
        1
    };
    Some(Op::Append {
        key: CounterKey::try_from(vec![k]).ok()?,
        value: Value::try_from(vec![k; len]).ok()?,
        n: step(rng, wild),
        also: vec![],
        put_if: vec![],
    })
}

/// `op`, an Append, with its `also` counters and `put_if` writes set.
fn with_extras(
    rng: &mut Rng,
    wild: bool,
    op: Op,
    also: &[u8],
    put_if: &[(u8, Condition)],
) -> Option<Op> {
    let Op::Append { key, value, n, .. } = op else {
        return None;
    };
    let mut extra = Vec::new();
    for k in also {
        extra.push((CounterKey::try_from(vec![*k]).ok()?, step(rng, wild)));
    }
    let mut writes = Vec::new();
    for (k, cond) in put_if {
        let value = put_value(rng, wild, *k)?;
        writes.push(PutIf {
            key: key_of(*k),
            cond: *cond,
            value,
        });
    }
    Some(Op::Append {
        key,
        value,
        n,
        also: extra,
        put_if: writes,
    })
}

/// A key from `1..=top` not in `used`, now taken.
fn free_key(rng: &mut Rng, used: &mut Vec<u8>, top: u8) -> Option<u8> {
    let free: Vec<u8> = (1..=top).filter(|k| !used.contains(k)).collect();
    let at = usize::try_from(rng.below(free.len() as u64)).ok()?;
    let k = *free.get(at)?;
    used.push(k);
    Some(k)
}

/// A condition for an op on `key`, often using a version the client learned earlier.
fn cond(this: &mut Cluster, c: usize, key: &Key) -> Option<Condition> {
    match this.rng_mut().below(100) {
        0..=59 => None,
        60..=66 => Some(Condition::Exists),
        67..=76 => Some(Condition::NotExists),
        _ => {
            let known = this.client(c).known_version(key);
            Some(Condition::VersionEq(match known {
                Some(v) if this.rng_mut().chance(750_000) => v,
                _ => Version::new(
                    LogPos::new(this.rng_mut().below(300)),
                    u16::try_from(this.rng_mut().below(3)).unwrap_or(0),
                ),
            }))
        }
    }
}

/// An Append that in a fair share of cases also adds to other counters and writes other
/// keys on a condition, using keys not in `used`.
fn rich_op(this: &mut Cluster, c: usize, wild: bool, op: Op, used: &mut Vec<u8>) -> Op {
    if !this.rng_mut().chance(350_000) {
        return op;
    }
    let kind = this.rng_mut().below(3);
    let (mut also, mut put_if) = (Vec::new(), Vec::new());
    for _ in 0..if kind == 1 {
        0
    } else {
        this.rng_mut().range(1, 3)
    } {
        also.extend(free_key(this.rng_mut(), used, COUNTERS));
    }
    for _ in 0..if kind == 0 {
        0
    } else {
        this.rng_mut().range(1, 2)
    } {
        if let Some(k) = free_key(this.rng_mut(), used, KEYS) {
            let chosen = cond(this, c, &key_of(k)).unwrap_or(if this.rng_mut().chance(500_000) {
                Condition::Exists
            } else {
                Condition::NotExists
            });
            put_if.push((k, chosen));
        }
    }
    with_extras(this.rng_mut(), wild, op.clone(), &also, &put_if).unwrap_or(op)
}

/// A transaction `Txn::new` must refuse, counted. It is sent nowhere.
fn refused_probe(this: &mut Cluster, id: TxnId) {
    let wild = this.wild();
    let fat = this.fat();
    let k = u8::try_from(1 + this.rng_mut().below(u64::from(COUNTERS))).unwrap_or(1);
    let mut used = vec![k];
    let (Some(first), Some(second)) = (
        append_op(this.rng_mut(), wild, fat, k, &mut used),
        append_op(this.rng_mut(), wild, fat, k, &mut used),
    ) else {
        return;
    };
    if this.rng_mut().chance(400_000) {
        let j = k % COUNTERS + 1;
        let exists = (j, Condition::Exists);
        let put = |key: Key| Op::Put {
            key,
            value: counter_text(1),
            cond: None,
        };
        let (dup, over) = (TxnError::DuplicateKey, TxnError::AppendOverlap);
        let (also, put_if, other, want): (&[u8], &[(u8, Condition)], _, _) =
            match this.rng_mut().below(6) {
                0 => (&[k], &[], None, dup),
                1 => (&[j, j], &[], None, dup),
                2 => (&[j], &[], Some(put(key_of(j))), dup),
                3 => (&[], &[exists], Some(put(key_of(j))), over),
                4 => (&[], &[exists, exists], None, over),
                _ => (&[j], &[], Some(put(entry_key(j, 1))), over),
            };
        let Some(op) = with_extras(this.rng_mut(), wild, first, also, put_if) else {
            return;
        };
        let ops = std::iter::once(op).chain(other).collect();
        assert_eq!(Txn::new(id, ops), Err(want));
        if want == over {
            this.counts_mut().refused_overlap += 1;
        } else {
            this.counts_mut().refused_duplicate += 1;
        }
        return;
    }
    if this.rng_mut().chance(500_000) {
        let under = if this.rng_mut().chance(500_000) {
            entry_key(k, this.rng_mut().range(1, 6))
        } else {
            Key::try_from(vec![k, b'/', b'x']).unwrap()
        };
        let other = if this.rng_mut().chance(500_000) {
            Op::Put {
                key: under,
                value: counter_text(1),
                cond: None,
            }
        } else {
            Op::Check {
                key: under,
                cond: Condition::Exists,
            }
        };
        assert_eq!(
            Txn::new(id, vec![first, other]),
            Err(TxnError::AppendOverlap)
        );
        this.counts_mut().refused_overlap += 1;
    } else {
        assert_eq!(
            Txn::new(id, vec![first, second]),
            Err(TxnError::DuplicateKey)
        );
        this.counts_mut().refused_duplicate += 1;
    }
}

fn gen_txn(this: &mut Cluster, c: usize) -> Option<Txn> {
    let mut raw = [0u8; 16];
    raw[0] = u8::try_from(c).ok()?;
    raw[1..9].copy_from_slice(&this.client(c).seq().to_le_bytes());
    this.client_mut(c).bump_seq();
    let id = TxnId::new(raw);
    if this.rng_mut().chance(15_000) {
        refused_probe(this, id);
        return None;
    }
    let mut keys: Vec<u8> = (1..=KEYS).collect();
    let shape = this.rng_mut().below(1000);
    let ops = match shape {
        // Too large for any entry.
        0..=1 => 6,
        // Large enough that two of them do not share an entry.
        2..=4 => 3,
        _ => 1 + usize::try_from(this.rng_mut().below(4)).unwrap_or(0),
    };
    let mut chosen = Vec::new();
    for _ in 0..ops {
        let at = usize::try_from(this.rng_mut().below(keys.len() as u64)).unwrap_or(0);
        chosen.push(keys.remove(at));
    }
    let mut list = Vec::new();
    let mut used = chosen.clone();
    let wild = this.wild();
    let fat = this.fat();
    for k in chosen {
        let key = key_of(k);
        let cond = cond(this, c, &key);
        let op = if shape <= 4 {
            let len = if shape <= 1 { 65_536 } else { 60_000 };
            let value = Value::try_from(vec![k; len]).ok()?;
            Op::Put {
                key,
                value,
                cond: None,
            }
        } else {
            match this.rng_mut().below(100) {
                0..=29 => Op::Put {
                    value: put_value(this.rng_mut(), wild, k)?,
                    key,
                    cond,
                },
                30..=39 => Op::Delete { key, cond },
                40..=54 => Op::Check {
                    key,
                    cond: cond.unwrap_or(Condition::Exists),
                },
                _ => match append_op(this.rng_mut(), wild, fat, k, &mut used) {
                    Some(op) => rich_op(this, c, wild, op, &mut used),
                    None => Op::Delete { key, cond },
                },
            }
        };
        list.push(op);
    }
    if shape > 4 && this.rng_mut().chance(50_000) {
        // An entry key that may be taken before an Append reaches it.
        let k = u8::try_from(1 + this.rng_mut().below(u64::from(COUNTERS))).unwrap_or(1);
        let n = if wild && this.rng_mut().chance(500_000) {
            (1 << 33) * this.rng_mut().range(1, 3)
        } else {
            this.rng_mut().range(1, 12)
        };
        let taken = list.iter().any(|op| match op {
            Op::Append { key, also, .. } => {
                *key.as_key() == key_of(k) || also.iter().any(|(c, _)| *c.as_key() == key_of(k))
            }
            _ => false,
        });
        if !taken {
            list.push(if this.rng_mut().chance(700_000) {
                Op::Put {
                    key: entry_key(k, n),
                    value: counter_text(1),
                    cond: None,
                }
            } else {
                Op::Check {
                    key: entry_key(k, n),
                    cond: Condition::NotExists,
                }
            });
        }
    }
    Txn::new(id, list).ok()
}

pub(crate) fn start_txn(this: &mut Cluster, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
    let Some(txn) = gen_txn(this, c) else { return };
    let replica = this.pick_replica();
    let req = ReplicaRequest::Submit(txn.clone());
    let call = this.issue(c, replica, req, What::Txn(txn.id()), replica, 0, now, out);
    this.counts_mut().submitted += 1;
    this.client_mut(c).insert_txn(
        txn.id(),
        PendingTxn {
            txn,
            first: replica,
            replica,
            attempt: 0,
            sent: now.get(),
            call,
            now: false,
        },
    );
}

pub(crate) fn start_read(this: &mut Cluster, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
    let roll = this.rng_mut().below(100);
    let last_commit = this.client(c).last_commit;
    let consistency = match (roll, last_commit) {
        (0..=29, _) => ReadConsistency::Stale,
        (30..=64, _) | (_, None) => ReadConsistency::Linearizable,
        (_, Some(pos)) => ReadConsistency::AtLeast(pos),
    };
    if this.rng_mut().chance(350_000) {
        let alphabet: Vec<u8> = (1..=KEYS).collect();
        let resume = this.client(c).resume.clone();
        let scan = random_scan(
            this.rng_mut(),
            &alphabet,
            resume.as_ref().map(|(p, k)| (p, k)),
        );
        let req = ReplicaRequest::Scan {
            scan: scan.clone(),
            consistency,
        };
        let replica = this.pick_replica();
        let what = What::Scan {
            consistency,
            scan: scan.clone(),
        };
        let call = this.issue(c, replica, req.clone(), what, replica, 0, now, out);
        this.counts_mut().reads_issued += 1;
        this.client_mut(c).push_read(PendingRead {
            call,
            req,
            consistency,
            keys: Vec::new(),
            scan: Some(scan),
            first: replica,
            attempt: 0,
            sent: now.get(),
        });
        return;
    }
    let count = if this.rng_mut().chance(500_000) {
        1
    } else {
        2 + this.rng_mut().below(3)
    };
    let mut keys: Vec<u8> = (1..=KEYS).collect();
    let keys: Vec<Key> = (0..count)
        .map(|_| {
            let at = usize::try_from(this.rng_mut().below(keys.len() as u64)).unwrap_or(0);
            key_of(keys.remove(at))
        })
        .collect();
    let req = match keys.as_slice() {
        [key] => ReplicaRequest::Get {
            key: key.clone(),
            consistency,
        },
        _ => ReplicaRequest::TransactGet {
            keys: ReadKeys::try_from(keys.clone()).unwrap(),
            consistency,
        },
    };
    let replica = this.pick_replica();
    let what = What::Read {
        consistency,
        keys: keys.clone(),
    };
    let call = this.issue(c, replica, req.clone(), what, replica, 0, now, out);
    this.counts_mut().reads_issued += 1;
    this.client_mut(c).push_read(PendingRead {
        call,
        req,
        consistency,
        keys,
        scan: None,
        first: replica,
        attempt: 0,
        sent: now.get(),
    });
}

pub(crate) fn client_tick(this: &mut Cluster, c: usize, now: Instant) -> Outbox<Msg, Addr> {
    let mut out = Vec::new();
    match this.client(c).kind() {
        Kind::Admin => {
            super::admin::admin_tick(this, c, now, &mut out);
            return out;
        }
        Kind::Janitor => {
            super::admin::janitor_tick(this, c, now, &mut out);
            return out;
        }
        Kind::Writer | Kind::Reader => {}
    }
    let late = this.client(c).late_txns(now);
    for id in late {
        let Some(p) = this.client(c).txn(id) else {
            continue;
        };
        let (old, current, first, attempt) = (p.call(), p.replica(), p.first(), p.attempt());
        let txn = p.txn().clone();
        let replica = this.pick_other(current);
        this.supersede(old);
        let call = this.issue(
            c,
            replica,
            ReplicaRequest::Submit(txn),
            What::Txn(id),
            first,
            attempt + 1,
            now,
            &mut out,
        );
        this.counts_mut().retargets += 1;
        this.client_mut(c)
            .retarget_txn(id, call, replica, attempt + 1, now);
    }
    let late = this.client(c).late_reads(now);
    for i in late {
        let r = this.client(c).read(i);
        let (old, req, consistency, keys, first, attempt, scan) = (
            r.call(),
            r.req(),
            r.consistency(),
            r.keys(),
            r.first(),
            r.attempt(),
            r.scan(),
        );
        let previous = this.call_replica(old).unwrap_or(first);
        let replica = this.pick_other(previous);
        this.supersede(old);
        let what = match scan {
            Some(scan) => What::Scan { consistency, scan },
            None => What::Read { consistency, keys },
        };
        let call = this.issue(c, replica, req, what, first, attempt + 1, now, &mut out);
        this.counts_mut().read_retargets += 1;
        this.client_mut(c).retarget_read(i, call, attempt + 1, now);
    }
    if now.get() < this.horizon().drain() {
        let max_out = if this.client(c).kind() == Kind::Writer {
            8
        } else {
            0
        };
        if this.client(c).txn_len() < max_out && this.rng_mut().chance(600_000) {
            start_txn(this, c, now, &mut out);
        }
        let read_ppm = if this.client(c).kind() == Kind::Reader {
            500_000
        } else {
            200_000
        };
        if this.client(c).read_len() < 2 && this.rng_mut().chance(read_ppm) {
            start_read(this, c, now, &mut out);
        }
    }
    out
}
