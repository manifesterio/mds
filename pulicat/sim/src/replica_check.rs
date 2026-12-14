//! Invariant checks for replicas: plain functions of what every replica holds, the committed
//! log, and a ledger of what clients were told. The reference model replays the log the
//! slowest, simplest way, so it can be trusted more than the code it checks.
use crate::Rng;
use pulicat_core::{
    AbortReason, CallId, Condition, DEDUP_WINDOW, DataEntry, Instant, Key, KvState, LogPos, Op,
    OpIndex, ReadConsistency, ReplicaId, Scan, ScanLimit, ScanPrefix, ScanStart, Txn, TxnId,
    TxnOutcome, Value, Version,
};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

/// The most bytes of keys plus values a scan page holds before it stops, unless its first key
/// alone is more.
const PAGE_BYTES: usize = 1024 * 1024;

/// A counter is stored as this many ASCII digits.
const COUNTER_DIGITS: usize = 20;

/// One row of a scan: key, version and value.
pub type ScanRow = (Key, Version, Value);

/// The counter `value` holds: exactly 20 ASCII digits that fit a `u64`.
fn read_counter(value: &Value) -> Option<u64> {
    let bytes = value.as_bytes();
    if bytes.len() != COUNTER_DIGITS || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

fn counter_text(counter: u64) -> Value {
    match Value::try_from(format!("{counter:020}").into_bytes()) {
        Ok(value) => value,
        Err(_) => unreachable!("a counter is 20 bytes"),
    }
}

/// The key of the entry an Append to `key` makes when the counter reaches `counter`.
fn entry_key_of(key: &Key, counter: u64) -> Key {
    let mut bytes = key.as_bytes().to_vec();
    bytes.extend_from_slice(format!("/{counter:020}").as_bytes());
    match Key::try_from(bytes) {
        Ok(entry) => entry,
        Err(_) => unreachable!("an Append key leaves room for its suffix"),
    }
}

/// True if `key` is one the scan lists: under its prefix, and at or after its start.
fn in_scan(scan: &Scan, key: &Key) -> bool {
    key.as_bytes().starts_with(scan.prefix().as_bytes())
        && match scan.start() {
            None => true,
            Some(ScanStart::From(from)) => key >= from,
            Some(ScanStart::After(after)) => key > after,
        }
}

/// One page of `rows`, which are the rows the scan lists, in key order: stops at `limit` rows,
/// or before the page would pass 1 MiB of keys and values (a page holds at least one row). The
/// cursor is the last key returned, given only if another row follows.
fn page_of(rows: impl Iterator<Item = ScanRow>, limit: usize) -> (Vec<ScanRow>, Option<Key>) {
    let mut rows = rows.peekable();
    let (mut items, mut bytes) = (Vec::new(), 0_usize);
    while let Some((key, _, value)) = rows.peek() {
        let total = bytes
            .saturating_add(key.as_bytes().len())
            .saturating_add(value.as_bytes().len());
        if items.len() >= limit || (!items.is_empty() && total > PAGE_BYTES) {
            break;
        }
        bytes = total;
        items.extend(rows.next());
    }
    let cursor = match rows.peek() {
        Some(_) => items.last().map(|(key, ..)| key.clone()),
        None => None,
    };
    (items, cursor)
}

/// Why `cond` fails against a key whose version is `actual`, if it does.
fn condition_fails(cond: Condition, actual: Option<Version>) -> Option<AbortReason> {
    match cond {
        Condition::Exists if actual.is_none() => Some(AbortReason::KeyMissing),
        Condition::NotExists if actual.is_some() => Some(AbortReason::KeyExists),
        Condition::VersionEq(v) if actual != Some(v) => {
            Some(AbortReason::VersionMismatch { actual })
        }
        _ => None,
    }
}

/// A random scan over keys of one byte, from `alphabet`, and the entry keys under them. The
/// prefix is empty, a key, a key and `/`, the first digits of an entry key, a whole entry key, or
/// one that holds no keys. The start is absent, `From` or `After` a key under the prefix. With
/// `resume`, the prefix and cursor of an earlier page, it often asks for the next page.
pub fn random_scan(rng: &mut Rng, alphabet: &[u8], resume: Option<(&ScanPrefix, &Key)>) -> Scan {
    let pick = |rng: &mut Rng| {
        let at = usize::try_from(rng.below(alphabet.len() as u64)).unwrap_or(0);
        alphabet.get(at).copied().unwrap_or(0)
    };
    let digits = |c: u64| format!("{c:020}").into_bytes();
    let limit = match rng.below(100) {
        0..=14 => 1,
        15..=59 => rng.range(2, 5),
        60..=84 => rng.range(6, 30),
        85..=94 => rng.range(31, 200),
        _ => 1000,
    };
    let Ok(limit) = ScanLimit::try_from(u32::try_from(limit).unwrap_or(1)) else {
        unreachable!("every limit drawn is in 1..=1000")
    };
    let make = |prefix: Vec<u8>, start: Option<(bool, Vec<u8>)>| {
        let start = start.and_then(|(after, bytes)| {
            let key = Key::try_from(bytes).ok()?;
            Some(if after {
                ScanStart::After(key)
            } else {
                ScanStart::From(key)
            })
        });
        ScanPrefix::try_from(prefix)
            .ok()
            .and_then(|prefix| Scan::new(prefix, start, limit).ok())
    };
    if let Some((prefix, cursor)) = resume
        && rng.chance(600_000)
        && let Some(scan) = make(
            prefix.as_bytes().to_vec(),
            Some((!rng.chance(150_000), cursor.as_bytes().to_vec())),
        )
    {
        return scan;
    }
    let (key, counter) = (pick(rng), rng.below(40));
    let prefix = match rng.below(100) {
        0..=11 => Vec::new(),
        12..=26 => vec![key],
        27..=36 => [&[key, b'/'][..], &digits(counter)].concat(),
        37..=66 => vec![key, b'/'],
        67..=76 => [&[key, b'/'][..], "0000000000000000000".as_bytes()].concat(),
        77..=86 => [&[key, b'/'][..], "000000000000000000".as_bytes()].concat(),
        87..=93 => vec![key, b'/', b'9'],
        94..=96 => vec![key, b'x'],
        _ => vec![200, key],
    };
    let suffix = match rng.below(100) {
        0..=54 => None,
        55..=64 => Some(Vec::new()),
        65..=74 => Some(vec![0]),
        75..=79 => Some(vec![0xFF]),
        80..=89 => Some([&b"/"[..], &digits(counter)].concat()),
        _ => Some(digits(counter)),
    };
    let start = suffix.map(|suffix| {
        let mut bytes = prefix.clone();
        if bytes.is_empty() {
            bytes.push(key);
        }
        bytes.extend(suffix);
        (rng.chance(500_000), bytes)
    });
    match make(prefix, start) {
        Some(scan) => scan,
        None => unreachable!("a start built from the prefix lies under it"),
    }
}

/// The counter an add of `n` to `key` reaches, or why it aborts, reading keys with `held`. An
/// Append's own counter also needs its entry key to be free (`check_entry`); an `also` counter
/// has no entry.
fn append_counter(
    held: &impl Fn(&Key) -> Option<(Version, Value)>,
    key: &Key,
    n: u64,
    check_entry: bool,
) -> Result<u64, AbortReason> {
    let old = match held(key) {
        None => 0,
        Some((_, value)) => read_counter(&value).ok_or(AbortReason::NotACounter)?,
    };
    let next = old.checked_add(n).ok_or(AbortReason::CounterOverflow)?;
    match held(&entry_key_of(key, next)) {
        Some(_) if check_entry => Err(AbortReason::KeyExists),
        _ => Ok(next),
    }
}

/// What kind of op part made a transaction abort.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cause {
    /// A Put, Delete or Check.
    Op,
    /// An Append's own counter.
    Own,
    /// One of an Append's `also` counters.
    Also,
    /// A condition of an Append's `put_if`.
    PutIf,
}

/// Keys written by the ops so far, held aside until the transaction commits.
type Staged = BTreeMap<Key, Option<(Version, Value)>>;

/// The counters an Append `op` reaches, reading keys with `held`: its own, then one per `also`
/// item; or why it aborts. Checks run in that order, then each `put_if` condition.
fn plan_append(
    held: &impl Fn(&Key) -> Option<(Version, Value)>,
    op: &Op,
) -> Result<Vec<u64>, (AbortReason, Cause)> {
    let Op::Append {
        key,
        n,
        also,
        put_if,
        ..
    } = op
    else {
        return Ok(Vec::new());
    };
    let own = append_counter(held, key.as_key(), n.get(), true).map_err(|r| (r, Cause::Own))?;
    let mut counters = vec![own];
    for (extra, m) in also {
        let next = append_counter(held, extra.as_key(), m.get(), false);
        counters.push(next.map_err(|r| (r, Cause::Also))?);
    }
    let failed = put_if
        .iter()
        .find_map(|p| condition_fails(p.cond, held(&p.key).map(|(v, _)| v)));
    failed.map_or(Ok(counters), |r| Err((r, Cause::PutIf)))
}

/// Holds aside the writes of the Append `op`, which reached `counters`.
fn stage_append(staged: &mut Staged, version: Version, op: &Op, counters: &[u64]) {
    let Op::Append {
        key,
        value,
        also,
        put_if,
        ..
    } = op
    else {
        return;
    };
    let own = counters.first().copied().unwrap_or(0);
    staged.insert(key.as_key().clone(), Some((version, counter_text(own))));
    staged.insert(
        entry_key_of(key.as_key(), own),
        Some((version, value.clone())),
    );
    for ((extra, _), next) in also.iter().zip(counters.iter().skip(1)) {
        staged.insert(extra.as_key().clone(), Some((version, counter_text(*next))));
    }
    for p in put_if {
        staged.insert(p.key.clone(), Some((version, p.value.clone())));
    }
}

/// One scan answer as told to a client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanPage {
    pub scan: Scan,
    pub items: Vec<ScanRow>,
    pub cursor: Option<Key>,
}

/// One answer to a client's read, with when the read started.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadTold {
    pub replica: ReplicaId,
    pub consistency: ReadConsistency,
    /// When the client sent the call that was answered.
    pub started: Instant,
    /// When the client received the answer.
    pub told: Instant,
    /// The applied position the answer reflects (the first position not applied).
    pub at: LogPos,
    pub keys: Vec<Key>,
    pub found: Vec<Option<(Version, Value)>>,
}

/// One transaction outcome as told to a client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnTold {
    pub replica: ReplicaId,
    pub txn: TxnId,
    pub outcome: TxnOutcome,
    /// When the client received the answer.
    pub at: Instant,
}

/// What clients have been told. It lives outside every node, so a crash loses none of it.
#[derive(Clone, Debug, Default)]
pub struct ReplicaLedger {
    txns: Vec<TxnTold>,
    reads: Vec<ReadTold>,
    /// The pages of the reads that were scans, by index in `reads`. A scan's read has no keys.
    pages: BTreeMap<usize, ScanPage>,
    /// Calls a replica incarnation has accepted and not answered yet, as seen from outside.
    waiting: BTreeSet<(ReplicaId, u32, CallId)>,
    /// The first call answered more than once for one acceptance.
    resent: Option<ReplicaViolation>,
}

impl ReplicaLedger {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn txn_told(&mut self, told: TxnTold) {
        self.txns.push(told);
    }
    pub fn read_told(&mut self, told: ReadTold) {
        self.reads.push(told);
    }
    /// Records the answer to a scan: a read with no keys, and the page it returned. The usual
    /// freshness rules apply to it as to any read.
    pub fn scan_told(&mut self, told: ReadTold, page: ScanPage) {
        self.pages.insert(self.reads.len(), page);
        self.reads.push(told);
    }
    /// Notes that `call` reached `replica`, in its `incarnation`, and whether the replica
    /// answered it in the same step. A call that is not answered at once is waiting until its
    /// answer comes. A call that arrives while waiting must not be answered again, except a
    /// transaction submit, which a client's retry under a new call id may have taken over.
    pub fn call_delivered(
        &mut self,
        replica: ReplicaId,
        incarnation: u32,
        call: CallId,
        submit: bool,
        answered: bool,
    ) {
        let key = (replica, incarnation, call);
        if !answered {
            self.waiting.insert(key);
        } else if self.waiting.remove(&key) && !submit {
            self.answered_twice(replica);
        }
    }
    /// Notes an answer to `call` that `replica` sent in a step that did not deliver that call.
    /// The call must be waiting.
    pub fn answer_sent_later(&mut self, replica: ReplicaId, incarnation: u32, call: CallId) {
        if !self.waiting.remove(&(replica, incarnation, call)) {
            self.answered_twice(replica);
        }
    }
    fn answered_twice(&mut self, replica: ReplicaId) {
        if self.resent.is_none() {
            self.resent = Some(violation(
                ReplicaViolationKind::AnsweredTwice,
                Some(replica),
                None,
            ));
        }
    }
    pub fn txns(&self) -> &[TxnTold] {
        &self.txns
    }
    pub fn reads(&self) -> &[ReadTold] {
        &self.reads
    }
    /// How many answers have been recorded; it changes whenever the ledger does.
    pub fn records(&self) -> usize {
        self.txns.len().saturating_add(self.reads.len())
    }
}

/// A replica's applied state at one moment.
#[derive(Clone, Copy, Debug)]
pub struct ReplicaView<'a> {
    pub replica: ReplicaId,
    pub state: &'a KvState,
}

/// Every replica's state, and the log they apply, at one moment of a run.
#[derive(Clone, Debug)]
pub struct ReplicaSnapshot<'a> {
    window: u64,
    views: Vec<ReplicaView<'a>>,
    log: &'a [(LogPos, DataEntry)],
}

impl<'a> ReplicaSnapshot<'a> {
    /// `window` is the dedup window the replicas use.
    pub fn new(log: &'a [(LogPos, DataEntry)], window: u64) -> Self {
        Self {
            window,
            views: Vec::new(),
            log,
        }
    }
    pub fn add_view(&mut self, view: ReplicaView<'a>) {
        self.views.push(view);
    }
    pub fn views(&self) -> &[ReplicaView<'a>] {
        &self.views
    }
    /// The committed entries in position order, with no gaps from the first position.
    pub fn log(&self) -> &[(LogPos, DataEntry)] {
        self.log
    }
}

/// How often the reference model took each path; a sweep uses it to show its inputs reached
/// every case.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RefStats {
    pub commits: u64,
    pub key_exists: u64,
    pub key_missing: u64,
    pub version_mismatch: u64,
    /// A transaction answered from a record made earlier in the same entry.
    pub dup_same_entry: u64,
    /// A transaction answered from a record made in an earlier entry.
    pub dup_earlier_entry: u64,
    /// An id applied again because its earlier record had left the window.
    pub reapplied_after_expiry: u64,
    /// A committed `Delete` of a key that was absent.
    pub delete_missing: u64,
    /// `Check` ops evaluated.
    pub checks: u64,
    /// `Append` ops committed.
    pub appends: u64,
    /// Committed transactions with two or more `Append` ops.
    pub multi_append: u64,
    /// An `Append` committed to a counter another committed `Append` of the same entry used.
    pub same_entry_appends: u64,
    /// A transaction with an `Append` answered from an earlier record.
    pub append_retry: u64,
    /// An `Append` that found a value that is not a counter.
    pub not_a_counter: u64,
    /// Of those, a value of 20 digits that is above `u64::MAX`.
    pub digits_above_max: u64,
    /// An `Append` that would pass `u64::MAX`.
    pub counter_overflow: u64,
    /// An `Append` that reached `u64::MAX` exactly.
    pub counter_at_max: u64,
    /// An `Append` whose entry key exists.
    pub entry_exists: u64,
    /// Of those, with no counter present.
    pub entry_exists_no_counter: u64,
    /// Committed `Append` ops with `also` counters, and with `put_if` writes.
    pub also_commits: u64,
    pub put_if_commits: u64,
    /// Transactions aborted by an `also` counter, and by a `put_if` condition.
    pub also_aborts: u64,
    pub put_if_aborts: u64,
    /// Scans answered, by the consistency asked.
    pub scans_stale: u64,
    pub scans_linearizable: u64,
    pub scans_at_least: u64,
    /// Scans with an empty prefix.
    pub scan_empty_prefix: u64,
    /// Scans that started with `From`, and with `After`.
    pub scan_from: u64,
    pub scan_after: u64,
    /// Pages with a cursor.
    pub scan_cursor: u64,
    /// Pages that hold exactly `limit` rows and end the listing.
    pub scan_limit_exact: u64,
    /// Pages cut by the byte limit.
    pub scan_byte_cut: u64,
    /// Pages with no rows.
    pub scan_empty: u64,
}

impl RefStats {
    /// Adds `other`'s counts to these.
    pub fn add(&mut self, other: &Self) {
        let f = |a: &mut u64, b: u64| *a = a.saturating_add(b);
        f(&mut self.commits, other.commits);
        f(&mut self.key_exists, other.key_exists);
        f(&mut self.key_missing, other.key_missing);
        f(&mut self.version_mismatch, other.version_mismatch);
        f(&mut self.dup_same_entry, other.dup_same_entry);
        f(&mut self.dup_earlier_entry, other.dup_earlier_entry);
        f(
            &mut self.reapplied_after_expiry,
            other.reapplied_after_expiry,
        );
        f(&mut self.delete_missing, other.delete_missing);
        f(&mut self.checks, other.checks);
        f(&mut self.appends, other.appends);
        f(&mut self.multi_append, other.multi_append);
        f(&mut self.same_entry_appends, other.same_entry_appends);
        f(&mut self.append_retry, other.append_retry);
        f(&mut self.not_a_counter, other.not_a_counter);
        f(&mut self.digits_above_max, other.digits_above_max);
        f(&mut self.counter_overflow, other.counter_overflow);
        f(&mut self.counter_at_max, other.counter_at_max);
        f(&mut self.entry_exists, other.entry_exists);
        f(
            &mut self.entry_exists_no_counter,
            other.entry_exists_no_counter,
        );
        f(&mut self.also_commits, other.also_commits);
        f(&mut self.put_if_commits, other.put_if_commits);
        f(&mut self.also_aborts, other.also_aborts);
        f(&mut self.put_if_aborts, other.put_if_aborts);
        f(&mut self.scans_stale, other.scans_stale);
        f(&mut self.scans_linearizable, other.scans_linearizable);
        f(&mut self.scans_at_least, other.scans_at_least);
        f(&mut self.scan_empty_prefix, other.scan_empty_prefix);
        f(&mut self.scan_from, other.scan_from);
        f(&mut self.scan_after, other.scan_after);
        f(&mut self.scan_cursor, other.scan_cursor);
        f(&mut self.scan_limit_exact, other.scan_limit_exact);
        f(&mut self.scan_byte_cut, other.scan_byte_cut);
        f(&mut self.scan_empty, other.scan_empty);
    }
    /// Counts one scan page that was answered under `consistency`.
    pub fn note_scan(&mut self, consistency: ReadConsistency, page: &ScanPage) {
        let one = |c: &mut u64| *c = c.saturating_add(1);
        match consistency {
            ReadConsistency::Stale => one(&mut self.scans_stale),
            ReadConsistency::Linearizable => one(&mut self.scans_linearizable),
            ReadConsistency::AtLeast(_) => one(&mut self.scans_at_least),
        }
        if page.scan.prefix().as_bytes().is_empty() {
            one(&mut self.scan_empty_prefix);
        }
        match page.scan.start() {
            Some(ScanStart::From(_)) => one(&mut self.scan_from),
            Some(ScanStart::After(_)) => one(&mut self.scan_after),
            None => {}
        }
        let full = page.items.len() >= page.scan.limit().get();
        match (&page.cursor, full) {
            (Some(_), false) => one(&mut self.scan_byte_cut),
            (None, true) => one(&mut self.scan_limit_exact),
            _ => {}
        }
        if page.cursor.is_some() {
            one(&mut self.scan_cursor);
        }
        if page.items.is_empty() {
            one(&mut self.scan_empty);
        }
    }
}

/// The naive reference: the log replayed one transaction at a time over a plain map, with the
/// full history of applied transactions kept and scanned to find repeats. A transaction at
/// position `p` is a repeat when the history holds the same id applied at `q` with
/// `q + window > p`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefModel {
    window: u64,
    next: LogPos,
    state: BTreeMap<Key, (Version, Value)>,
    /// Every transaction applied (not answered from a record), in log order.
    history: Vec<(LogPos, TxnId, TxnOutcome)>,
    /// The records in `history`, by id, oldest first: the same records, found without a scan.
    by_id: BTreeMap<TxnId, Vec<(LogPos, TxnOutcome)>>,
    /// What the last `apply` wrote: the version of the writing transaction, the key, and the
    /// value, or `None` for a delete.
    wrote: Vec<(Version, Key, Option<Value>)>,
    stats: RefStats,
}

impl RefModel {
    pub fn new(window: u64) -> Self {
        Self {
            window: window.max(1),
            next: LogPos::new(0),
            state: BTreeMap::new(),
            history: Vec::new(),
            by_id: BTreeMap::new(),
            wrote: Vec::new(),
            stats: RefStats::default(),
        }
    }
    /// Replays the entries of `log` below `upto`.
    pub fn replay(log: &[(LogPos, DataEntry)], upto: LogPos, window: u64) -> Self {
        let mut model = Self::new(window);
        for (pos, entry) in log.iter().take_while(|(p, _)| *p < upto) {
            model.apply(*pos, entry);
        }
        model
    }
    /// Applies the entry at `pos`, which the caller keeps consecutive, and returns its outcomes.
    pub fn apply(&mut self, pos: LogPos, entry: &DataEntry) -> Vec<TxnOutcome> {
        let mut outcomes = Vec::new();
        self.wrote.clear();
        let mut appended = BTreeSet::new();
        for (i, txn) in entry.txns().iter().enumerate() {
            let id = txn.id();
            let repeat = self
                .by_id
                .get(&id)
                .and_then(|records| records.last())
                .filter(|(q, _)| q.get().saturating_add(self.window) > pos.get())
                .cloned();
            if let Some((q, outcome)) = repeat {
                if q == pos {
                    self.stats.dup_same_entry = self.stats.dup_same_entry.saturating_add(1);
                } else {
                    self.stats.dup_earlier_entry = self.stats.dup_earlier_entry.saturating_add(1);
                }
                if txn.ops().iter().any(|op| matches!(op, Op::Append { .. })) {
                    self.stats.append_retry = self.stats.append_retry.saturating_add(1);
                }
                outcomes.push(outcome);
                continue;
            }
            if self.by_id.contains_key(&id) {
                self.stats.reapplied_after_expiry =
                    self.stats.reapplied_after_expiry.saturating_add(1);
            }
            let version = Version::new(pos, u16::try_from(i).unwrap_or(u16::MAX));
            let outcome = self.apply_txn(txn, version, &mut appended);
            self.history.push((pos, id, outcome.clone()));
            self.by_id
                .entry(id)
                .or_default()
                .push((pos, outcome.clone()));
            outcomes.push(outcome);
        }
        self.next = LogPos::new(pos.get().saturating_add(1));
        outcomes
    }
    /// Writes what a committed transaction held aside into the state, noting each write.
    fn commit_writes(&mut self, version: Version, staged: BTreeMap<Key, Option<(Version, Value)>>) {
        for (key, write) in staged {
            self.wrote
                .push((version, key.clone(), write.clone().map(|(_, v)| v)));
            match write {
                Some(entry) => {
                    self.state.insert(key, entry);
                }
                None => {
                    self.state.remove(&key);
                }
            }
        }
    }
    /// Counts an abort by its reason, and what caused it. `counter` is the value at an Append's
    /// own counter key, if there is one.
    fn note_abort(&mut self, reason: AbortReason, cause: Cause, counter: Option<&Value>) {
        let stats = &mut self.stats;
        let one = |c: &mut u64| *c = c.saturating_add(1);
        match cause {
            Cause::Also => one(&mut stats.also_aborts),
            Cause::PutIf => one(&mut stats.put_if_aborts),
            Cause::Own | Cause::Op => {}
        }
        let digits = |v: &Value| {
            v.as_bytes().len() == COUNTER_DIGITS && v.as_bytes().iter().all(u8::is_ascii_digit)
        };
        if cause == Cause::Own {
            if reason == AbortReason::NotACounter && counter.is_some_and(digits) {
                one(&mut stats.digits_above_max);
            }
            if reason == AbortReason::KeyExists && counter.is_none() {
                one(&mut stats.entry_exists_no_counter);
            }
        }
        one(match reason {
            AbortReason::KeyExists if cause == Cause::Own => &mut stats.entry_exists,
            AbortReason::KeyExists => &mut stats.key_exists,
            AbortReason::KeyMissing => &mut stats.key_missing,
            AbortReason::VersionMismatch { .. } => &mut stats.version_mismatch,
            AbortReason::NotACounter => &mut stats.not_a_counter,
            AbortReason::CounterOverflow => &mut stats.counter_overflow,
        });
    }
    /// Runs the ops in order, holding their writes aside; they reach the state only if no op
    /// failed. A key written earlier in the transaction is read from the writes held aside.
    /// `appended` holds the counters that Appends of the same entry already used.
    fn apply_txn(
        &mut self,
        txn: &Txn,
        version: Version,
        appended: &mut BTreeSet<Key>,
    ) -> TxnOutcome {
        let mut staged = Staged::new();
        let mut counters = Vec::new();
        let mut missing_deletes = 0_u64;
        let mut at_max = 0_u64;
        let (mut appends, mut with_also, mut with_put_if) = (0_u64, 0_u64, 0_u64);
        for (i, op) in txn.ops().iter().enumerate() {
            let (mut new_counters, mut counter) = (Vec::new(), None);
            let held = |key: &Key| match staged.get(key) {
                Some(held) => held.clone(),
                None => self.state.get(key).cloned(),
            };
            let failed = match op {
                Op::Put { key, cond, .. } | Op::Delete { key, cond } => cond
                    .and_then(|c| condition_fails(c, held(key).map(|(v, _)| v)))
                    .map(|reason| (reason, Cause::Op)),
                Op::Check { key, cond } => {
                    self.stats.checks = self.stats.checks.saturating_add(1);
                    condition_fails(*cond, held(key).map(|(v, _)| v))
                        .map(|reason| (reason, Cause::Op))
                }
                Op::Append { key, .. } => {
                    counter = held(key.as_key()).map(|(_, v)| v);
                    plan_append(&held, op).map(|next| new_counters = next).err()
                }
            };
            if let Some((reason, cause)) = failed {
                self.note_abort(reason, cause, counter.as_ref());
                return TxnOutcome::Aborted {
                    failed_op: OpIndex::new(u8::try_from(i).unwrap_or(u8::MAX)),
                    reason,
                };
            }
            match op {
                Op::Put { key, value, .. } => {
                    staged.insert(key.clone(), Some((version, value.clone())));
                }
                Op::Delete { key, .. } => {
                    if held(key).is_none() {
                        missing_deletes = missing_deletes.saturating_add(1);
                    }
                    staged.insert(key.clone(), None);
                }
                Op::Check { .. } => {}
                Op::Append { also, put_if, .. } => {
                    stage_append(&mut staged, version, op, &new_counters);
                    counters.extend(&new_counters);
                    let own = new_counters.first().copied().unwrap_or(0);
                    at_max = at_max.saturating_add(u64::from(own == u64::MAX));
                    appends = appends.saturating_add(1);
                    with_also = with_also.saturating_add(u64::from(!also.is_empty()));
                    with_put_if = with_put_if.saturating_add(u64::from(!put_if.is_empty()));
                }
            }
        }
        self.commit_writes(version, staged);
        for op in txn.ops() {
            if let Op::Append { key, .. } = op
                && !appended.insert(key.as_key().clone())
            {
                self.stats.same_entry_appends = self.stats.same_entry_appends.saturating_add(1);
            }
        }
        let stats = &mut self.stats;
        stats.commits = stats.commits.saturating_add(1);
        stats.delete_missing = stats.delete_missing.saturating_add(missing_deletes);
        stats.appends = stats.appends.saturating_add(appends);
        stats.multi_append = stats.multi_append.saturating_add(u64::from(appends >= 2));
        stats.counter_at_max = stats.counter_at_max.saturating_add(at_max);
        stats.also_commits = stats.also_commits.saturating_add(with_also);
        stats.put_if_commits = stats.put_if_commits.saturating_add(with_put_if);
        TxnOutcome::Committed { version, counters }
    }
    pub fn stats(&self) -> RefStats {
        self.stats
    }
    /// What the last `apply` wrote, in no particular order: version, key and the new value (or
    /// `None` for a delete). Transactions that aborted wrote nothing.
    pub fn wrote(&self) -> &[(Version, Key, Option<Value>)] {
        &self.wrote
    }
    /// The page `scan` gets from the model's state.
    pub fn scan(&self, scan: &Scan) -> (Vec<ScanRow>, Option<Key>) {
        let rows = (self.state.iter())
            .filter(|(key, _)| in_scan(scan, key))
            .map(|(key, (version, value))| (key.clone(), *version, value.clone()));
        page_of(rows, scan.limit().get())
    }
    /// The first position not applied.
    pub fn next(&self) -> LogPos {
        self.next
    }
    /// The version and value of `key` in the model's state, if it is present.
    pub fn get(&self, key: &Key) -> Option<&(Version, Value)> {
        self.state.get(key)
    }
    /// Every outcome the model gave `id` by applying it, oldest first.
    pub fn applied_outcomes(&self, id: &TxnId) -> impl Iterator<Item = TxnOutcome> + '_ {
        self.by_id
            .get(id)
            .into_iter()
            .flatten()
            .map(|(_, o)| o.clone())
    }
    /// Records still inside the window for the next entry: those applied at `q` with
    /// `q + window >= next`, newest first.
    fn live(&self) -> impl Iterator<Item = &(LogPos, TxnId, TxnOutcome)> {
        let (next, window) = (self.next.get(), self.window);
        self.history
            .iter()
            .rev()
            .take_while(move |(q, _, _)| q.get().saturating_add(window) >= next)
    }
    /// True if `kv` holds this state and these dedup records. Records the model still keeps
    /// are compared one by one, and the count must match, so the tables are equal.
    pub fn agrees(&self, kv: &KvState) -> bool {
        kv.applied() == self.next
            && kv.iter().eq(self.state.iter())
            && kv.dedup_len() == self.live().count()
            && self
                .live()
                .all(|(_, id, o)| kv.outcome(id).as_ref() == Some(o))
    }
}

/// Which invariant a check found broken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaViolationKind {
    /// Two replicas at the same applied position hold different state.
    Diverged,
    /// Two clients were told different outcomes for one transaction id.
    OutcomeDisagrees,
    /// A replica's state, or an outcome told to a client, differs from the reference model.
    ModelMismatch,
    /// A transaction id was applied twice, or told committed at two versions.
    AppliedTwice,
    /// A linearizable read missed a transaction acknowledged before it started.
    MissedAck,
    /// An at-least read reflects a position below the one it asked for.
    BehindRequested,
    /// A replica answered one accepted call twice, or answered a call that was not waiting.
    AnsweredTwice,
    /// A stale read reflects a lower position than an earlier read of the same replica.
    WentBackwards,
    /// A committed Append's counter, entry or version is wrong, or a counter was returned to
    /// two transactions.
    BadCounter,
}

/// A failed check: what broke, at which replica and position, when known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicaViolation {
    pub kind: ReplicaViolationKind,
    pub replica: Option<ReplicaId>,
    pub pos: Option<LogPos>,
}

type ReplicaCheck = Result<(), ReplicaViolation>;

fn violation(
    kind: ReplicaViolationKind,
    replica: Option<ReplicaId>,
    pos: Option<LogPos>,
) -> ReplicaViolation {
    ReplicaViolation { kind, replica, pos }
}

/// Replicas that have applied up to the same position hold equal state, dedup table included.
pub fn replicas_converge(snapshot: &ReplicaSnapshot) -> ReplicaCheck {
    let mut at: BTreeMap<LogPos, &KvState> = BTreeMap::new();
    for view in &snapshot.views {
        match at.get(&view.state.applied()) {
            Some(other) if *other != view.state => {
                return Err(violation(
                    ReplicaViolationKind::Diverged,
                    Some(view.replica),
                    Some(view.state.applied()),
                ));
            }
            Some(_) => {}
            None => {
                at.insert(view.state.applied(), view.state);
            }
        }
    }
    Ok(())
}

/// A replica answers each call it accepts exactly once, whatever the kind of request. A call
/// that reaches a replica while still waiting there (a duplicate) draws no answer, and a call
/// is answered later only if it was waiting. A copy that arrives after the answer is a new
/// call to the replica and may be answered again.
pub fn answered_once(ledger: &ReplicaLedger) -> ReplicaCheck {
    ledger.resent.map_or(Ok(()), Err)
}

/// Every answer told for one transaction id, through any replica, is the same outcome.
pub fn outcomes_agree(ledger: &ReplicaLedger) -> ReplicaCheck {
    ReplicaWatch::new(DEDUP_WINDOW).outcomes(ledger)
}

/// Each replica's state equals the reference model's at the replica's applied position, and
/// every outcome told to a client is one the model gave that transaction.
pub fn matches_reference(snapshot: &ReplicaSnapshot, ledger: &ReplicaLedger) -> ReplicaCheck {
    for view in &snapshot.views {
        let model = RefModel::replay(snapshot.log, view.state.applied(), snapshot.window);
        if !model.agrees(view.state) {
            return Err(violation(
                ReplicaViolationKind::ModelMismatch,
                Some(view.replica),
                Some(view.state.applied()),
            ));
        }
    }
    let end = snapshot.log.last().map_or(LogPos::new(0), |(p, _)| {
        LogPos::new(p.get().saturating_add(1))
    });
    let model = RefModel::replay(snapshot.log, end, snapshot.window);
    match ledger
        .txns
        .iter()
        .find(|t| !model.applied_outcomes(&t.txn).any(|o| o == t.outcome))
    {
        Some(t) => Err(violation(
            ReplicaViolationKind::ModelMismatch,
            Some(t.replica),
            None,
        )),
        None => Ok(()),
    }
}

/// A transaction id is never committed twice inside the window: two different versions told
/// as committed for one id are at least a window of positions apart.
pub fn commits_at_most_once(snapshot: &ReplicaSnapshot, ledger: &ReplicaLedger) -> ReplicaCheck {
    let mut seen: BTreeMap<TxnId, Vec<Version>> = BTreeMap::new();
    for told in &ledger.txns {
        if let TxnOutcome::Committed { version, .. } = told.outcome {
            let versions = seen.entry(told.txn).or_default();
            let close = versions.iter().any(|v| {
                *v != version
                    && v.pos().get().abs_diff(version.pos().get()) < snapshot.window.max(1)
            });
            if close {
                return Err(violation(
                    ReplicaViolationKind::AppliedTwice,
                    Some(told.replica),
                    Some(version.pos()),
                ));
            }
            versions.push(version);
        }
    }
    Ok(())
}

/// A linearizable read reflects every transaction acknowledged before the read started.
///
/// For a read started at `t`, take every transaction told `Committed` at a time before `t`. The
/// read's position must be above the position of each one's version, so the read's state
/// includes it. Each key's answer is also checked against the reference model's state at that
/// position, so for every key read the answer is the value of the last write to it that had been
/// acknowledged before `t`, or of a later one. The rule is about acknowledgements, not about
/// which keys the transaction wrote, so a read of other keys is held to it too.
pub fn linearizable_reads_fresh(ledger: &ReplicaLedger) -> ReplicaCheck {
    ReplicaWatch::new(DEDUP_WINDOW).linearizable(ledger)
}

/// An at-least read reflects a state at a position above the one it asked for.
pub fn at_least_reads_fresh(ledger: &ReplicaLedger) -> ReplicaCheck {
    ReplicaWatch::new(DEDUP_WINDOW).at_least(ledger)
}

/// A stale read of one replica incarnation never reflects a lower position than a stale read
/// of the same replica that was told before it started.
pub fn stale_reads_monotonic(ledger: &ReplicaLedger) -> ReplicaCheck {
    ReplicaWatch::new(DEDUP_WINDOW).stale(ledger)
}

/// How many answers of each kind a watch has already looked at.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    outcomes: usize,
    commits: usize,
    linearizable: usize,
    at_least: usize,
    stale: usize,
    model_txns: usize,
    model_reads: usize,
    returned: usize,
}

type KeyState = Option<(Version, Value)>;

/// The same checks as the functions above, done incrementally: every method looks only at
/// what was added to the ledger and the log since its last call, and keeps what it needs from
/// before. Ledger entries must be appended in time order.
#[derive(Clone, Debug)]
pub struct ReplicaWatch {
    window: u64,
    seen: Seen,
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
    pub fn new(window: u64) -> Self {
        Self {
            window,
            seen: Seen::default(),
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

    pub fn outcomes(&mut self, ledger: &ReplicaLedger) -> ReplicaCheck {
        for t in ledger.txns.iter().skip(self.seen.outcomes) {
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
        self.seen.outcomes = ledger.txns.len();
        Ok(())
    }

    pub fn linearizable(&mut self, ledger: &ReplicaLedger) -> ReplicaCheck {
        for t in ledger.txns.iter().skip(self.seen.commits) {
            if let TxnOutcome::Committed { version: v, .. } = t.outcome {
                let high = self.commits.last().map_or(v.pos(), |c| c.1.max(v.pos()));
                self.commits.push((t.at, high));
            }
        }
        self.seen.commits = ledger.txns.len();
        for r in ledger.reads.iter().skip(self.seen.linearizable) {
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
        self.seen.linearizable = ledger.reads.len();
        Ok(())
    }

    pub fn at_least(&mut self, ledger: &ReplicaLedger) -> ReplicaCheck {
        for r in ledger.reads.iter().skip(self.seen.at_least) {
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
        self.seen.at_least = ledger.reads.len();
        Ok(())
    }

    pub fn stale(&mut self, ledger: &ReplicaLedger) -> ReplicaCheck {
        for r in ledger.reads.iter().skip(self.seen.stale) {
            if r.consistency != ReadConsistency::Stale {
                continue;
            }
            let earlier = self.stale.entry(r.replica).or_default();
            let n = earlier.partition_point(|(told, _)| *told < r.started);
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
        self.seen.stale = ledger.reads.len();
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
            let outcomes = self.global.apply(*pos, entry);
            for (version, key, value) in self.global.wrote() {
                let state = value.clone().map(|v| (*version, v));
                let history = self.keys.entry(key.clone()).or_default();
                if history.last().is_none_or(|(_, last)| *last != state) {
                    history.push((*version, state));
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
    fn returned_once(
        &mut self,
        ledger: &ReplicaLedger,
        log: &[(LogPos, DataEntry)],
    ) -> ReplicaCheck {
        for t in ledger.txns.iter().skip(self.seen.returned) {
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
        self.seen.returned = ledger.txns.len();
        Ok(())
    }

    /// Compares every replica, and every answer told so far, with the reference model of
    /// `log`, which must hold the whole committed log. Replicas and answers are compared
    /// only if they are new or changed.
    pub fn against_model(
        &mut self,
        log: &[(LogPos, DataEntry)],
        views: &[ReplicaView],
        ledger: &ReplicaLedger,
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
        for t in ledger.txns.iter().skip(self.seen.model_txns) {
            if !self.global.applied_outcomes(&t.txn).any(|o| o == t.outcome) {
                return Err(violation(
                    ReplicaViolationKind::ModelMismatch,
                    Some(t.replica),
                    None,
                ));
            }
        }
        self.seen.model_txns = ledger.txns.len();
        self.returned_once(ledger, log)?;
        for (i, r) in ledger.reads.iter().enumerate().skip(self.seen.model_reads) {
            let wrong = match ledger.pages.get(&i) {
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
        self.seen.model_reads = ledger.reads.len();
        Ok(())
    }
}
