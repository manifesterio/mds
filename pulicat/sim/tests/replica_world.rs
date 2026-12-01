//! Replicas over one shared virtual log, with writers that retry through other replicas, readers
//! in every mode, and an admin that extends the log during traffic, under every fault.
#![allow(
    clippy::too_many_lines,
    clippy::type_complexity,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::too_many_arguments
)]
use pulicat_core::{
    Bug, CallId, Chain, Condition, DEDUP_WINDOW, DataEntry, Entry, EntryV, ExtendResult, Instant,
    Key, LogPos, LogletConfig, LogletId, LogletLayout, MAX_ENTRY_BYTES, Op, Outbox,
    ReadConsistency, ReadKeys, Refusal, Replica, ReplicaBug, ReplicaDest, ReplicaId, ReplicaMsg,
    ReplicaRequest, ReplicaResult, StateMachine, StoredChain, TableName, Txn, TxnId, TxnOutcome,
    Value, Version, VirtualDest, VirtualLog, VirtualMsg, chain_create_request, chain_key,
    decode_entry,
};
use pulicat_sim::{
    ChainHistory, Checker, Event, FaultCounts, MemStore, ReadTold, RefStats, ReplicaLedger,
    ReplicaSnapshot, ReplicaView, ReplicaViolation, ReplicaWatch, Rng, RunReport, SimConfig, Stop,
    StoreFaults, TxnTold, Violation, VirtualStores, World, answered_once, commits_at_most_once,
    matches_reference, replicas_converge, run, sub_seed,
};
use std::collections::BTreeMap;

/// A defect to inject, if any.
#[derive(Clone, Copy, Debug)]
enum Planted {
    None,
    Replica(ReplicaBug),
    Loglet(Bug),
}

const MAX_TIME: u64 = 2_000_000_000;
/// Network and store faults stop at this time; the rest of the run is quiet.
const QUIET: u64 = MAX_TIME / 10 * 7;
/// Clients make no new requests from this time on.
const DRAIN: u64 = MAX_TIME / 100 * 75;
/// A client with no answer after this long asks another replica.
const TIMEOUT: u64 = 250_000_000;
/// Keys are one byte, from 1 to this.
const KEYS: u8 = 12;
const CLIENT_SHIFT: u32 = 40;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Addr {
    Replica(u8),
    Client(u8),
    Stores,
}

#[derive(Clone, Debug)]
enum Msg {
    Call {
        call: CallId,
        req: ReplicaRequest,
    },
    Done {
        call: CallId,
        replica: ReplicaId,
        /// The replica answered in the same step that received the call.
        immediate: bool,
        result: ReplicaResult,
    },
    ToStore {
        from: u8,
        dest: VirtualDest,
        msg: VirtualMsg,
    },
    FromStore(VirtualMsg),
}

#[derive(Clone, Debug)]
enum What {
    Txn(TxnId),
    Read {
        consistency: ReadConsistency,
        keys: Vec<Key>,
    },
    Extend {
        round: usize,
    },
}

#[derive(Clone, Debug)]
struct CallInfo {
    client: u8,
    replica: u8,
    first_replica: u8,
    attempt: u32,
    sent: Instant,
    what: What,
    answered: bool,
    superseded: bool,
    lost: bool,
}

struct PendingTxn {
    txn: Txn,
    first: u8,
    replica: u8,
    attempt: u32,
    sent: u64,
    call: CallId,
    /// Ask again at the next tick, as the replica refused.
    now: bool,
}

struct PendingRead {
    call: CallId,
    req: ReplicaRequest,
    consistency: ReadConsistency,
    keys: Vec<Key>,
    first: u8,
    attempt: u32,
    sent: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Writer,
    Reader,
    Admin,
}

struct Client {
    kind: Kind,
    /// Numbers calls and transaction ids; it survives a crash so neither repeats.
    seq: u64,
    txns: BTreeMap<TxnId, PendingTxn>,
    reads: Vec<PendingRead>,
    last_commit: Option<LogPos>,
    known: BTreeMap<Key, Version>,
}

impl Client {
    fn new(kind: Kind) -> Self {
        Self {
            kind,
            seq: 0,
            txns: BTreeMap::new(),
            reads: Vec::new(),
            last_commit: None,
            known: BTreeMap::new(),
        }
    }
}

/// The admin's work. It lives outside the client, so a crash does not lose what was asked.
struct Plan {
    at: Vec<u64>,
    done: usize,
    /// The extend asked for and not yet answered.
    round: Option<Round>,
}

struct Round {
    after: LogletId,
    new: LogletConfig,
    call: Option<CallId>,
    sent: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct Counts {
    submitted: u64,
    retargets: u64,
    reads_issued: u64,
    read_retargets: u64,
    /// Transaction answers a replica gave in the step that received the call.
    dedup_immediate: u64,
    /// Such answers to a retry sent to a replica other than the first one asked.
    retry_dedup: u64,
    too_large: u64,
    unavailable_txn: u64,
    unavailable_read: u64,
    committed: u64,
    aborted: u64,
    stale: u64,
    linearizable: u64,
    at_least: u64,
    at_least_waited: u64,
    extended: u64,
    already: u64,
    /// Calls a replica ignored because the same call id was still waiting there.
    ignored_calls: u64,
    /// Calls to the nested log that it answered busy.
    busy_retries: u64,
    /// Listings that went on to another page because the page was not exhausted.
    paged_on: u64,
}

struct Cluster {
    replicas: Vec<Replica>,
    incarnations: Vec<u32>,
    clients: Vec<Client>,
    plan: Plan,
    stores: VirtualStores,
    configs: [LogletConfig; 2],
    ledger: ReplicaLedger,
    calls: BTreeMap<CallId, CallInfo>,
    rng: Rng,
    bug: Planted,
    counts: Counts,
    bad_extend: Option<ExtendResult>,
}

fn config_named(name: &str) -> LogletConfig {
    LogletConfig::Dynamo {
        table: TableName::try_from(name.to_string()).unwrap(),
    }
}

fn key_of(k: u8) -> Key {
    Key::try_from(vec![k]).unwrap()
}

fn client_of(call: CallId) -> u8 {
    u8::try_from(call.get() >> CLIENT_SHIFT).unwrap_or(0)
}

impl Cluster {
    fn new(seed: u64, replicas: u8, writers: u8, readers: u8, at: Vec<u64>, bug: Planted) -> Self {
        let configs = [config_named("log-a"), config_named("log-b")];
        let quiet_store = |n: u64| {
            MemStore::new(seed.wrapping_add(n), StoreFaults::default())
                .with_short_pages(SHORT_PAGE_PPM)
        };
        let mut stores = VirtualStores::new(
            quiet_store(1),
            configs
                .iter()
                .cloned()
                .zip([quiet_store(2), quiet_store(3)])
                .collect(),
        );
        let genesis = chain_create_request(&Chain::genesis(configs[0].clone())).unwrap();
        if let Some(meta) = stores.store_for(&VirtualDest::Meta) {
            meta.handle(genesis);
        }
        let mut clients = Vec::new();
        clients.extend((0..writers).map(|_| Client::new(Kind::Writer)));
        clients.extend((0..readers).map(|_| Client::new(Kind::Reader)));
        clients.push(Client::new(Kind::Admin));
        let mut cluster = Self {
            replicas: Vec::new(),
            incarnations: vec![0; usize::from(replicas)],
            clients,
            plan: Plan {
                at,
                done: 0,
                round: None,
            },
            stores,
            configs,
            ledger: ReplicaLedger::new(),
            calls: BTreeMap::new(),
            rng: Rng::new(sub_seed(seed ^ 0x5eed)),
            bug,
            counts: Counts::default(),
            bad_extend: None,
        };
        for i in 0..replicas {
            let replica = cluster.spawn(i);
            cluster.replicas.push(replica);
        }
        cluster
    }

    fn set_faults(&mut self, faults: StoreFaults) {
        for dest in std::iter::once(VirtualDest::Meta)
            .chain(self.configs.iter().cloned().map(VirtualDest::Loglet))
            .collect::<Vec<_>>()
        {
            if let Some(store) = self.stores.store_for(&dest) {
                store.set_faults(faults);
            }
        }
    }

    fn spawn(&self, i: u8) -> Replica {
        let incarnation = self.incarnations.get(usize::from(i)).copied().unwrap_or(0);
        let id = ReplicaId::new((u128::from(i) << 32) | u128::from(incarnation));
        let replica = Replica::new(VirtualLog::new(id));
        match self.bug {
            Planted::Replica(bug) => replica.with_bug(bug),
            Planted::Loglet(bug) => replica.with_loglet_bug(bug),
            Planted::None => replica,
        }
    }

    fn tail_now(&self) -> Option<LogletId> {
        let stored = self.stores.meta().peek(&chain_key())?;
        Some(
            StoredChain::from_stored(stored)
                .ok()?
                .chain()
                .tail()
                .loglet(),
        )
    }

    fn pick_other(&mut self, not: u8) -> u8 {
        let n = self.replicas.len() as u64;
        let pick = u8::try_from(self.rng.below(n - 1)).unwrap_or(0);
        if pick >= not { pick + 1 } else { pick }
    }

    /// Sends a call from client `c` and remembers what it was for.
    fn issue(
        &mut self,
        c: usize,
        replica: u8,
        req: ReplicaRequest,
        what: What,
        first: u8,
        attempt: u32,
        now: Instant,
        out: &mut Outbox<Msg, Addr>,
    ) -> CallId {
        let client = &mut self.clients[c];
        client.seq += 1;
        let call = CallId::new((u64::try_from(c).unwrap_or(0) << CLIENT_SHIFT) | client.seq);
        self.calls.insert(
            call,
            CallInfo {
                client: u8::try_from(c).unwrap_or(0),
                replica,
                first_replica: first,
                attempt,
                sent: now,
                what,
                answered: false,
                superseded: false,
                lost: false,
            },
        );
        out.push((Msg::Call { call, req }, Addr::Replica(replica)));
        call
    }

    fn supersede(&mut self, call: CallId) {
        if let Some(info) = self.calls.get_mut(&call) {
            info.superseded = true;
        }
    }

    fn gen_txn(&mut self, c: usize) -> Option<Txn> {
        let mut raw = [0u8; 16];
        raw[0] = u8::try_from(c).ok()?;
        raw[1..9].copy_from_slice(&self.clients[c].seq.to_le_bytes());
        self.clients[c].seq += 1;
        let id = TxnId::new(raw);
        let mut keys: Vec<u8> = (1..=KEYS).collect();
        let shape = self.rng.below(1000);
        let ops = match shape {
            // Too large for any entry.
            0..=1 => 6,
            // Large enough that two of them do not share an entry.
            2..=4 => 3,
            _ => 1 + usize::try_from(self.rng.below(4)).unwrap_or(0),
        };
        let mut chosen = Vec::new();
        for _ in 0..ops {
            let at = usize::try_from(self.rng.below(keys.len() as u64)).unwrap_or(0);
            chosen.push(keys.remove(at));
        }
        let mut list = Vec::new();
        for k in chosen {
            let key = key_of(k);
            let cond = self.cond(c, &key);
            let op = if shape <= 4 {
                let len = if shape <= 1 { 65_536 } else { 60_000 };
                let value = Value::try_from(vec![k; len]).ok()?;
                Op::Put {
                    key,
                    value,
                    cond: None,
                }
            } else {
                match self.rng.below(100) {
                    0..=54 => {
                        let len = usize::try_from(1 + self.rng.below(8)).unwrap_or(1);
                        let byte = u8::try_from(self.rng.below(256)).unwrap_or(0);
                        Op::Put {
                            key,
                            value: Value::try_from(vec![byte; len]).ok()?,
                            cond,
                        }
                    }
                    55..=69 => Op::Delete { key, cond },
                    _ => Op::Check {
                        key,
                        cond: cond.unwrap_or(Condition::Exists),
                    },
                }
            };
            list.push(op);
        }
        Txn::new(id, list).ok()
    }

    /// A condition for an op on `key`, often using a version the client learned earlier.
    fn cond(&mut self, c: usize, key: &Key) -> Option<Condition> {
        match self.rng.below(100) {
            0..=59 => None,
            60..=66 => Some(Condition::Exists),
            67..=76 => Some(Condition::NotExists),
            _ => {
                let known = self.clients[c].known.get(key).copied();
                Some(Condition::VersionEq(match known {
                    Some(v) if self.rng.chance(750_000) => v,
                    _ => Version::new(
                        LogPos::new(self.rng.below(300)),
                        u16::try_from(self.rng.below(3)).unwrap_or(0),
                    ),
                }))
            }
        }
    }

    fn pick_replica(&mut self) -> u8 {
        u8::try_from(self.rng.below(self.replicas.len() as u64)).unwrap_or(0)
    }

    fn start_txn(&mut self, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
        let Some(txn) = self.gen_txn(c) else { return };
        let replica = self.pick_replica();
        let req = ReplicaRequest::Submit(txn.clone());
        let call = self.issue(c, replica, req, What::Txn(txn.id()), replica, 0, now, out);
        self.counts.submitted += 1;
        self.clients[c].txns.insert(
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

    fn start_read(&mut self, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
        let consistency = match (self.rng.below(100), self.clients[c].last_commit) {
            (0..=29, _) => ReadConsistency::Stale,
            (30..=64, _) | (_, None) => ReadConsistency::Linearizable,
            (_, Some(pos)) => ReadConsistency::AtLeast(pos),
        };
        let count = if self.rng.chance(500_000) {
            1
        } else {
            2 + self.rng.below(3)
        };
        let mut keys: Vec<u8> = (1..=KEYS).collect();
        let keys: Vec<Key> = (0..count)
            .map(|_| {
                let at = usize::try_from(self.rng.below(keys.len() as u64)).unwrap_or(0);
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
        let replica = self.pick_replica();
        let what = What::Read {
            consistency,
            keys: keys.clone(),
        };
        let call = self.issue(c, replica, req.clone(), what, replica, 0, now, out);
        self.counts.reads_issued += 1;
        self.clients[c].reads.push(PendingRead {
            call,
            req,
            consistency,
            keys,
            first: replica,
            attempt: 0,
            sent: now.get(),
        });
    }

    fn client_tick(&mut self, c: usize, now: Instant) -> Outbox<Msg, Addr> {
        let mut out = Vec::new();
        if self.clients[c].kind == Kind::Admin {
            self.admin_tick(c, now, &mut out);
            return out;
        }
        let late: Vec<TxnId> = self.clients[c]
            .txns
            .iter()
            .filter(|(_, p)| p.now || now.get().saturating_sub(p.sent) >= TIMEOUT)
            .map(|(id, _)| *id)
            .collect();
        for id in late {
            let Some(p) = self.clients[c].txns.get(&id) else {
                continue;
            };
            let (old, current, first, attempt) = (p.call, p.replica, p.first, p.attempt);
            let txn = p.txn.clone();
            let replica = self.pick_other(current);
            self.supersede(old);
            let call = self.issue(
                c,
                replica,
                ReplicaRequest::Submit(txn),
                What::Txn(id),
                first,
                attempt + 1,
                now,
                &mut out,
            );
            self.counts.retargets += 1;
            if let Some(p) = self.clients[c].txns.get_mut(&id) {
                (p.call, p.replica, p.attempt, p.sent, p.now) =
                    (call, replica, attempt + 1, now.get(), false);
            }
        }
        let late: Vec<usize> = self.clients[c]
            .reads
            .iter()
            .enumerate()
            .filter(|(_, r)| now.get().saturating_sub(r.sent) >= TIMEOUT)
            .map(|(i, _)| i)
            .collect();
        for i in late {
            let r = &self.clients[c].reads[i];
            let (old, req, consistency, keys, first, attempt) = (
                r.call,
                r.req.clone(),
                r.consistency,
                r.keys.clone(),
                r.first,
                r.attempt,
            );
            let previous = self.calls.get(&old).map_or(first, |info| info.replica);
            let replica = self.pick_other(previous);
            self.supersede(old);
            let what = What::Read { consistency, keys };
            let call = self.issue(c, replica, req, what, first, attempt + 1, now, &mut out);
            self.counts.read_retargets += 1;
            let r = &mut self.clients[c].reads[i];
            (r.call, r.sent, r.attempt) = (call, now.get(), attempt + 1);
        }
        if now.get() < DRAIN {
            let max_out = if self.clients[c].kind == Kind::Writer {
                8
            } else {
                0
            };
            if self.clients[c].txns.len() < max_out && self.rng.chance(600_000) {
                self.start_txn(c, now, &mut out);
            }
            let read_ppm = if self.clients[c].kind == Kind::Reader {
                500_000
            } else {
                200_000
            };
            if self.clients[c].reads.len() < 2 && self.rng.chance(read_ppm) {
                self.start_read(c, now, &mut out);
            }
        }
        out
    }

    fn admin_tick(&mut self, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
        if self.plan.round.is_none()
            && let Some(at) = self.plan.at.get(self.plan.done).copied()
            && now.get() >= at
            && let Some(after) = self.tail_now()
        {
            let new = self.configs[(self.plan.done + 1) % 2].clone();
            self.plan.round = Some(Round {
                after,
                new,
                call: None,
                sent: 0,
            });
        }
        let Some(round) = &self.plan.round else {
            return;
        };
        let waited = now.get().saturating_sub(round.sent);
        let due = match round.call {
            Some(_) => waited >= TIMEOUT,
            None => waited >= 20_000_000,
        };
        if !due {
            return;
        }
        let (old, after, new) = (round.call, round.after, round.new.clone());
        if let Some(old) = old {
            self.supersede(old);
        }
        let replica = self.pick_replica();
        let what = What::Extend {
            round: self.plan.done,
        };
        let call = self.issue(
            c,
            replica,
            ReplicaRequest::Extend { after, new },
            what,
            replica,
            0,
            now,
            out,
        );
        if let Some(round) = self.plan.round.as_mut() {
            round.call = Some(call);
            round.sent = now.get();
        }
    }

    /// What a client does with an answer.
    fn told(
        &mut self,
        call: CallId,
        replica: ReplicaId,
        immediate: bool,
        result: ReplicaResult,
        now: Instant,
    ) {
        let Some(info) = self.calls.get_mut(&call) else {
            return;
        };
        info.answered = true;
        let info = info.clone();
        let c = usize::from(info.client);
        match (&info.what, result) {
            (What::Txn(id), ReplicaResult::Txn(outcome)) => {
                self.ledger.txn_told(TxnTold {
                    replica,
                    txn: *id,
                    outcome,
                    at: now,
                });
                if immediate {
                    self.counts.dedup_immediate += 1;
                    self.counts.retry_dedup +=
                        u64::from(info.attempt > 0 && info.replica != info.first_replica);
                }
                let Some(p) = self.clients[c].txns.remove(id) else {
                    return;
                };
                // The client stops waiting for its other calls for this transaction.
                for other in self.calls.values_mut() {
                    if matches!(&other.what, What::Txn(t) if t == id) && other.client == info.client
                    {
                        other.superseded = true;
                    }
                }
                match outcome {
                    TxnOutcome::Committed(version) => {
                        self.counts.committed += 1;
                        let client = &mut self.clients[c];
                        client.last_commit = client.last_commit.max(Some(version.pos()));
                        for op in p.txn.ops() {
                            match op {
                                Op::Put { key, .. } => {
                                    client.known.insert(key.clone(), version);
                                }
                                Op::Delete { key, .. } => {
                                    client.known.remove(key);
                                }
                                Op::Check { .. } => {}
                            }
                        }
                    }
                    TxnOutcome::Aborted { .. } => self.counts.aborted += 1,
                }
            }
            (What::Txn(id), ReplicaResult::Refused(Refusal::TooLarge)) => {
                self.counts.too_large += 1;
                self.clients[c].txns.remove(id);
                for other in self.calls.values_mut() {
                    if matches!(&other.what, What::Txn(t) if t == id) {
                        other.superseded = true;
                    }
                }
            }
            (What::Txn(id), ReplicaResult::Refused(Refusal::Unavailable)) => {
                self.counts.unavailable_txn += 1;
                if let Some(p) = self.clients[c].txns.get_mut(id)
                    && p.call == call
                {
                    p.now = true;
                }
            }
            (
                What::Read { consistency, keys },
                result @ (ReplicaResult::Got { .. } | ReplicaResult::GotMany { .. }),
            ) => {
                let (at, found) = match result {
                    ReplicaResult::Got { at, found } => (at, vec![found]),
                    ReplicaResult::GotMany { at, found } => (at, found),
                    _ => return,
                };
                match consistency {
                    ReadConsistency::Stale => self.counts.stale += 1,
                    ReadConsistency::Linearizable => self.counts.linearizable += 1,
                    ReadConsistency::AtLeast(_) => {
                        self.counts.at_least += 1;
                        self.counts.at_least_waited += u64::from(!immediate);
                    }
                }
                let client = &mut self.clients[c];
                for (key, f) in keys.iter().zip(&found) {
                    if let Some((v, _)) = f {
                        client.known.insert(key.clone(), *v);
                    }
                }
                client.reads.retain(|r| r.keys != *keys || r.call != call);
                self.ledger.read_told(ReadTold {
                    replica,
                    consistency: *consistency,
                    started: info.sent,
                    told: now,
                    at,
                    keys: keys.clone(),
                    found,
                });
            }
            (What::Read { .. }, ReplicaResult::Refused(_)) => {
                self.counts.unavailable_read += 1;
                self.clients[c].reads.retain(|r| r.call != call);
            }
            (What::Extend { round }, ReplicaResult::Extend(result)) if *round == self.plan.done => {
                match result {
                    ExtendResult::Extended { .. } => self.counts.extended += 1,
                    ExtendResult::AlreadyExtended { .. } => self.counts.already += 1,
                    ExtendResult::Diverged { .. } | ExtendResult::Exhausted => {
                        self.bad_extend = Some(result);
                    }
                }
                for other in self.calls.values_mut() {
                    if matches!(&other.what, What::Extend { round: r } if r == round) {
                        other.superseded = true;
                    }
                }
                self.plan.round = None;
                self.plan.done += 1;
            }
            (What::Extend { round }, ReplicaResult::Refused(_)) if *round == self.plan.done => {
                if let Some(r) = self.plan.round.as_mut()
                    && r.call == Some(call)
                {
                    r.call = None;
                    r.sent = now.get();
                }
            }
            _ => {}
        }
    }

    /// Routes what replica `i` sent: answers to the calling clients, store calls to the stores.
    fn route(
        &mut self,
        i: usize,
        out: Outbox<ReplicaMsg, ReplicaDest>,
        in_reply_to: Option<CallId>,
    ) -> Outbox<Msg, Addr> {
        let replica = self.replicas[i].id();
        let mut bus = Vec::new();
        for (msg, dest) in out {
            match (dest, msg) {
                (ReplicaDest::Caller, ReplicaMsg::Done { call, result }) => {
                    let immediate = in_reply_to == Some(call);
                    if !immediate {
                        self.ledger
                            .answer_sent_later(replica, self.incarnations[i], call);
                    }
                    let to = Addr::Client(client_of(call));
                    bus.push((
                        Msg::Done {
                            call,
                            replica,
                            immediate,
                            result,
                        },
                        to,
                    ));
                }
                (ReplicaDest::Log(dest), ReplicaMsg::Log(msg)) => {
                    let from = u8::try_from(i).unwrap_or(0);
                    bus.push((Msg::ToStore { from, dest, msg }, Addr::Stores));
                }
                _ => {}
            }
        }
        bus
    }
}

impl World for Cluster {
    type Msg = Msg;
    type Addr = Addr;

    fn addrs(&self) -> Vec<Addr> {
        let mut all = self.crashable();
        all.push(Addr::Stores);
        all
    }

    fn crashable(&self) -> Vec<Addr> {
        let replicas = (0..u8::try_from(self.replicas.len()).unwrap_or(0)).map(Addr::Replica);
        let clients = (0..u8::try_from(self.clients.len()).unwrap_or(0)).map(Addr::Client);
        replicas.chain(clients).collect()
    }

    fn crash(&mut self, addr: Addr) {
        match addr {
            Addr::Replica(i) => {
                self.incarnations[usize::from(i)] += 1;
                let old = &self.replicas[usize::from(i)];
                self.counts.ignored_calls += old.ignored_calls();
                self.counts.busy_retries += old.busy_retries();
                self.counts.paged_on += old.log().stats().paged_on;
                let fresh = self.spawn(i);
                self.replicas[usize::from(i)] = fresh;
            }
            Addr::Client(i) => {
                let client = &mut self.clients[usize::from(i)];
                *client = Client {
                    seq: client.seq,
                    ..Client::new(client.kind)
                };
                for info in self.calls.values_mut().filter(|c| c.client == i) {
                    if !info.answered && !info.superseded {
                        info.lost = true;
                    }
                }
                if let Some(round) = self.plan.round.as_mut()
                    && self.clients[usize::from(i)].kind == Kind::Admin
                {
                    round.call = None;
                    round.sent = 0;
                }
            }
            Addr::Stores => {}
        }
    }

    fn receive(&mut self, to: Addr, msg: Msg, now: Instant) -> Outbox<Msg, Addr> {
        match (to, msg) {
            (Addr::Replica(i), Msg::Call { call, req }) => {
                let submit = matches!(req, ReplicaRequest::Submit(_));
                let out =
                    self.replicas[usize::from(i)].receive(ReplicaMsg::Call { call, req }, now);
                let sent = self.route(usize::from(i), out, Some(call));
                let answered = sent
                    .iter()
                    .any(|(m, _)| matches!(m, Msg::Done { call: c, .. } if *c == call));
                let replica = self.replicas[usize::from(i)].id();
                let incarnation = self.incarnations[usize::from(i)];
                self.ledger
                    .call_delivered(replica, incarnation, call, submit, answered);
                sent
            }
            (Addr::Replica(i), Msg::FromStore(m)) => {
                let out = self.replicas[usize::from(i)].receive(ReplicaMsg::Log(m), now);
                self.route(usize::from(i), out, None)
            }
            (
                Addr::Client(_),
                Msg::Done {
                    call,
                    replica,
                    immediate,
                    result,
                },
            ) => {
                self.told(call, replica, immediate, result, now);
                Vec::new()
            }
            (Addr::Stores, Msg::ToStore { from, dest, msg }) => {
                if now.get() >= QUIET {
                    self.set_faults(StoreFaults::default());
                }
                let Some(store) = self.stores.store_for(&dest) else {
                    return Vec::new();
                };
                let reply = match msg {
                    VirtualMsg::ToMeta { id, req } => VirtualMsg::FromMeta {
                        id,
                        resp: store.handle(req),
                    },
                    VirtualMsg::ToLoglet { loglet, id, req } => VirtualMsg::FromLoglet {
                        loglet,
                        id,
                        resp: store.handle(req),
                    },
                    _ => return Vec::new(),
                };
                vec![(Msg::FromStore(reply), Addr::Replica(from))]
            }
            _ => Vec::new(),
        }
    }

    fn tick(&mut self, to: Addr, now: Instant) -> Outbox<Msg, Addr> {
        match to {
            Addr::Replica(i) => {
                let out = self.replicas[usize::from(i)].tick(now);
                self.route(usize::from(i), out, None)
            }
            Addr::Client(i) => self.client_tick(usize::from(i), now),
            Addr::Stores => Vec::new(),
        }
    }
}

struct Invariants {
    history: ChainHistory,
    /// The committed log, in position order, read from the stores.
    log: Vec<(LogPos, DataEntry)>,
    watch: ReplicaWatch,
    /// Stores, ledger and applied positions at the last check.
    last: Option<(u64, usize, Vec<(ReplicaId, LogPos)>)>,
    events: u64,
    /// The largest stored entry, in bytes.
    largest: usize,
}

fn violated(v: ReplicaViolation) -> Violation {
    Violation(format!("{:?} at {:?} pos {:?}", v.kind, v.replica, v.pos))
}

impl Invariants {
    fn new() -> Self {
        Self {
            history: ChainHistory::new(),
            log: Vec::new(),
            watch: ReplicaWatch::new(DEDUP_WINDOW),
            last: None,
            events: 0,
            largest: 0,
        }
    }

    /// Reads the committed entries the stores hold beyond those already known: from position
    /// zero, each entry from the loglet the latest chain assigns its position to, stopping at
    /// the first position with no data entry.
    fn refresh_log(&mut self, world: &Cluster) -> Result<(), Violation> {
        self.history
            .observe(world.stores.meta().peek(&chain_key()))
            .map_err(|v| Violation(format!("{v:?}")))?;
        let Some(chain) = self.history.latest().map(StoredChain::chain) else {
            return Ok(());
        };
        loop {
            let next = LogPos::new(u64::try_from(self.log.len()).unwrap_or(0));
            let Some(seg) = chain.locate(next) else { break };
            let slot = LogletLayout::new(seg.loglet(), seg.start()).slot_key(next);
            let item = world
                .stores
                .loglet_store(seg.config())
                .and_then(|s| s.peek(&slot));
            let Some(item) = item else { break };
            let bytes = item.value().as_bytes();
            if bytes.len() > MAX_ENTRY_BYTES {
                return Err(Violation(format!(
                    "entry at {next:?} holds {} bytes",
                    bytes.len()
                )));
            }
            self.largest = self.largest.max(bytes.len());
            match decode_entry(bytes) {
                Ok(EntryV::V1(Entry::Data(data))) => self.log.push((next, data)),
                Ok(EntryV::V1(Entry::Seal)) => break,
                Err(_) => return Err(Violation(format!("undecodable entry at {next:?}"))),
            }
        }
        Ok(())
    }

    fn views(world: &Cluster) -> Vec<ReplicaView<'_>> {
        world
            .replicas
            .iter()
            .map(|r| ReplicaView {
                replica: r.id(),
                state: r.state(),
            })
            .collect()
    }

    /// The checks that look at whole logs and ledgers, which are too slow to run on every event.
    fn full(&self, world: &Cluster) -> Result<(), ReplicaViolation> {
        let mut snapshot = ReplicaSnapshot::new(&self.log, DEDUP_WINDOW);
        for view in Self::views(world) {
            snapshot.add_view(view);
        }
        matches_reference(&snapshot, &world.ledger)?;
        commits_at_most_once(&snapshot, &world.ledger)?;
        replicas_converge(&snapshot)
    }
}

impl Checker<Cluster> for Invariants {
    fn check(
        &mut self,
        world: &Cluster,
        _: &Event<Msg, Addr>,
        _: Instant,
    ) -> Result<(), Violation> {
        if let Some(r) = world.bad_extend {
            return Err(Violation(format!("admin extend answered {r:?}")));
        }
        answered_once(&world.ledger).map_err(violated)?;
        self.events += 1;
        let writes = world.stores.writes();
        let applied: Vec<_> = world
            .replicas
            .iter()
            .map(|r| (r.id(), r.state().applied()))
            .collect();
        let now = (writes, world.ledger.records(), applied);
        let periodic = self.events.is_multiple_of(2048);
        let prev = self.last.replace(now.clone());
        if prev.as_ref().is_none_or(|p| p.0 != writes) {
            self.refresh_log(world)?;
        }
        let applied_moved = prev.as_ref().map(|p| &p.2) != Some(&now.2);
        if prev.as_ref() == Some(&now) && !periodic {
            return Ok(());
        }
        let views = Self::views(world);
        let ledger = &world.ledger;
        self.watch
            .against_model(&self.log, &views, ledger)
            .map_err(violated)?;
        self.watch.outcomes(ledger).map_err(violated)?;
        self.watch.linearizable(ledger).map_err(violated)?;
        self.watch.at_least(ledger).map_err(violated)?;
        self.watch.stale(ledger).map_err(violated)?;
        if periodic {
            self.full(world).map_err(violated)?;
        } else if applied_moved {
            let mut snapshot = ReplicaSnapshot::new(&self.log, DEDUP_WINDOW);
            for v in &views {
                snapshot.add_view(*v);
            }
            replicas_converge(&snapshot).map_err(violated)?;
        }
        Ok(())
    }
}

fn seed_count() -> u64 {
    std::env::var("SIM_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(150)
}

fn config() -> SimConfig {
    SimConfig {
        max_events: 3_000_000,
        max_time: MAX_TIME,
        drop_ppm: 20_000,
        dup_ppm: 20_000,
        delay_ppm: 30_000,
        extra_delay_max: 100_000_000,
        crash_ppm: 8_000,
        down_min: 20_000_000,
        down_max: 80_000_000,
        faults_until: QUIET,
        ..SimConfig::default()
    }
}

/// How often a listing with more items than it returns is cut short, in parts per million.
const SHORT_PAGE_PPM: u32 = 150_000;

fn store_faults() -> StoreFaults {
    StoreFaults {
        write_unavailable_ppm: 30_000,
        write_throttled_ppm: 30_000,
        write_indeterminate_ppm: 60_000,
        read_unavailable_ppm: 20_000,
        read_throttled_ppm: 20_000,
        overwrite_ppm: 0,
    }
}

/// One or two extends, at increasing random times between 5% and 40% of the run.
fn extend_plan(seed: u64) -> Vec<u64> {
    let mut rng = Rng::new(sub_seed(seed ^ 0xe47e));
    let count = 1 + rng.below(2);
    let mut at: Vec<u64> = (0..count)
        .map(|_| rng.range(MAX_TIME / 20, MAX_TIME / 10 * 4))
        .collect();
    at.sort_unstable();
    at
}

struct Outcome {
    report: RunReport,
    late: Option<String>,
    counts: Counts,
    short_pages: u64,
    model: RefStats,
    entries: u64,
    txns_in_entries: u64,
    multi: u64,
    largest: usize,
    unanswered: u64,
    detail: Vec<String>,
    superseded: u64,
    lost: u64,
    unanswered_quiet: u64,
    planned: usize,
    extends_done: usize,
    segments: usize,
    replicas_crashed: u32,
    replayed: u32,
    converged: bool,
    drained: bool,
}

fn run_seed(seed: u64, bug: Planted) -> Outcome {
    let replicas = 3 + u8::try_from(seed % 3).unwrap_or(0);
    let writers = 4 + u8::try_from(seed / 3 % 3).unwrap_or(0);
    let readers = 2 + u8::try_from(seed / 9 % 2).unwrap_or(0);
    let plan = extend_plan(seed);
    let planned = plan.len();
    let mut world = Cluster::new(seed, replicas, writers, readers, plan, bug);
    world.set_faults(store_faults());
    let mut checker = Invariants::new();
    let report = run(seed, &config(), &mut world, &mut checker);
    for r in &world.replicas {
        world.counts.ignored_calls += r.ignored_calls();
        world.counts.busy_retries += r.busy_retries();
        world.counts.paged_on += r.log().stats().paged_on;
    }
    let late = if report.failure.is_none() {
        checker
            .full(&world)
            .err()
            .map(|v| format!("{:?} at {:?} pos {:?}", v.kind, v.replica, v.pos))
    } else {
        None
    };
    let end = LogPos::new(u64::try_from(checker.log.len()).unwrap_or(0));
    let live = |i: &&Replica| i.state().applied() == end;
    let unanswered = |quiet: bool| {
        world
            .calls
            .values()
            .filter(|c| !c.answered && !c.superseded && !c.lost)
            .filter(|c| !quiet || c.sent.get() >= QUIET)
            .count() as u64
    };
    Outcome {
        late,
        counts: world.counts,
        short_pages: world.stores.short_pages(),
        model: checker.watch.model().stats(),
        entries: checker.log.len() as u64,
        txns_in_entries: checker.log.iter().map(|(_, e)| e.txns().len() as u64).sum(),
        multi: checker
            .log
            .iter()
            .filter(|(_, e)| e.txns().len() > 1)
            .count() as u64,
        largest: checker.largest,
        unanswered: unanswered(false),
        detail: world
            .calls
            .iter()
            .filter(|(_, c)| !c.answered && !c.superseded && !c.lost)
            .map(|(k, c)| format!("{k:?} {c:?}"))
            .collect(),
        unanswered_quiet: unanswered(true),
        superseded: world
            .calls
            .values()
            .filter(|c| c.superseded && !c.answered)
            .count() as u64,
        lost: world.calls.values().filter(|c| c.lost).count() as u64,
        planned,
        extends_done: world.plan.done,
        segments: checker
            .history
            .latest()
            .map_or(0, |c| c.chain().sealed().len() + 1),
        replicas_crashed: world.incarnations.iter().filter(|n| **n > 0).count() as u32,
        replayed: world
            .replicas
            .iter()
            .zip(&world.incarnations)
            .filter(|(r, n)| **n > 0 && live(r) && end.get() > 0)
            .count() as u32,
        converged: world.replicas.iter().all(|r| live(&r)),
        drained: world
            .replicas
            .iter()
            .all(|r| r.queued() == 0 && r.waiting_reads() == 0 && r.pending_txns() == 0),
        report,
    }
}

/// Runs each seed of one parity twice and requires the same trace hash, event count, final
/// time, fault counts, client counts and log length. The two halves are separate tests so the
/// test runner can run them side by side.
fn deterministic_seeds(parity: u64) {
    for seed in (parity..seed_count()).step_by(2) {
        let (a, b) = (run_seed(seed, Planted::None), run_seed(seed, Planted::None));
        let key = |o: &Outcome| {
            (
                o.report.hash,
                o.report.event_count,
                o.report.final_time,
                o.report.faults,
                format!("{:?}", o.counts),
                o.entries,
            )
        };
        assert_eq!(key(&a), key(&b), "seed {seed}");
    }
}

#[test]
fn faulty_runs_are_deterministic_even_seeds() {
    deterministic_seeds(0);
}

#[test]
fn faulty_runs_are_deterministic_odd_seeds() {
    deterministic_seeds(1);
}

fn add_model(total: &mut RefStats, s: &RefStats) {
    total.add(s);
}

#[test]
fn correct_replicas_hold_and_complete() {
    let n = seed_count();
    let mut faults = FaultCounts::default();
    let (mut counts, mut model) = (Counts::default(), RefStats::default());
    let (mut entries, mut txns, mut multi, mut events) = (0u64, 0u64, 0u64, 0u64);
    let (mut largest, mut big, mut short_pages) = (0usize, 0u64, 0u64);
    let (mut superseded, mut lost, mut crash_seeds, mut replay_seeds) = (0u64, 0u64, 0u64, 0u64);
    let (mut segments2, mut extends, mut planned) = (0u64, 0usize, 0usize);
    for seed in 0..n {
        let o = run_seed(seed, Planted::None);
        assert!(
            o.report.failure.is_none(),
            "seed {seed}: {:?}",
            o.report.failure
        );
        assert!(o.late.is_none(), "seed {seed}: {:?}", o.late);
        assert_eq!(o.report.stop, Stop::MaxTime, "seed {seed}");
        assert_eq!(
            o.unanswered, 0,
            "seed {seed}: calls left unanswered {:#?}",
            o.detail
        );
        assert_eq!(o.unanswered_quiet, 0, "seed {seed}");
        assert_eq!(
            o.extends_done, o.planned,
            "seed {seed}: extend did not finish"
        );
        assert!(
            o.converged,
            "seed {seed}: replicas did not reach the end of the log"
        );
        assert!(o.drained, "seed {seed}: queues or waiting reads left");
        faults.dropped += o.report.faults.dropped;
        faults.duplicated += o.report.faults.duplicated;
        faults.crashed += o.report.faults.crashed;
        faults.delayed += o.report.faults.delayed;
        faults.lost_while_down += o.report.faults.lost_while_down;
        let c = &o.counts;
        counts.submitted += c.submitted;
        counts.retargets += c.retargets;
        counts.reads_issued += c.reads_issued;
        counts.read_retargets += c.read_retargets;
        counts.dedup_immediate += c.dedup_immediate;
        counts.retry_dedup += c.retry_dedup;
        counts.too_large += c.too_large;
        counts.unavailable_txn += c.unavailable_txn;
        counts.unavailable_read += c.unavailable_read;
        counts.committed += c.committed;
        counts.aborted += c.aborted;
        counts.stale += c.stale;
        counts.linearizable += c.linearizable;
        counts.at_least += c.at_least;
        counts.at_least_waited += c.at_least_waited;
        counts.extended += c.extended;
        counts.already += c.already;
        counts.ignored_calls += c.ignored_calls;
        counts.busy_retries += c.busy_retries;
        counts.paged_on += c.paged_on;
        short_pages += o.short_pages;
        add_model(&mut model, &o.model);
        entries += o.entries;
        txns += o.txns_in_entries;
        multi += o.multi;
        largest = largest.max(o.largest);
        big += u64::from(o.largest > 180_000);
        events += o.report.event_count;
        superseded += o.superseded;
        lost += o.lost;
        crash_seeds += u64::from(o.replicas_crashed > 0);
        replay_seeds += u64::from(o.replayed > 0);
        segments2 += u64::from(o.segments >= 2);
        extends += o.extends_done;
        planned += o.planned;
    }
    eprintln!("seeds {n}: events {events}, faults {faults:?}");
    eprintln!("counts {counts:?}");
    eprintln!(
        "short pages returned {short_pages}; listings that went on because a page was not exhausted {}",
        counts.paged_on
    );
    assert!(short_pages > 0 && counts.paged_on > 0);
    eprintln!("reference model {model:?}");
    eprintln!(
        "entries {entries}, txns in entries {txns} (avg {:.2} per entry), entries with 2+ txns {multi}",
        txns as f64 / entries.max(1) as f64
    );
    eprintln!(
        "largest entry {largest} bytes (limit {MAX_ENTRY_BYTES}); seeds with an entry over 180000 bytes {big}"
    );
    eprintln!(
        "calls superseded by a retarget {superseded}; lost to a client crash {lost}; unanswered 0"
    );
    eprintln!(
        "seeds with a replica crash {crash_seeds}; of those, a crashed replica replayed to the end of the log {replay_seeds}; seeds with 2+ segments {segments2}; extends {extends}/{planned}"
    );
    for (name, v) in [
        ("multi-txn entries", multi),
        ("too large", counts.too_large),
        ("retargets", counts.retargets),
        ("dedup immediate", counts.dedup_immediate),
        ("retry dedup", counts.retry_dedup),
        ("key exists", model.key_exists),
        ("key missing", model.key_missing),
        ("version mismatch", model.version_mismatch),
        ("committed", counts.committed),
        ("linearizable", counts.linearizable),
        ("at least waited", counts.at_least_waited),
        ("stale", counts.stale),
        ("extended", counts.extended),
        ("ignored duplicate calls", counts.ignored_calls),
        ("crash then replay", replay_seeds),
    ] {
        assert!(v > 0, "no coverage: {name}");
    }
}

fn planted_sweep(name: &str, bug: Planted) {
    let n = seed_count();
    let hits: Vec<_> = (0..n)
        .map(|s| run_seed(s, bug))
        .filter(|o| o.report.failure.is_some() || o.late.is_some())
        .collect();
    eprintln!(
        "{name}: violation in {} of {n} seeds ({}/10000)",
        hits.len(),
        hits.len() as u64 * 10_000 / n
    );
    let first = hits.first().expect("bug not caught");
    let what = first
        .report
        .failure
        .clone()
        .map(|f| format!("event_index={} {}", f.event_index, f.message))
        .or(first.late.clone());
    eprintln!("{name}: first seed={} {what:?}", first.report.seed);
    let again = run_seed(first.report.seed, bug);
    assert_eq!(
        (
            again.report.failure.clone(),
            again.report.hash,
            again.late.clone()
        ),
        (
            first.report.failure.clone(),
            first.report.hash,
            first.late.clone()
        )
    );
}

#[test]
fn early_commit_is_caught() {
    planted_sweep("early-commit", Planted::Replica(ReplicaBug::EarlyCommit));
}

#[test]
fn unsynced_linearizable_read_is_caught() {
    planted_sweep(
        "skip-tail-check",
        Planted::Replica(ReplicaBug::SkipTailCheck),
    );
}

#[test]
fn at_least_off_by_one_is_caught() {
    planted_sweep(
        "at-least-off-by-one",
        Planted::Replica(ReplicaBug::AtLeastOffByOne),
    );
}

#[test]
fn short_page_is_end_is_caught() {
    planted_sweep("short-page-is-end", Planted::Loglet(Bug::ShortPageIsEnd));
}
