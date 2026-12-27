//! An Extend that stops halfway leaves the tail loglet sealed while the chain record does not name
//! the next loglet yet. These tests send linearizable reads to a server that is behind while the
//! log is in that state. One test sends the read after a finished Extend, to a server that was idle
//! during it.
//!
//! The servers are real `Replica` state machines with their production constants, over one
//! in-memory store. The tests use only the public interface: `receive`, `tick`, and the store
//! requests that the replicas send. Time is simulated.
use pulicat_core::{
    CallId, Chain, ExtendResult, Instant, Key, LogPos, LogletConfig, LogletId, Op, Outbox,
    READ_WAIT_NANOS, ReadConsistency, Refusal, Replica, ReplicaDest, ReplicaId, ReplicaMsg,
    ReplicaRequest, ReplicaResult, ReqId, StateMachine, StoreKey, StoreRequest, TableName, Txn,
    TxnId, TxnOutcome, Value, Version, VirtualLog, VirtualMsg, WallTime, chain_create_request,
};
use pulicat_sim::{MemStore, StoreFaults};
use std::collections::{BTreeMap, VecDeque};

const SEC: u64 = 1_000_000_000;

/// The server's default tick interval.
const TICK: u64 = SEC / 20;

/// The most store requests that one server gets answered per tick.
const ANSWERS_PER_TICK: usize = 10;

/// How many entries the log holds below the seal. A replica applies at most 64 at a time.
const ENTRIES: u64 = 200;

/// A store request that a replica has sent and the store has not served yet.
enum Pending {
    Meta(ReqId, StoreRequest),
    Loglet(LogletId, ReqId, StoreRequest),
}

/// One server: a replica, its store requests on the way, and the answers it gave its clients.
struct Server {
    replica: Replica,
    wire: VecDeque<Pending>,
    answers: BTreeMap<u64, ReplicaResult>,
    next_call: u64,
}

impl Server {
    /// A server that has just started, with an empty state.
    fn start(id: u128) -> Self {
        Self {
            replica: Replica::new(VirtualLog::new(ReplicaId::new(id))),
            wire: VecDeque::new(),
            answers: BTreeMap::new(),
            next_call: 0,
        }
    }

    /// Sorts what the replica sends: answers to clients, and requests to the store.
    fn route(&mut self, sent: Outbox<ReplicaMsg, ReplicaDest>) {
        for (msg, _) in sent {
            match msg {
                ReplicaMsg::Done { call, result } => {
                    self.answers.insert(call.get(), result);
                }
                ReplicaMsg::Log(VirtualMsg::ToMeta { id, req }) => {
                    self.wire.push_back(Pending::Meta(id, req));
                }
                ReplicaMsg::Log(VirtualMsg::ToLoglet { loglet, id, req }) => {
                    self.wire.push_back(Pending::Loglet(loglet, id, req));
                }
                other => panic!("a replica does not send this: {other:?}"),
            }
        }
    }

    /// A client sends `req` to this server. Returns the call's number in `answers`.
    fn call(&mut self, req: ReplicaRequest, now: u64) -> u64 {
        let call = self.next_call;
        self.next_call += 1;
        let msg = ReplicaMsg::Call {
            call: CallId::new(call),
            req,
        };
        let sent = self.replica.receive(msg, Instant::new(now));
        self.route(sent);
        call
    }

    fn tick(&mut self, now: u64) {
        let sent = self.replica.tick(Instant::new(now));
        self.route(sent);
    }

    /// The store serves this server's oldest request, and the reply reaches the replica.
    /// Returns false if there is no request.
    fn serve_one(&mut self, store: &mut MemStore, now: u64) -> bool {
        let at = WallTime::new(now / 1_000_000);
        let reply = match self.wire.pop_front() {
            None => return false,
            Some(Pending::Meta(id, req)) => VirtualMsg::FromMeta {
                id,
                resp: store.handle_at(req, at),
            },
            Some(Pending::Loglet(loglet, id, req)) => VirtualMsg::FromLoglet {
                loglet,
                id,
                resp: store.handle_at(req, at),
            },
        };
        let sent = self
            .replica
            .receive(ReplicaMsg::Log(reply), Instant::new(now));
        self.route(sent);
        true
    }

    /// One tick, and the store's answers until the next one.
    fn step(&mut self, store: &mut MemStore, now: u64) {
        self.tick(now);
        for _ in 0..ANSWERS_PER_TICK {
            if !self.serve_one(store, now) {
                break;
            }
        }
    }

    /// The first position this server has not applied.
    fn applied(&self) -> u64 {
        self.replica.state().applied().get()
    }
}

/// Two servers of one table, the store they share, and the clock.
struct Table {
    store: MemStore,
    a: Server,
    b: Server,
    now: u64,
}

impl Table {
    /// Both servers run for `nanos`.
    fn run(&mut self, nanos: u64) {
        let end = self.now + nanos;
        while self.now < end {
            self.now += TICK;
            for server in [&mut self.a, &mut self.b] {
                server.step(&mut self.store, self.now);
            }
        }
    }

    /// Server B answers `req` while server A does nothing.
    fn ask_b(&mut self, req: ReplicaRequest) -> ReplicaResult {
        let call = self.b.call(req, self.now);
        for _ in 0..100 {
            if let Some(answer) = self.b.answers.get(&call) {
                return answer.clone();
            }
            self.now += TICK;
            self.b.step(&mut self.store, self.now);
        }
        panic!("server B does not answer")
    }

    /// The operator replaces the first loglet through B, and B commits a write in the next one,
    /// while server A does nothing.
    fn extend_and_write(&mut self) {
        let extended = self.ask_b(extend());
        assert!(
            matches!(
                extended,
                ReplicaResult::Extend(ExtendResult::Extended { .. })
            ),
            "{extended:?}"
        );
        let written = self.ask_b(put(ENTRIES, "new"));
        assert_eq!(committed_at(&written), Some(ENTRIES));
    }
}

fn key() -> Key {
    Key::try_from(b"k".to_vec()).unwrap()
}

fn value(text: &str) -> Value {
    Value::try_from(text.as_bytes().to_vec()).unwrap()
}

/// A transaction with the id `id` that puts `text` at the key.
fn put(id: u64, text: &str) -> ReplicaRequest {
    let mut txn_id = [0_u8; 16];
    txn_id[..8].copy_from_slice(&id.to_be_bytes());
    let op = Op::Put {
        key: key(),
        value: value(text),
        cond: None,
    };
    ReplicaRequest::Submit(Txn::new(TxnId::new(txn_id), vec![op]).unwrap())
}

fn get(consistency: ReadConsistency) -> ReplicaRequest {
    ReplicaRequest::Get {
        key: key(),
        consistency,
    }
}

/// The position of the commit that `answer` reports, if it reports one.
fn committed_at(answer: &ReplicaResult) -> Option<u64> {
    match answer {
        ReplicaResult::Txn(TxnOutcome::Committed { version, .. }) => Some(version.pos().get()),
        _ => None,
    }
}

fn config() -> LogletConfig {
    LogletConfig::Dynamo {
        table: TableName::try_from("pulicat-log".to_string()).unwrap(),
    }
}

/// The operator's request to replace the first loglet.
fn extend() -> ReplicaRequest {
    ReplicaRequest::Extend {
        after: LogletId::new(1),
        new: config(),
    }
}

/// What a read answers once the write of `extend_and_write` is applied.
fn new_write() -> ReplicaResult {
    ReplicaResult::Got {
        at: LogPos::new(ENTRIES + 1),
        found: Some((Version::new(LogPos::new(ENTRIES), 0), value("new"))),
    }
}

/// Server B has committed `ENTRIES` entries. Server A has just started and has applied nothing.
fn written_log() -> Table {
    let mut store = MemStore::new(1, StoreFaults::default());
    store.handle(chain_create_request(&Chain::genesis(config())).unwrap());
    let mut table = Table {
        store,
        a: Server::start(0xA),
        b: Server::start(0xB),
        now: 0,
    };
    for n in 0..ENTRIES {
        assert_eq!(committed_at(&table.ask_b(put(n, "old"))), Some(n));
    }
    table
}

/// The log of `written_log`, after the server that ran the Extend wrote the seal and stopped before
/// it wrote the chain record.
fn interrupted_extend() -> Table {
    let mut table = written_log();
    let mut stopped = Server::start(0xC);
    stopped.call(extend(), table.now);
    while !matches!(
        stopped.wire.front(),
        Some(Pending::Meta(_, StoreRequest::PutIfVersion { .. }))
    ) {
        let served = stopped.serve_one(&mut table.store, table.now);
        assert!(served, "the Extend does not get to the chain write");
    }
    let seal = StoreKey::for_slot(LogletId::new(1), LogPos::new(ENTRIES));
    assert!(table.store.peek(&seal).is_some());
    table
}

/// Every entry below the seal is committed, so A applies all of them whatever reads it holds.
#[test]
fn a_linearizable_read_does_not_stop_the_replica_below_a_seal() {
    let mut table = interrupted_extend();
    // A asks for its first entries, and then the reads arrive.
    table.a.tick(table.now);
    let linearizable = table.a.call(get(ReadConsistency::Linearizable), table.now);
    let last = LogPos::new(ENTRIES - 1);
    let at_least = table.a.call(get(ReadConsistency::AtLeast(last)), table.now);

    table.run(SEC);
    assert_eq!(table.a.applied(), ENTRIES);
    assert_eq!(table.a.replica.state(), table.b.replica.state());
    let last_write = ReplicaResult::Got {
        at: LogPos::new(ENTRIES),
        found: Some((Version::new(last, 0), value("old"))),
    };
    assert_eq!(table.a.answers.get(&at_least), Some(&last_write));
    // A cannot know yet where the log ends, so the linearizable read waits until its time is up.
    assert_eq!(table.a.answers.get(&linearizable), None);
    table.run(READ_WAIT_NANOS);
    let refused = ReplicaResult::Refused(Refusal::Unavailable);
    assert_eq!(table.a.answers.get(&linearizable), Some(&refused));
}

/// The operator repeats the Extend through B, and B commits a write in the next loglet. A has not
/// heard of either: its copy of the chain record still ends with the sealed loglet.
#[test]
fn a_linearizable_read_sees_a_write_in_the_loglet_after_the_seal() {
    let mut table = interrupted_extend();
    table.a.tick(table.now);
    let early = table.a.call(get(ReadConsistency::Linearizable), table.now);
    table.run(SEC);

    table.extend_and_write();
    let late = table.a.call(get(ReadConsistency::Linearizable), table.now);

    table.run(SEC);
    for call in [early, late] {
        assert_eq!(table.a.answers.get(&call), Some(&new_write()));
    }

    // A also writes again.
    let write = table.a.call(put(ENTRIES + 1, "newer"), table.now);
    table.run(SEC);
    let position = table.a.answers.get(&write).and_then(committed_at);
    assert_eq!(position, Some(ENTRIES + 1));
    assert_eq!(table.a.replica.state(), table.b.replica.state());
}

/// A has applied every entry and is idle while B replaces the loglet and commits a write in the next
/// one. A still takes the sealed loglet for the tail, so its tail check finds the seal. The write
/// was acknowledged before the read arrived, so A must not answer with the value below the seal.
#[test]
fn a_linearizable_read_at_an_idle_server_sees_a_write_in_the_loglet_after_the_seal() {
    let mut table = written_log();
    table.run(SEC);
    assert_eq!(table.a.applied(), ENTRIES);
    assert!(table.a.wire.is_empty(), "A is not idle");

    table.extend_and_write();
    let read = table.a.call(get(ReadConsistency::Linearizable), table.now);
    let sealed = LogletId::new(1);
    assert!(
        matches!(table.a.wire.front(), Some(Pending::Loglet(asked, ..)) if *asked == sealed),
        "A does not check the tail in the sealed loglet"
    );
    // A gets no tick here, so it reads the chain record only because it has found the seal.
    while !matches!(table.a.wire.front(), Some(Pending::Meta(..))) {
        let served = table.a.serve_one(&mut table.store, table.now);
        assert!(served, "A does not find the seal");
    }
    assert_eq!(table.a.answers.get(&read), None);

    // The stores answer, so the read does not have to wait until its time is up.
    table.run(SEC);
    assert_eq!(table.a.answers.get(&read), Some(&new_write()));
}
