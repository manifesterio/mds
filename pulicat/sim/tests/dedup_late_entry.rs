//! A transaction is applied once, however long a server takes to store its own copy of it.
//!
//! Each test drives two real `Replica` state machines, A and B, over one in-memory store. A
//! replica here is what one pulicat server runs: `VirtualLog`, `CasLoglet` and `KvState` with the
//! production dedup window of 8,192 log positions. The tests use only the public interface:
//! `receive`, `tick`, and the store requests that the replicas send. They decide when each store
//! request is served.
use pulicat_core::{
    CallId, Chain, DEDUP_WINDOW, Instant, Key, LogletConfig, LogletId, Op, Outbox, ReadConsistency,
    Replica, ReplicaDest, ReplicaId, ReplicaMsg, ReplicaRequest, ReplicaResult, ReqId,
    StateMachine, StoreRequest, TableName, Txn, TxnId, TxnOutcome, Value, VirtualLog, VirtualMsg,
    WallTime, chain_create_request,
};
use pulicat_sim::{MemStore, StoreFaults};
use std::collections::{BTreeMap, VecDeque};

/// The server's default tick interval: 50 ms, in nanoseconds.
const TICK: u64 = 50_000_000;

/// The number of the transaction T that A holds, and of the write that follows it.
const T: u64 = 1;
const OVERWRITE: u64 = 2;

/// A store request that a replica has sent and the store has not served yet.
enum Pending {
    Meta(ReqId, StoreRequest),
    Loglet(LogletId, ReqId, StoreRequest),
}

/// One server: a replica, its store requests on the way, and the answers it gave its clients.
struct Node {
    replica: Replica,
    wire: VecDeque<Pending>,
    /// While true, the server cannot reach the store: every request it sends is lost.
    cut_off: bool,
    answers: BTreeMap<u64, ReplicaResult>,
    next_call: u64,
}

impl Node {
    /// A server that has just started, with an empty state.
    fn new(id: u128) -> Self {
        Self {
            replica: Replica::new(VirtualLog::new(ReplicaId::new(id))),
            wire: VecDeque::new(),
            cut_off: false,
            answers: BTreeMap::new(),
            next_call: 0,
        }
    }

    /// Sorts what the replica sends: answers to clients, and requests to the store.
    fn route(&mut self, sent: Outbox<ReplicaMsg, ReplicaDest>) {
        for (msg, _) in sent {
            let request = match msg {
                ReplicaMsg::Done { call, result } => {
                    self.answers.insert(call.get(), result);
                    continue;
                }
                ReplicaMsg::Log(VirtualMsg::ToMeta { id, req }) => Pending::Meta(id, req),
                ReplicaMsg::Log(VirtualMsg::ToLoglet { loglet, id, req }) => {
                    Pending::Loglet(loglet, id, req)
                }
                other => panic!("a replica does not send this: {other:?}"),
            };
            if !self.cut_off {
                self.wire.push_back(request);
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

    /// The store serves this server's requests until there are none left.
    fn settle(&mut self, store: &mut MemStore, now: u64) {
        while self.serve_one(store, now) {}
    }

    /// Submits an unconditional Put and returns the position at which it committed.
    fn commit(&mut self, store: &mut MemStore, txn: ReplicaRequest, now: u64) -> u64 {
        let call = self.call(txn, now);
        self.settle(store, now);
        self.committed_at(call)
            .expect("the server acknowledges the commit")
    }

    /// The position in the server's `Committed` answer to `call`, if it gave one.
    fn committed_at(&self, call: u64) -> Option<u64> {
        match self.answers.get(&call) {
            Some(ReplicaResult::Txn(TxnOutcome::Committed { version, .. })) => {
                Some(version.pos().get())
            }
            _ => None,
        }
    }

    /// A linearizable read of the key "k".
    fn read_k(&mut self, store: &mut MemStore, now: u64) -> Read {
        let key = Key::try_from(b"k".to_vec()).unwrap();
        let consistency = ReadConsistency::Linearizable;
        let call = self.call(ReplicaRequest::Get { key, consistency }, now);
        self.settle(store, now);
        match self.answers.get(&call) {
            Some(ReplicaResult::Got {
                at,
                found: Some((version, value)),
            }) => Read {
                log_length: at.get(),
                written_at: version.pos().get(),
                value: String::from_utf8(value.as_bytes().to_vec()).unwrap(),
            },
            other => panic!("the read found no value: {other:?}"),
        }
    }
}

/// What a linearizable read of "k" returned.
#[derive(Debug, PartialEq, Eq)]
struct Read {
    /// How many entries the log holds: the positions the server had applied when it answered.
    log_length: u64,
    /// The position of the entry that wrote the value.
    written_at: u64,
    value: String,
}

/// A transaction with the id `id` that puts `value` at `key`, with no condition.
fn put(id: u64, key: &str, value: &str) -> ReplicaRequest {
    let mut txn_id = [0_u8; 16];
    txn_id[..8].copy_from_slice(&id.to_be_bytes());
    let op = Op::Put {
        key: Key::try_from(key.as_bytes().to_vec()).unwrap(),
        value: Value::try_from(value.as_bytes().to_vec()).unwrap(),
        cond: None,
    };
    ReplicaRequest::Submit(Txn::new(TxnId::new(txn_id), vec![op]).unwrap())
}

/// A store that never fails and holds a new, empty table.
fn new_store() -> MemStore {
    let mut store = MemStore::new(1, StoreFaults::default());
    let table = TableName::try_from("pulicat-log".to_string()).unwrap();
    let chain = Chain::genesis(LogletConfig::Dynamo { table });
    store.handle(chain_create_request(&chain).unwrap());
    store
}

/// Two servers of one table, the store they share, and the clock.
struct Table {
    store: MemStore,
    a: Node,
    b: Node,
    now: u64,
}

impl Table {
    /// Both servers have started and read the chain record, which names the current loglet.
    fn started() -> Self {
        let mut table = Self {
            store: new_store(),
            a: Node::new(0xA),
            b: Node::new(0xB),
            now: 0,
        };
        table.quiet(1);
        table
    }

    /// Nobody sends a new write for `ticks` ticks, and the store serves every request.
    fn quiet(&mut self, ticks: u64) {
        for _ in 0..ticks {
            self.now += TICK;
            for node in [&mut self.a, &mut self.b] {
                node.tick(self.now);
                node.settle(&mut self.store, self.now);
            }
        }
    }

    /// Other clients write `n` entries through B, 5 per tick: 100 entries a second.
    fn others_write(&mut self, n: u64) {
        for i in 0..n {
            if i.is_multiple_of(5) {
                self.now += TICK;
                self.a.tick(self.now);
                self.b.tick(self.now);
            }
            self.b
                .commit(&mut self.store, put(1_000 + i, "other", "x"), self.now);
        }
    }

    /// Submits a Put of "k" through B and returns the position at which it committed.
    fn put_k(&mut self, id: u64, value: &str) -> u64 {
        self.b
            .commit(&mut self.store, put(id, "k", value), self.now)
    }

    /// A linearizable read of "k" through each server. Both must return the same.
    fn read_k(&mut self) -> Read {
        let via_a = self.a.read_k(&mut self.store, self.now);
        let via_b = self.b.read_k(&mut self.store, self.now);
        assert_eq!(via_a, via_b, "A and B disagree");
        via_a
    }
}

/// What `stuck_entry` saw.
struct StuckEntry {
    t_at: u64,
    overwrite_at: u64,
    /// The position in A's answer to the copy of T that A received.
    a_answered: Option<u64>,
    /// The entries A was refused at their bound.
    a_past_bound: u64,
    read: Read,
}

/// Server A holds T in its in-flight entry and cannot reach the store. The client retries T
/// through B at once. `others` more entries are appended. Then A reaches the store again.
fn stuck_entry(others: u64) -> StuckEntry {
    let mut table = Table::started();

    // The client sends T to A. A puts T into its in-flight entry, but the store never sees the
    // request, so the client gets no answer.
    table.a.cut_off = true;
    let first_try = table.a.call(put(T, "k", "first"), table.now);
    assert!(table.a.answers.is_empty(), "A cannot answer");

    // The client retries T with the same id through B, and then writes the key again. B commits
    // and acknowledges both.
    let t_at = table.put_k(T, "first");
    let overwrite_at = table.put_k(OVERWRITE, "second");
    table.others_write(others);

    // A reaches the store again. For the next 10 seconds nobody sends a new write.
    table.a.cut_off = false;
    table.quiet(200);
    StuckEntry {
        t_at,
        overwrite_at,
        a_answered: table.a.committed_at(first_try),
        a_past_bound: table.a.replica.past_bound(),
        read: table.read_k(),
    }
}

/// The last free slot is 8,191 positions after T, inside the window. A stores its entry there.
/// Every replica still remembers T, so the second copy of T changes nothing.
#[test]
fn an_entry_that_lands_inside_the_window_is_a_repeat() {
    // Positions: T at 0, the overwrite at 1, others at 2..=8190, A's entry at 8191.
    let seen = stuck_entry(DEDUP_WINDOW - 3);
    assert_eq!(seen.a_answered, Some(seen.t_at));
    assert_eq!(seen.a_past_bound, 0);
    let expected = Read {
        // A's entry is in the log, at the last position.
        log_length: DEDUP_WINDOW,
        written_at: seen.overwrite_at,
        value: "second".to_string(),
    };
    assert_eq!(seen.read, expected);
}

/// The same schedule with one more entry from other clients. The first free slot is now 8,192
/// positions after T, where no replica remembers T, so A must not store its entry.
#[test]
fn an_entry_that_would_land_past_the_window_is_not_written() {
    // Positions: T at 0, the overwrite at 1, others at 2..=8191.
    let seen = stuck_entry(DEDUP_WINDOW - 2);
    assert_eq!(seen.a_answered, Some(seen.t_at));
    assert!(seen.a_past_bound > 0);
    let expected = Read {
        // The entries that B wrote, and none from A.
        log_length: DEDUP_WINDOW,
        written_at: seen.overwrite_at,
        value: "second".to_string(),
    };
    assert_eq!(seen.read, expected);
}

/// Server A has just started and is still replaying a long log when the retry of T reaches it.
/// T committed two positions before the tail, but A has not replayed that far, so A accepts T as
/// new. While A looks for the tail, other clients append a window of entries.
#[test]
fn a_server_that_is_replaying_the_log_does_not_apply_a_retry_again() {
    /// Entries in the tail loglet when A starts. A lists 16 of them per request to find the
    /// tail, so other clients append more than a window of entries before A gets there.
    const BACKLOG: u64 = 160_000;

    let mut store = new_store();
    let mut b = Node::new(0xB);
    let mut now = TICK;
    b.tick(now);
    b.settle(&mut store, now);
    for n in 0..BACKLOG {
        b.commit(&mut store, put(10_000_000 + n, "other", "x"), now);
    }

    // T commits through B, and so does the write that follows it.
    let t_at = b.commit(&mut store, put(T, "k", "first"), now);
    let overwrite_at = b.commit(&mut store, put(OVERWRITE, "k", "second"), now);

    // Server A starts. The table has no snapshot, so A replays the log from position 0. A client
    // that did not see the answer for T retries it, with the same id, through A.
    let mut a = Node::new(0xA);
    now += TICK;
    a.tick(now);
    let retry = a.call(put(T, "k", "first"), now);

    // The store serves A's requests one at a time. After 3 of 4 of them, picked by a fixed
    // pseudo-random sequence, an entry of another client lands through B.
    let (mut turns, mut by_others, mut random) = (0_u64, 0_u64, 7_u64);
    while by_others < DEDUP_WINDOW || a.committed_at(retry).is_none() {
        assert!(turns < 50_000, "A does not answer the retry");
        if turns.is_multiple_of(20) {
            now += TICK;
            a.tick(now);
            b.tick(now);
        }
        turns += 1;
        a.serve_one(&mut store, now);
        random = random
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        if !(random >> 33).is_multiple_of(4) {
            b.commit(&mut store, put(20_000_000 + by_others, "other", "x"), now);
            by_others += 1;
        }
    }

    // For the next 2.5 seconds nobody sends a new write. Both servers apply the whole log.
    let mut table = Table { store, a, b, now };
    table.quiet(50);
    assert_eq!(table.a.committed_at(retry), Some(t_at));
    let expected = Read {
        // The entries that B wrote, and none from A.
        log_length: BACKLOG + 2 + by_others,
        written_at: overwrite_at,
        value: "second".to_string(),
    };
    assert_eq!(table.read_k(), expected);
}

/// A is cut off for more than a window with a transaction that no other server has. It is not
/// lost: once A has caught up, A commits it, once.
#[test]
fn a_transaction_only_the_delayed_server_holds_commits_once() {
    let mut table = Table::started();
    table.a.cut_off = true;
    let call = table.a.call(put(T, "k", "first"), table.now);
    let others = DEDUP_WINDOW + 10;
    table.others_write(others);
    assert_eq!(table.a.committed_at(call), None);

    table.a.cut_off = false;
    table.quiet(200);
    assert_eq!(table.a.committed_at(call), Some(others));
    let expected = Read {
        log_length: others + 1,
        written_at: others,
        value: "first".to_string(),
    };
    assert_eq!(table.read_k(), expected);
}
