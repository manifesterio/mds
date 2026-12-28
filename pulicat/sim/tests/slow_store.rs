//! A store that is slow, but answers every request, makes commits slow. It does not stop them.
//!
//! Each test drives real `Replica`s, with their production constants, over the repository's
//! in-memory store. The test itself holds each request back for a fixed time.
use pulicat_core::{
    CallId, Chain, Instant, Key, LogletConfig, Op, Outbox, ReadConsistency, Replica, ReplicaDest,
    ReplicaId, ReplicaMsg, ReplicaRequest, ReplicaResult, StateMachine, TableName, Txn, TxnId,
    TxnOutcome, Value, VirtualLog, VirtualMsg, WallTime, chain_create_request,
};
use pulicat_sim::{MemStore, StoreFaults};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;

/// The clock counts nanoseconds.
const MS: u64 = 1_000_000;
/// The server's default tick, 50 ms.
const TICK: u64 = 50 * MS;
/// The server drops a caller that has waited this long.
const CALLER_TTL: u64 = 30_000 * MS;

/// When a request takes effect in the store.
#[derive(Clone, Copy, Debug)]
enum Acts {
    /// As soon as it is sent: its answer is what takes long.
    AtOnce,
    /// Just before the answer arrives: the request is what takes long.
    Late,
}

/// One server of a new table, whose store answers every request after `latency`.
struct World {
    store: Rc<RefCell<MemStore>>,
    latency: u64,
    acts: Acts,
    /// The number of the one request that gets no answer. The server's first request is number 1.
    lost: Option<u64>,
    replica: Replica,
    /// The server's monotonic clock, from its start.
    clock: u64,
    /// Requests and answers on their way, oldest first, each with the time its answer arrives.
    in_flight: VecDeque<(u64, VirtualMsg)>,
    /// Store requests the server has sent.
    sent: u64,
    calls: u64,
    /// The answers to the clients, each with its time.
    answers: Vec<(u64, ReplicaResult)>,
}

impl World {
    fn new(latency_ms: u64, acts: Acts) -> Self {
        let table = TableName::try_from("pulicat-log".to_string()).unwrap();
        let chain = Chain::genesis(LogletConfig::Dynamo { table });
        let mut store = MemStore::new(1, StoreFaults::default());
        store.handle(chain_create_request(&chain).unwrap());
        Self {
            store: Rc::new(RefCell::new(store)),
            latency: latency_ms * MS,
            acts,
            lost: None,
            replica: Replica::new(VirtualLog::new(ReplicaId::new(1))),
            clock: 0,
            in_flight: VecDeque::new(),
            sent: 0,
            calls: 0,
            answers: Vec::new(),
        }
    }

    /// The store's answer to a request. An answer is returned as it is.
    fn serve(&mut self, msg: VirtualMsg) -> VirtualMsg {
        let at = WallTime::new(self.clock / MS);
        match msg {
            VirtualMsg::ToMeta { id, req } => VirtualMsg::FromMeta {
                id,
                resp: self.store.borrow_mut().handle_at(req, at),
            },
            VirtualMsg::ToLoglet { loglet, id, req } => VirtualMsg::FromLoglet {
                loglet,
                id,
                resp: self.store.borrow_mut().handle_at(req, at),
            },
            answer => answer,
        }
    }

    /// Puts the server's store requests on their way and keeps its answers to clients.
    fn route(&mut self, out: Outbox<ReplicaMsg, ReplicaDest>) {
        for (msg, _) in out {
            match msg {
                ReplicaMsg::Log(request) => {
                    self.sent += 1;
                    let item = match self.acts {
                        Acts::AtOnce => self.serve(request),
                        Acts::Late => request,
                    };
                    if self.lost != Some(self.sent) {
                        self.in_flight.push_back((self.clock + self.latency, item));
                    }
                }
                ReplicaMsg::Done { result, .. } => self.answers.push((self.clock, result)),
                ReplicaMsg::Call { call, .. } => panic!("the server sent itself {call:?}"),
            }
        }
    }

    /// The answers that are due reach the server.
    fn deliver(&mut self) {
        while self
            .in_flight
            .front()
            .is_some_and(|(due, _)| *due <= self.clock)
        {
            let Some((_, item)) = self.in_flight.pop_front() else {
                return;
            };
            let answer = ReplicaMsg::Log(self.serve(item));
            let out = self.replica.receive(answer, Instant::new(self.clock));
            self.route(out);
        }
    }

    /// The server runs for `ms` milliseconds.
    fn run(&mut self, ms: u64) {
        let end = self.clock + ms * MS;
        while self.clock < end {
            self.clock += TICK;
            let out = self.replica.tick(Instant::new(self.clock));
            self.route(out);
            self.deliver();
        }
    }

    /// A client sends `req`.
    fn call(&mut self, req: ReplicaRequest) {
        self.calls += 1;
        let msg = ReplicaMsg::Call {
            call: CallId::new(self.calls),
            req,
        };
        let out = self.replica.receive(msg, Instant::new(self.clock));
        self.route(out);
    }

    /// A client submits one Put, as transaction `id`.
    fn submit_put(&mut self, id: u8) {
        let op = Op::Put {
            key: key(),
            value: Value::try_from(b"v".to_vec()).unwrap(),
            cond: None,
        };
        let txn = Txn::new(TxnId::new([id; 16]), vec![op]).unwrap();
        self.call(ReplicaRequest::Submit(txn));
    }

    /// When the server answered its one submit, which must be committed.
    fn committed_at(&mut self) -> u64 {
        let answers = std::mem::take(&mut self.answers);
        let [(at, ReplicaResult::Txn(TxnOutcome::Committed { .. }))] = answers.as_slice() else {
            panic!("not committed once in a minute: {answers:?}");
        };
        *at
    }

    fn log_entries(&self) -> usize {
        let store = self.store.borrow();
        store.entries().filter(|s| s.key().slot().is_some()).count()
    }

    /// Submits one Put to a server of an empty table and runs it for a minute. The Put must be
    /// answered once, as committed, and the log must hold one entry. Returns when it was answered.
    fn commit_one_put(&mut self) -> u64 {
        self.submit_put(1);
        self.run(60_000);
        assert_eq!(self.log_entries(), 1, "entries in the log");
        self.committed_at()
    }
}

fn key() -> Key {
    Key::try_from(b"k".to_vec()).unwrap()
}

/// One Put commits once, before the server gives up on its caller, over a store that answers
/// every request after `latency_ms`.
fn commits_over_a_store_that_takes(latency_ms: u64) {
    for acts in [Acts::AtOnce, Acts::Late] {
        let at = World::new(latency_ms, acts).commit_one_put();
        println!("{latency_ms} ms, {acts:?}: committed at {} ms", at / MS);
        assert!(at < CALLER_TTL, "{acts:?}: committed at {} ms", at / MS);
    }
}

/// The answer arrives in the tick in which the server asks again.
#[test]
fn a_put_commits_over_a_store_that_takes_1000_ms() {
    commits_over_a_store_that_takes(1_000);
}

#[test]
fn a_put_commits_over_a_store_that_takes_2500_ms() {
    commits_over_a_store_that_takes(2_500);
}

/// Just under the default request timeout of 5 s, after which the adapter answers with an error.
#[test]
fn a_put_commits_over_a_store_that_takes_4950_ms() {
    commits_over_a_store_that_takes(4_950);
}

#[test]
fn a_linearizable_read_is_served_over_a_store_that_takes_2500_ms() {
    let mut world = World::new(2_500, Acts::Late);
    world.commit_one_put();
    let consistency = ReadConsistency::Linearizable;
    world.call(ReplicaRequest::Get {
        key: key(),
        consistency,
    });
    world.run(20_000);
    assert!(
        matches!(
            world.answers.as_slice(),
            [(_, ReplicaResult::Got { found: Some(_), .. })]
        ),
        "{:?}",
        world.answers
    );
}

/// Any of the first requests is lost, or its answer is. The server asks again after 20 ticks, so
/// the loss delays the commit by about a second.
#[test]
fn a_put_commits_within_two_seconds_when_a_request_is_lost() {
    // The chain read, the listing that finds the tail, the first read of the log, and the write.
    for lost in 1..=4 {
        for acts in [Acts::AtOnce, Acts::Late] {
            let mut world = World::new(50, acts);
            world.lost = Some(lost);
            let at = world.commit_one_put() / MS;
            assert!(at < 2_000, "request {lost}, {acts:?}: committed at {at} ms");
        }
    }
}

/// Every request fails, and each error takes `latency_ms`. In a minute the server asks for the
/// chain record, the one thing it needs first, no more often than when no answer comes. Once the
/// store recovers, a Put commits.
#[test]
fn a_store_that_fails_slowly_is_asked_once_a_second() {
    for latency_ms in [1_000, 2_000, 5_000] {
        for acts in [Acts::AtOnce, Acts::Late] {
            let mut world = World::new(latency_ms, acts);
            world.store.borrow_mut().set_faults(StoreFaults {
                read_throttled_ppm: 1_000_000,
                ..StoreFaults::default()
            });
            world.run(60_000);
            let sent = world.sent;
            assert!(sent <= 61, "{latency_ms} ms, {acts:?}: {sent} requests");
            world.store.borrow_mut().set_faults(StoreFaults::default());
            world.commit_one_put();
        }
    }
}

/// Two servers race for the log over a store so slow that every call is asked again. Each of the
/// two Puts commits, and the log holds each once.
#[test]
fn two_servers_over_a_slow_store_commit_each_put_once() {
    for acts in [Acts::AtOnce, Acts::Late] {
        let mut one = World::new(1_500, acts);
        let mut two = World {
            store: Rc::clone(&one.store),
            replica: Replica::new(VirtualLog::new(ReplicaId::new(2))),
            ..World::new(1_500, acts)
        };
        one.submit_put(1);
        two.submit_put(2);
        for _ in 0..60_000 * MS / TICK {
            one.run(TICK / MS);
            two.run(TICK / MS);
        }
        one.committed_at();
        two.committed_at();
        assert_eq!(one.log_entries(), 2, "{acts:?}: entries in the log");
    }
}
