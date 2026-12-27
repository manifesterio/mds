//! A server must never confirm a write to a loglet that Trim has deleted. Once the seal marker is
//! gone, the store accepts such a write, so the server must not use the answer.
//!
//! In each run here, server A cannot know that Trim ran: it is suspended, its clock is slow, or its
//! requests are held up. The servers are real `Replica` state machines with their production
//! constants, over one in-memory store. The tests play the steps of `Admin.Snapshot` and
//! `Admin.Trim`, with the core functions that the server uses for them. Time is simulated.
use pulicat_core::{
    BucketName, CallId, Chain, ExtendResult, GarbageItem, Instant, Key, KeyPrefix, LogPos,
    LogletConfig, LogletId, Op, Outbox, Publish, PutIfVersionOutcome, ReadConsistency, Refusal,
    Replica, ReplicaDest, ReplicaId, ReplicaMsg, ReplicaRequest, ReplicaResult, ReqId,
    SnapshotChecksum, SnapshotLocation, SnapshotManifest, StateMachine, StoreKey, StoreRequest,
    StoreResponse, StoredChain, TableName, Txn, TxnId, TxnOutcome, Value, VirtualBug, VirtualLog,
    VirtualMsg, WallTime, chain_create_request, chain_get_request,
};
use pulicat_sim::{MemStore, StoreFaults};
use std::collections::{BTreeMap, VecDeque};

const MS: u64 = 1_000_000;
const SEC: u64 = 1_000 * MS;
/// The server's default tick interval.
const TICK: u64 = 50 * MS;
/// The smallest trim grace that the server accepts.
const GRACE_MS: u64 = 120_000;
/// The most store requests of one server that are answered per tick.
const ANSWERS_PER_TICK: usize = 10;

/// Indexes into `World::nodes`.
const A: usize = 0;
const B: usize = 1;

/// Which store answers first when a server has requests out to both.
#[derive(Clone, Copy, Debug, PartialEq)]
enum First {
    /// The meta store, which holds the chain record.
    Meta,
    /// The log store, which holds the loglets.
    Log,
}

/// What happens to server A from before the snapshot until after the trim.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// Its machine is suspended, and its clock stops with it.
    Suspended,
    /// Its process is stopped just after it made a write, which the store gets after the trim. Its
    /// clock runs on.
    StoppedWithAWriteOnItsWay,
    /// It cannot reach the meta store, and its clock runs at a third of the right speed.
    SlowClock,
    /// It cannot reach the meta store. While its chain is still young enough, it makes a write and
    /// reads it back. The log store gets both requests after the trim.
    RequestsHeldUp,
    /// It cannot reach the meta store. Its clock is right, so it sends nothing after 60 s.
    CutOffFromMeta,
}

/// What a linearizable read says about a key.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Read {
    Present,
    Absent,
    /// A refusal, or no answer within 5 s.
    NotServed,
}

/// One server.
struct Node {
    replica: Replica,
    /// The server's clock, in nanoseconds, and how far it moves per tick.
    clock: u64,
    pace: u64,
    running: bool,
    /// The server's requests to the meta store are lost.
    meta_cut: bool,
    /// The server's requests to the log store wait on their way.
    log_held: bool,
    to_meta: VecDeque<(ReqId, StoreRequest)>,
    to_log: VecDeque<(LogletId, ReqId, StoreRequest)>,
    /// What the server told its clients, by call.
    answers: BTreeMap<u64, ReplicaResult>,
    calls: u64,
}

impl Node {
    fn new(replica: Replica) -> Self {
        Self {
            replica,
            clock: 0,
            pace: TICK,
            running: true,
            meta_cut: false,
            log_held: false,
            to_meta: VecDeque::new(),
            to_log: VecDeque::new(),
            answers: BTreeMap::new(),
            calls: 0,
        }
    }

    /// Sorts what the replica sends: answers to clients, and requests to the stores.
    fn route(&mut self, sent: Outbox<ReplicaMsg, ReplicaDest>) {
        for (msg, _) in sent {
            match msg {
                ReplicaMsg::Done { call, result } => {
                    self.answers.insert(call.get(), result);
                }
                ReplicaMsg::Log(VirtualMsg::ToMeta { id, req }) => {
                    if !self.meta_cut {
                        self.to_meta.push_back((id, req));
                    }
                }
                ReplicaMsg::Log(VirtualMsg::ToLoglet { loglet, id, req }) => {
                    self.to_log.push_back((loglet, id, req));
                }
                other => panic!("a replica does not send this: {other:?}"),
            }
        }
    }

    /// A client's request reaches the server. Returns the call's number in `answers`.
    fn call(&mut self, req: ReplicaRequest) -> u64 {
        self.calls += 1;
        let call = CallId::new(self.calls);
        let msg = ReplicaMsg::Call { call, req };
        let sent = self.replica.receive(msg, Instant::new(self.clock));
        self.route(sent);
        self.calls
    }

    /// One tick, and then the stores' answers, given at `at` on the stores' clock.
    fn step(&mut self, store: &mut MemStore, first: First, at: WallTime) {
        self.clock += self.pace;
        let sent = self.replica.tick(Instant::new(self.clock));
        self.route(sent);
        for _ in 0..ANSWERS_PER_TICK {
            let log_first = first == First::Log && !self.log_held && !self.to_log.is_empty();
            let reply = if !log_first && let Some((id, req)) = self.to_meta.pop_front() {
                let resp = store.handle_at(req, at);
                VirtualMsg::FromMeta { id, resp }
            } else if !self.log_held
                && let Some((loglet, id, req)) = self.to_log.pop_front()
            {
                let resp = store.handle_at(req, at);
                VirtualMsg::FromLoglet { loglet, id, resp }
            } else {
                return;
            };
            let now = Instant::new(self.clock);
            let sent = self.replica.receive(ReplicaMsg::Log(reply), now);
            self.route(sent);
        }
    }

    /// How old the server's copy of the chain is, on its own clock.
    fn chain_age(&self) -> u64 {
        self.replica.chain_age(Instant::new(self.clock))
    }
}

/// Two servers of one table and the store they share.
struct World {
    store: MemStore,
    first: First,
    /// The right time, in nanoseconds. The store's clock shows it.
    now: u64,
    nodes: Vec<Node>,
}

impl World {
    fn new(first: First, bug: Option<VirtualBug>) -> Self {
        let mut store = MemStore::new(1, StoreFaults::default());
        store.handle(chain_create_request(&Chain::genesis(config())).unwrap());
        let node = |id| {
            let replica = Replica::new(VirtualLog::new(ReplicaId::new(id)));
            Node::new(match bug {
                Some(bug) => replica.with_virtual_bug(bug),
                None => replica,
            })
        };
        Self {
            store,
            first,
            now: 0,
            nodes: vec![node(0xA), node(0xB)],
        }
    }

    fn store_time(&self) -> WallTime {
        WallTime::new(self.now / MS)
    }

    fn run_until(&mut self, end: u64) {
        while self.now < end {
            self.now += TICK;
            let at = self.store_time();
            for node in self.nodes.iter_mut().filter(|n| n.running) {
                node.step(&mut self.store, self.first, at);
            }
        }
    }

    /// Lets time pass until server `who` answers `call`, for at most 5 s.
    fn wait(&mut self, who: usize, call: u64) -> Option<ReplicaResult> {
        for _ in 0..100 {
            self.run_until(self.now + TICK);
            if let Some(answer) = self.nodes[who].answers.get(&call) {
                return Some(answer.clone());
            }
        }
        None
    }

    fn ask(&mut self, who: usize, req: ReplicaRequest) -> Option<ReplicaResult> {
        let call = self.nodes[who].call(req);
        self.wait(who, call)
    }

    /// Commits a put of `name` through `who` and returns its log position.
    fn commit(&mut self, who: usize, id: u8, name: &str) -> u64 {
        let answer = self.ask(who, put(id, name));
        committed_at(answer.as_ref()).unwrap_or_else(|| panic!("no commit: {answer:?}"))
    }

    /// A linearizable read of `name` through `who`.
    fn read(&mut self, who: usize, name: &str) -> Read {
        let get = ReplicaRequest::Get {
            key: key(name),
            consistency: ReadConsistency::Linearizable,
        };
        match self.ask(who, get) {
            Some(ReplicaResult::Got { found: Some(_), .. }) => Read::Present,
            Some(ReplicaResult::Got { found: None, .. }) => Read::Absent,
            _ => Read::NotServed,
        }
    }

    fn chain(&mut self) -> StoredChain {
        match self.store.handle(chain_get_request()) {
            StoreResponse::Get(Ok(Some(stored))) => StoredChain::from_stored(&stored).unwrap(),
            other => panic!("no chain record: {other:?}"),
        }
    }

    /// Replaces the chain record `read` by `next`.
    fn write_chain(&mut self, read: &StoredChain, next: &Chain) {
        let answer = self.store.handle(read.replace_request(next).unwrap());
        let written = matches!(
            answer,
            StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_)))
        );
        assert!(written, "{answer:?}");
    }

    /// `Admin.Snapshot` through B, up to the publish; the upload is left out. Returns the position
    /// at which it sealed the old tail.
    fn publish(&mut self) -> u64 {
        let tail = self.chain().chain().tail().clone();
        let extend = ReplicaRequest::Extend {
            after: tail.loglet(),
            new: tail.config().clone(),
        };
        let answer = self.ask(B, extend);
        let extended = matches!(
            answer,
            Some(ReplicaResult::Extend(ExtendResult::Extended { .. }))
        );
        assert!(extended, "{answer:?}");
        let stored = self.chain();
        let mut sealed = stored.chain().sealed().iter();
        let end = sealed.find(|s| s.loglet() == tail.loglet()).unwrap().end();
        let capture = self.ask(B, ReplicaRequest::Capture { at_least: end });
        let Some(ReplicaResult::Captured(state)) = capture else {
            panic!("no capture: {capture:?}");
        };
        let stored = self.chain();
        let (next, id) = stored.chain().with_attempt(location()).unwrap();
        self.write_chain(&stored, &next);
        let checksum = SnapshotChecksum::new(0);
        let manifest = SnapshotManifest::new(id, state.applied(), location(), 1, 1, checksum);
        let stored = self.chain();
        let Publish::Next(next) = stored.chain().published(&manifest) else {
            panic!("the chain refuses the snapshot");
        };
        self.write_chain(&stored, &next);
        end.get()
    }

    /// Starts the wait of the garbage that has none, at the store's time. The last step of
    /// `Admin.Snapshot`, and the first of `Admin.Trim`.
    fn stamp(&mut self) {
        let stored = self.chain();
        if let Some(next) = stored.chain().stamped(self.store_time()) {
            self.write_chain(&stored, &next);
        }
    }

    /// `Admin.Trim`. Returns how many slots it deleted.
    fn trim(&mut self) -> usize {
        self.stamp();
        let stored = self.chain();
        let due = stored.chain().due(self.store_time(), GRACE_MS);
        let due: Vec<GarbageItem> = due.iter().map(|g| g.item().clone()).collect();
        if let Some(next) = stored.chain().marked(&due) {
            self.write_chain(&stored, &next);
        }
        let mut deleted = 0;
        for item in &due {
            if let GarbageItem::Loglet(s) = item {
                let slot = |pos: LogPos| StoreKey::for_slot(s.loglet(), pos);
                let (from, to) = (slot(s.start()), slot(s.end()));
                deleted += self.store.delete_run(&from, &to).unwrap();
            }
        }
        let stored = self.chain();
        if let Some(next) = stored.chain().forgotten(&due) {
            self.write_chain(&stored, &next);
        }
        deleted
    }
}

fn config() -> LogletConfig {
    LogletConfig::Dynamo {
        table: TableName::try_from("pulicat-log".to_string()).unwrap(),
    }
}

fn location() -> SnapshotLocation {
    SnapshotLocation {
        bucket: BucketName::try_from("pulicat-snapshots".to_string()).unwrap(),
        prefix: KeyPrefix::try_from("pulicat".to_string()).unwrap(),
    }
}

fn key(name: &str) -> Key {
    Key::try_from(name.as_bytes().to_vec()).unwrap()
}

fn put(id: u8, name: &str) -> ReplicaRequest {
    let op = Op::Put {
        key: key(name),
        value: Value::try_from(b"value".to_vec()).unwrap(),
        cond: None,
    };
    ReplicaRequest::Submit(Txn::new(TxnId::new([id; 16]), vec![op]).unwrap())
}

fn committed_at(answer: Option<&ReplicaResult>) -> Option<u64> {
    match answer {
        Some(ReplicaResult::Txn(TxnOutcome::Committed { version, .. })) => {
            Some(version.pos().get())
        }
        _ => None,
    }
}

struct Outcome {
    /// Where loglet 1 was sealed. B's next commit, `b1`, is at this position of the log.
    sealed_at: u64,
    /// What A told the client that put `a2`.
    answer: Option<ReplicaResult>,
    /// Linearizable reads after that.
    a2_through_b: Read,
    b1_through_a: Read,
    /// Whether A knows a minute later that it must reload.
    reloads: bool,
}

/// Loglet 1 is sealed and trimmed during `fault`, and a client puts `a2` through A.
fn scenario(fault: Fault, first: First, bug: Option<VirtualBug>) -> Outcome {
    let mut w = World::new(first, bug);
    // Both servers commit into loglet 1, and run on until each has read the chain again.
    w.run_until(SEC);
    w.commit(A, 1, "a0");
    w.commit(B, 2, "b0");
    w.commit(A, 3, "a1");
    w.run_until(31 * SEC);

    let mut call = None;
    let a = &mut w.nodes[A];
    assert!(a.chain_age() < 2 * SEC);
    match fault {
        Fault::Suspended => a.running = false,
        Fault::StoppedWithAWriteOnItsWay => {
            call = Some(a.call(put(5, "a2")));
            a.running = false;
        }
        Fault::SlowClock => (a.meta_cut, a.pace) = (true, TICK / 3),
        Fault::RequestsHeldUp | Fault::CutOffFromMeta => a.meta_cut = true,
    }
    let sealed_at = w.publish();
    let published = w.now;
    w.stamp();
    assert_eq!(w.commit(B, 4, "b1"), sealed_at);

    if fault == Fault::RequestsHeldUp {
        w.run_until(88 * SEC);
        let a = &mut w.nodes[A];
        assert!(a.chain_age() < 59 * SEC);
        a.log_held = true;
        call = Some(a.call(put(5, "a2")));
    }
    while w.trim() == 0 {
        w.run_until(w.now + SEC);
    }
    assert!(w.now >= published + GRACE_MS * MS);

    // A goes on. Unless its clock is right, its copy of the chain still looks young to it.
    let now = w.now;
    let a = &mut w.nodes[A];
    if fault == Fault::StoppedWithAWriteOnItsWay {
        a.clock = now;
    }
    (a.running, a.log_held) = (true, false);
    let looks_young = matches!(fault, Fault::Suspended | Fault::SlowClock);
    assert_eq!(a.chain_age() < 60 * SEC, looks_young);
    let call = call.unwrap_or_else(|| a.call(put(5, "a2")));
    let answer = w.wait(A, call);
    let a2_through_b = w.read(B, "a2");
    let b1_through_a = w.read(A, "b1");

    w.nodes[A].meta_cut = false;
    w.run_until(w.now + 60 * SEC);
    Outcome {
        sealed_at,
        answer,
        a2_through_b,
        b1_through_a,
        reloads: w.nodes[A].replica.needs_reload(),
    }
}

#[test]
fn a_write_to_a_deleted_loglet_is_never_confirmed() {
    for fault in [
        Fault::Suspended,
        Fault::StoppedWithAWriteOnItsWay,
        Fault::SlowClock,
        Fault::RequestsHeldUp,
        Fault::CutOffFromMeta,
    ] {
        for first in [First::Meta, First::Log] {
            let o = scenario(fault, first, None);
            let run = format!("{fault:?}, {first:?} first");
            // With the meta store in reach, A learns at once that the loglet is gone.
            let reachable = matches!(fault, Fault::Suspended | Fault::StoppedWithAWriteOnItsWay);
            let refused = reachable.then_some(ReplicaResult::Refused(Refusal::Unavailable));
            assert_eq!(o.answer, refused, "{run}");
            assert_eq!(o.a2_through_b, Read::Absent, "{run}");
            assert_eq!(o.b1_through_a, Read::NotServed, "{run}");
            assert!(o.reloads, "{run}");
        }
    }
}

/// The same runs, with a server that uses every answer, however late the store gave it. It confirms
/// a write that is not in the log, so the runs above do reach the defect.
#[test]
fn a_server_that_uses_late_answers_confirms_a_lost_write() {
    for (fault, first) in [
        (Fault::Suspended, First::Meta),
        (Fault::Suspended, First::Log),
        // With the meta store first, A learns in time that the loglet is gone.
        (Fault::StoppedWithAWriteOnItsWay, First::Log),
        (Fault::SlowClock, First::Meta),
        (Fault::SlowClock, First::Log),
        (Fault::RequestsHeldUp, First::Meta),
        (Fault::RequestsHeldUp, First::Log),
    ] {
        let o = scenario(fault, first, Some(VirtualBug::UseLateReplies));
        let run = format!("{fault:?}, {first:?} first");
        let told = committed_at(o.answer.as_ref());
        assert_eq!(told, Some(o.sealed_at), "{run}");
        assert_eq!(o.a2_through_b, Read::Absent, "{run}");
    }
}

/// The server that publishes a snapshot stops before it starts the wait of the garbage. The next
/// Trim starts it, and nothing is deleted before the whole grace has passed from there.
#[test]
fn garbage_without_a_time_waits_the_whole_grace_from_the_next_trim() {
    let mut w = World::new(First::Meta, None);
    w.commit(A, 1, "a0");
    w.publish();
    w.run_until(w.now + 2 * GRACE_MS * MS);
    assert_eq!(w.trim(), 0);
    let started = w.now;
    w.run_until(started + GRACE_MS * MS - TICK);
    assert_eq!(w.trim(), 0);
    w.run_until(started + GRACE_MS * MS);
    // One entry and the seal marker.
    assert_eq!(w.trim(), 2);
}
