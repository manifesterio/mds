//! An `Extend` that cannot store the next chain record is refused before it seals the tail, so
//! the table can still be written.
//!
//! Each test drives a real `Replica` over one in-memory store. The chain record starts out full,
//! or nearly full. It is built directly, because snapshots need thousands of steps to fill it.
use pulicat_core::{
    BucketName, CallId, Chain, ChainVersion, Entry, EntryV, ExtendResult, Garbage, GarbageItem,
    Instant, Key, KeyPrefix, LogPos, LogletConfig, LogletId, Op, OpenSegment, Outbox,
    PutIfVersionOutcome, Replica, ReplicaDest, ReplicaId, ReplicaMsg, ReplicaRequest,
    ReplicaResult, SnapshotId, SnapshotLocation, StateMachine, StoreKey, StoreRequest,
    StoreResponse, StoreValue, StoredChain, TableName, Txn, TxnId, TxnOutcome, Value, VirtualLog,
    VirtualMsg, WallTime, chain_create_request, chain_get_request, encode_chain, encode_entry,
};
use pulicat_sim::{MemStore, StoreFaults};
use std::collections::{BTreeMap, VecDeque};

/// The clock counts nanoseconds.
const SEC: u64 = 1_000_000_000;
/// The server's default tick interval, 50 ms.
const TICK: u64 = SEC / 20;

/// The most bytes an `Extend` can add to a record that `chain_of` builds. The tail becomes a
/// sealed segment of at most 25 bytes: 1 for the loglet id, 13 for the table name, 1 for the
/// start and up to 10 for the end. The new tail starts at that end, which takes up to 10 bytes
/// where the old start took 1.
const MOST_ADDED: usize = 25 + 9;

/// One server of one table, and the store it runs on.
struct World {
    store: MemStore,
    replica: Replica,
    now: u64,
    calls: u64,
    answers: BTreeMap<CallId, ReplicaResult>,
}

impl World {
    /// A server that has just started, on a table whose chain is `chain`.
    fn new(chain: &Chain) -> Self {
        let mut store = MemStore::new(1, StoreFaults::default());
        store.handle(chain_create_request(chain).unwrap());
        Self {
            store,
            replica: Replica::new(VirtualLog::new(ReplicaId::new(1))),
            now: 0,
            calls: 0,
            answers: BTreeMap::new(),
        }
    }

    /// Keeps the replica's answers, and lets the store serve its requests until none is left.
    fn settle(&mut self, sent: Outbox<ReplicaMsg, ReplicaDest>) {
        let mut sent = VecDeque::from(sent);
        while let Some((msg, _)) = sent.pop_front() {
            let reply = match msg {
                ReplicaMsg::Done { call, result } => {
                    self.answers.insert(call, result);
                    continue;
                }
                ReplicaMsg::Log(VirtualMsg::ToMeta { id, req }) => VirtualMsg::FromMeta {
                    id,
                    resp: self.store.handle(req),
                },
                ReplicaMsg::Log(VirtualMsg::ToLoglet { loglet, id, req }) => {
                    VirtualMsg::FromLoglet {
                        loglet,
                        id,
                        resp: self.store.handle(req),
                    }
                }
                other => panic!("a replica does not send this: {other:?}"),
            };
            let now = Instant::new(self.now);
            sent.extend(self.replica.receive(ReplicaMsg::Log(reply), now));
        }
    }

    fn send(&mut self, req: ReplicaRequest) -> CallId {
        let call = CallId::new(self.calls);
        self.calls += 1;
        let msg = ReplicaMsg::Call { call, req };
        let sent = self.replica.receive(msg, Instant::new(self.now));
        self.settle(sent);
        call
    }

    /// Lets up to `secs` seconds pass until `call` is answered.
    fn answer(&mut self, call: CallId, secs: u64) -> Option<ReplicaResult> {
        for _ in 0..secs * SEC / TICK {
            if self.answers.contains_key(&call) {
                break;
            }
            self.now += TICK;
            let sent = self.replica.tick(Instant::new(self.now));
            self.settle(sent);
        }
        self.answers.remove(&call)
    }

    /// Checks that the Put sent as `call` commits before the server gives up on it.
    fn expect_commit(&mut self, call: CallId) {
        let answer = self.answer(call, 30);
        let committed = matches!(
            answer,
            Some(ReplicaResult::Txn(TxnOutcome::Committed { .. }))
        );
        assert!(committed, "the answer to a Put: {answer:?}");
    }

    /// `Extend` of the present tail.
    fn extend(&mut self) -> ExtendResult {
        let after = self.stored().chain().tail().loglet();
        let new = config();
        let call = self.send(ReplicaRequest::Extend { after, new });
        match self.answer(call, 10) {
            Some(ReplicaResult::Extend(result)) => result,
            other => panic!("the answer to an Extend: {other:?}"),
        }
    }

    fn stored(&mut self) -> StoredChain {
        match self.store.handle(chain_get_request()) {
            StoreResponse::Get(Ok(Some(stored))) => StoredChain::from_stored(&stored).unwrap(),
            other => panic!("no chain record: {other:?}"),
        }
    }

    fn replace(&mut self, next: &Chain) {
        let request = self.stored().replace_request(next).unwrap();
        let written = self.store.handle(request);
        assert!(matches!(
            written,
            StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_)))
        ));
    }

    /// The chain writes of `Admin.Trim` once every item is past its grace period. The items name
    /// snapshot objects that were never written, so there is nothing else to delete.
    fn trim(&mut self) {
        let chain = self.stored().chain().clone();
        let items: Vec<GarbageItem> = chain.garbage().iter().map(|g| g.item().clone()).collect();
        let marked = chain.marked(&items).unwrap();
        self.replace(&marked);
        self.replace(&marked.forgotten(&items).unwrap());
    }
}

fn config() -> LogletConfig {
    LogletConfig::Dynamo {
        table: TableName::try_from("pulicat-log".to_string()).unwrap(),
    }
}

fn record_len(chain: &Chain) -> usize {
    encode_chain(chain).unwrap().len()
}

/// The chain of a table with an empty log and no snapshot, whose record is `bytes` bytes long.
/// Snapshot attempts that nobody trimmed fill it.
fn chain_of(bytes: usize) -> Chain {
    // The first `longer` items take one byte more than the others.
    let with = |longer: u64| {
        let attempt = |i: u64| {
            let prefix = "p".repeat(91 + usize::from(i < longer));
            let at = SnapshotLocation {
                bucket: BucketName::try_from("pulicat-snapshots".to_string()).unwrap(),
                prefix: KeyPrefix::try_from(prefix).unwrap(),
            };
            let id = SnapshotId::new(1_000 + i);
            let since = WallTime::new(1_796_378_400_000);
            Garbage::new(GarbageItem::Snapshot { id, at }, since, false)
        };
        let tail = OpenSegment::new(LogletId::new(1), config(), LogPos::new(0));
        let garbage = (0..3_400).map(attempt).collect();
        Chain::with_parts(ChainVersion::new(10_000), vec![], tail, None, garbage).unwrap()
    };
    let missing = bytes - record_len(&with(0));
    let chain = with(u64::try_from(missing).unwrap());
    assert_eq!(record_len(&chain), bytes);
    chain
}

fn is_extended(result: ExtendResult) -> bool {
    matches!(result, ExtendResult::Extended { .. })
}

/// A client's Put.
fn put(id: u8) -> ReplicaRequest {
    let op = Op::Put {
        key: Key::try_from(vec![id]).unwrap(),
        value: Value::try_from(b"v".to_vec()).unwrap(),
        cond: None,
    };
    ReplicaRequest::Submit(Txn::new(TxnId::new([id; 16]), vec![op]).unwrap())
}

#[test]
fn an_extend_with_no_room_is_refused_and_the_table_can_still_be_written() {
    let full = chain_of(StoreValue::MAX_LEN);
    let mut world = World::new(&full);
    let refused = world.extend();
    assert!(!is_extended(refused), "{refused:?}");
    assert!(*world.stored().chain() == full, "the chain changed");
    let write = world.send(put(1));
    world.expect_commit(write);

    world.trim();
    let extended = world.extend();
    assert!(is_extended(extended), "{extended:?}");
    let write = world.send(put(2));
    world.expect_commit(write);
}

/// The end of the tail is not known before the seal, so the check counts the longest one.
#[test]
fn an_extend_is_refused_from_one_byte_over_the_longest_record_it_could_write() {
    let fits = chain_of(StoreValue::MAX_LEN - MOST_ADDED);
    let longest = fits.extended(config(), LogPos::new(u64::MAX)).unwrap();
    assert_eq!(record_len(&longest), StoreValue::MAX_LEN);
    let extended = World::new(&fits).extend();
    assert!(is_extended(extended), "{extended:?}");

    let mut world = World::new(&chain_of(StoreValue::MAX_LEN - MOST_ADDED + 1));
    let refused = world.extend();
    assert!(!is_extended(refused), "{refused:?}");
    let write = world.send(put(1));
    world.expect_commit(write);
}

/// Another server sealed the tail and stopped before it wrote the chain, and the record is full.
/// A seal cannot be undone, so writes wait until a Trim makes room and an Extend adds a tail.
#[test]
fn a_tail_that_is_already_sealed_gets_a_successor_after_a_trim() {
    let mut world = World::new(&chain_of(StoreValue::MAX_LEN));
    let key = StoreKey::for_slot(LogletId::new(1), LogPos::new(0));
    let seal = encode_entry(&EntryV::V1(Entry::Seal)).unwrap();
    let value = StoreValue::try_from(seal).unwrap();
    world.store.handle(StoreRequest::PutIfAbsent { key, value });
    let write = world.send(put(1));
    let refused = world.extend();
    assert!(!is_extended(refused), "{refused:?}");
    assert_eq!(world.answer(write, 10), None);

    world.trim();
    let extended = world.extend();
    assert!(is_extended(extended), "{extended:?}");
    world.expect_commit(write);
}
