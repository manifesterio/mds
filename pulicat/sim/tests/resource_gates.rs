//! Resource gates: what a snapshot costs a replica, counted in bytes the allocator handed out
//! and in the store reads a restored replica makes. They run in their own test binary because
//! they install a counting allocator, and they take turns so one gate's allocations never land
//! in another's count.
use pulicat_core::{
    BatchId, BucketName, CallId, Chain, ChainVersion, DEDUP_WINDOW, DataEntry, EncodedEntry,
    Instant, Key, KeyPrefix, KvState, LogPos, LogletConfig, LogletId, LogletLayout, Op,
    OpenSegment, Outbox, ReadConsistency, Replica, ReplicaDest, ReplicaId, ReplicaMsg,
    ReplicaRequest, ReplicaResult, SnapshotId, SnapshotLocation, SnapshotManifest, SnapshotReader,
    SnapshotWriter, StateMachine, StoreRequest, StoreResponse, TableName, Txn, TxnId, Value,
    VirtualDest, VirtualLog, VirtualMsg, WallTime, chain_create_request,
};
use pulicat_sim::{MemStore, StoreFaults, VirtualStores};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::alloc::System;
use std::collections::{BTreeSet, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

static TURN: Mutex<()> = Mutex::new(());

/// Waits for the other gates to finish.
fn take_turn() -> MutexGuard<'static, ()> {
    TURN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The most bytes one put may allocate while a captured copy of the state is alive, at any size
/// of state.
const PER_PUT_BYTES: u64 = 4 * 1024;
/// Puts in the entry of the copy-on-write gate.
const PUTS: u32 = 50;
const SMALL: u32 = 1_000;
const LARGE: u32 = 100_000;

fn key(n: u32) -> Key {
    Key::try_from(n.to_be_bytes().to_vec()).unwrap()
}

fn put(n: u32, fill: u8) -> Op {
    Op::Put {
        key: key(n),
        value: Value::try_from(vec![fill; 8]).unwrap(),
        cond: None,
    }
}

fn txn(id: u64, ops: Vec<Op>) -> Txn {
    let mut raw = [0; 16];
    raw[..8].copy_from_slice(&id.to_le_bytes());
    Txn::new(TxnId::new(raw), ops).unwrap()
}

fn entry(pos: u64, txns: Vec<Txn>) -> DataEntry {
    DataEntry::new(BatchId::new(ReplicaId::new(1), pos), txns).unwrap()
}

/// A state holding `keys` keys, built a hundred puts to the entry.
fn state_with(keys: u32) -> KvState {
    let mut kv = KvState::new(DEDUP_WINDOW);
    let (mut next, mut pos) = (0, 0_u64);
    while next < keys {
        let end = (next + 100).min(keys);
        let ops = (next..end).map(|k| put(k, 1)).collect();
        kv.apply_entry(LogPos::new(pos), &entry(pos, vec![txn(pos, ops)]))
            .unwrap();
        (next, pos) = (end, pos + 1);
    }
    kv
}

/// Runs `op` and returns the bytes it allocated.
fn measure<T>(op: impl FnOnce() -> T) -> u64 {
    let region = Region::new(GLOBAL);
    let out = op();
    let bytes = region.change().bytes_allocated;
    drop(out);
    u64::try_from(bytes).unwrap()
}

/// The least of a few runs of `op`, so another thread's stray allocation cannot raise it.
fn least_of_five(mut op: impl FnMut() -> u64) -> u64 {
    (0..5).map(|_| op()).min().unwrap()
}

/// What one `Capture` call costs a replica that holds `kv`, in bytes allocated.
fn capture_bytes(kv: KvState) -> u64 {
    let at_least = kv.applied();
    let mut replica = Replica::from_state(VirtualLog::new(ReplicaId::new(1)), kv);
    let mut call = 0;
    let mut capture = || {
        call += 1;
        let msg = ReplicaMsg::Call {
            call: CallId::new(call),
            req: ReplicaRequest::Capture { at_least },
        };
        let out = replica.receive(msg, Instant::new(1_000 * call));
        let answered = out.iter().any(|(m, _)| {
            matches!(
                m,
                ReplicaMsg::Done {
                    result: ReplicaResult::Captured(_),
                    ..
                }
            )
        });
        assert!(answered, "capture was not answered at once");
        out
    };
    drop(capture());
    least_of_five(|| measure(&mut capture))
}

#[test]
fn capture_costs_the_same_at_any_size_of_state() {
    let _turn = take_turn();
    let small = capture_bytes(state_with(SMALL));
    let large = capture_bytes(state_with(LARGE));
    eprintln!("capture: {small} bytes at {SMALL} keys, {large} bytes at {LARGE} keys");
    assert_eq!(
        small, large,
        "capture must not depend on the size of the state"
    );
}

/// Bytes one entry of `PUTS` overwrites allocates while a captured copy of the state is alive.
fn apply_bytes(keys: u32) -> u64 {
    let base = state_with(keys);
    let held = base.clone();
    let pos = base.applied();
    let stride = keys / PUTS;
    let ops = (0..PUTS).map(|i| put(i * stride, 2)).collect();
    let e = entry(pos.get(), vec![txn(1_000_000, ops)]);
    let bytes = least_of_five(|| {
        let mut next = base.clone();
        measure(|| next.apply_entry(pos, &e).unwrap())
    });
    drop(held);
    bytes
}

#[test]
fn applying_with_a_live_copy_costs_a_fixed_amount_per_put() {
    let _turn = take_turn();
    let small = apply_bytes(SMALL);
    let large = apply_bytes(LARGE);
    eprintln!(
        "apply of {PUTS} puts with a live copy: {small} bytes at {SMALL} keys, {large} bytes at {LARGE} keys"
    );
    let bound = PER_PUT_BYTES * u64::from(PUTS);
    assert!(
        small <= bound,
        "{small} bytes at {SMALL} keys; bound {bound}"
    );
    assert!(
        large <= bound,
        "{large} bytes at {LARGE} keys; bound {bound}"
    );
}

/// The most blocks a key may hold: a tree node, an entry, the key's bytes and the value's.
const PER_KEY_BLOCKS: u64 = 4;
/// The most bytes a key may hold beyond its own bytes and its value's.
const PER_KEY_BYTES: u64 = 136;

#[test]
fn a_key_holds_four_blocks_and_a_fixed_number_of_bytes_beyond_its_own() {
    let _turn = take_turn();
    let region = Region::new(GLOBAL);
    let kv = state_with(LARGE);
    let change = region.change();
    let keys = u64::from(LARGE);
    let blocks = u64::try_from(change.allocations - change.deallocations).unwrap();
    let bytes = u64::try_from(change.bytes_allocated - change.bytes_deallocated).unwrap();
    // Each key is 4 bytes and each value 8.
    let beyond = bytes - 12 * keys;
    eprintln!(
        "{keys} keys hold {blocks} blocks and {beyond} bytes beyond their own: {} bytes per key",
        beyond / keys
    );
    // The dedup table holds a few blocks for each entry, and an entry puts a hundred keys: at
    // most one more block for every ten keys.
    assert!(
        blocks <= PER_KEY_BLOCKS * keys + keys / 10,
        "{blocks} blocks for {keys} keys"
    );
    assert!(
        beyond <= PER_KEY_BYTES * keys,
        "{beyond} bytes beyond the keys and values of {keys} keys"
    );
    drop(kv);
}

/// The first position of the chain's first segment, the position the snapshot covers, and the
/// end of the log.
const FIRST: u64 = 15;
const COVERS: u64 = 20;
const TAIL: u64 = 40;

fn config() -> LogletConfig {
    LogletConfig::Dynamo {
        table: TableName::try_from("gate".to_string()).unwrap(),
    }
}

/// A replica and its stores, run by hand: what the replica sends is answered at once, and every
/// slot it asks for or gets back is noted.
struct Rig {
    replica: Replica,
    stores: VirtualStores,
    asked: Vec<LogPos>,
    returned: BTreeSet<LogPos>,
    answers: Vec<ReplicaResult>,
}

impl Rig {
    fn deliver(&mut self, out: Outbox<ReplicaMsg, ReplicaDest>, now: Instant) {
        let mut work: VecDeque<_> = out.into();
        while let Some((msg, dest)) = work.pop_front() {
            match (dest, msg) {
                (ReplicaDest::Caller, ReplicaMsg::Done { result, .. }) => self.answers.push(result),
                (ReplicaDest::Log(dest), ReplicaMsg::Log(msg)) => {
                    let reply = self.store(&dest, msg, now);
                    work.extend(self.replica.receive(ReplicaMsg::Log(reply), now));
                }
                _ => {}
            }
        }
    }

    fn store(&mut self, dest: &VirtualDest, msg: VirtualMsg, now: Instant) -> VirtualMsg {
        let at = WallTime::new(now.get() / 1_000_000);
        let store = self.stores.store_for(dest).unwrap();
        match msg {
            VirtualMsg::ToMeta { id, req } => VirtualMsg::FromMeta {
                id,
                resp: store.handle_at(req, at),
            },
            VirtualMsg::ToLoglet { loglet, id, req } => {
                let slot = match &req {
                    StoreRequest::ListFrom { from, .. } => from.slot(),
                    StoreRequest::Get { key } | StoreRequest::PutIfAbsent { key, .. } => key.slot(),
                    StoreRequest::PutIfVersion { .. } => None,
                };
                self.asked.extend(slot.map(|(_, pos)| pos));
                let resp = store.handle_at(req, at);
                let stored = match &resp.value {
                    StoreResponse::ListFrom(Ok(page)) => page.items().to_vec(),
                    StoreResponse::Get(Ok(Some(item))) => vec![item.clone()],
                    _ => Vec::new(),
                };
                self.returned
                    .extend(stored.iter().filter_map(|s| s.key().slot()).map(|(_, p)| p));
                VirtualMsg::FromLoglet { loglet, id, resp }
            }
            other => other,
        }
    }
}

/// A replica restored from a snapshot at `COVERS`, over a log whose first segment starts at
/// `FIRST`: nothing below that position is in any store. It reads to the end of the log.
fn restored_rig() -> Rig {
    let entries: Vec<DataEntry> = (0..TAIL)
        .map(|p| {
            let n = u32::try_from(p % 7).unwrap();
            entry(p, vec![txn(p + 1, vec![put(n, u8::try_from(p).unwrap())])])
        })
        .collect();
    let mut model = KvState::new(DEDUP_WINDOW);
    for (p, e) in entries
        .iter()
        .enumerate()
        .take(usize::try_from(COVERS).unwrap())
    {
        model.apply_entry(LogPos::new(p as u64), e).unwrap();
    }
    let id = SnapshotId::new(2);
    let at = SnapshotLocation {
        bucket: BucketName::try_from("gates".to_string()).unwrap(),
        prefix: KeyPrefix::try_from("t/".to_string()).unwrap(),
    };
    let mut writer = SnapshotWriter::new(model.clone(), id, 4096);
    let parts: Vec<Vec<u8>> = writer.by_ref().collect();
    let (bytes, count, checksum) = writer.finish();
    let manifest = SnapshotManifest::new(id, LogPos::new(COVERS), at, bytes, count, checksum);
    let mut reader = SnapshotReader::new(&manifest);
    for part in &parts {
        reader.push(part).unwrap();
    }
    let restored = reader.finish().unwrap();
    assert_eq!(restored, model);

    let loglet = LogletId::new(2);
    let tail = OpenSegment::new(loglet, config(), LogPos::new(FIRST));
    let chain = Chain::with_parts(
        ChainVersion::new(5),
        Vec::new(),
        tail,
        Some(manifest),
        Vec::new(),
    )
    .unwrap();
    let quiet = |n| MemStore::new(n, StoreFaults::default());
    let mut stores = VirtualStores::new(quiet(1), vec![(config(), quiet(2))]);
    stores
        .store_for(&VirtualDest::Meta)
        .unwrap()
        .handle(chain_create_request(&chain).unwrap());
    let layout = LogletLayout::new(loglet, LogPos::new(FIRST));
    for p in FIRST..TAIL {
        let entry = entries[usize::try_from(p).unwrap()].clone();
        let value = EncodedEntry::new(entry, LogPos::new(u64::MAX)).unwrap();
        stores
            .store_for(&VirtualDest::Loglet(config()))
            .unwrap()
            .handle(StoreRequest::PutIfAbsent {
                key: layout.slot_key(LogPos::new(p)),
                value: value.bytes().clone(),
            });
    }
    Rig {
        replica: Replica::from_state(VirtualLog::new(ReplicaId::new(9)), restored),
        stores,
        asked: Vec::new(),
        returned: BTreeSet::new(),
        answers: Vec::new(),
    }
}

#[test]
fn a_restored_replica_reads_only_what_the_snapshot_lacks() {
    let mut rig = restored_rig();
    let call = ReplicaMsg::Call {
        call: CallId::new(1),
        req: ReplicaRequest::Get {
            key: key(0),
            consistency: ReadConsistency::Linearizable,
        },
    };
    let mut now = 0;
    let out = rig.replica.receive(call, Instant::new(now));
    rig.deliver(out, Instant::new(now));
    while rig.answers.is_empty() && now < 5_000_000_000 {
        now += 10_000_000;
        let out = rig.replica.tick(Instant::new(now));
        rig.deliver(out, Instant::new(now));
    }
    assert!(
        matches!(rig.answers.as_slice(), [ReplicaResult::Got { at, .. }] if at.get() == TAIL),
        "the read was not answered at the end of the log: {:?}",
        rig.answers
    );
    assert_eq!(rig.replica.state().applied().get(), TAIL);
    assert!(!rig.replica.needs_reload());
    let lowest = rig.asked.iter().min().copied().unwrap();
    assert!(
        lowest.get() >= FIRST,
        "the replica asked a store for position {lowest:?}, below the first segment at {FIRST}"
    );
    // The tail is found by a linear scan from the segment's first position, so entries between
    // that position and the snapshot's are read once more, but never applied: the state refuses
    // any position but the next one.
    let all: BTreeSet<LogPos> = (FIRST..TAIL).map(LogPos::new).collect();
    let needed: BTreeSet<LogPos> = (COVERS..TAIL).map(LogPos::new).collect();
    assert!(
        needed.is_subset(&rig.returned) && rig.returned.is_subset(&all),
        "the replica read {:?}",
        rig.returned
    );
}
