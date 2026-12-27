//! The in-memory store held to the shared store contract, and a check that the contract notices
//! a store that overwrites existing keys.
use pulicat_contract::{
    ContractViolation, Observed, Stores, check_store_contract, check_trim_contract,
};
use pulicat_core::{
    CasStore, ListLimit, LogPos, LogletId, LogletLayout, Page, PutIfAbsentOutcome,
    PutIfVersionOutcome, ReadError, StoreKey, StoreRequest, StoreResponse, StoreValue,
    StoreVersion, Stored, Timed, TrimError, TrimStore, VirtualTableId, WallTime, WriteError,
    chain_key,
};
use pulicat_sim::{MemStore, StoreFaults};
use std::collections::BTreeMap;
use std::future::{Future, ready};
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

const ALWAYS: u32 = 1_000_000;

/// The store's clock, which stands still.
const STORE_TIME: WallTime = WallTime::new(1_796_378_400_000);

/// A handle on a `MemStore` that applies its own fault rates to every call. Handles can share one
/// store, as two clients of one table do.
struct Shared {
    store: Arc<Mutex<MemStore>>,
    faults: StoreFaults,
    /// Defect for checking the contract: a listing from any other group also returns the chain item.
    leak_chain: bool,
    /// Defect for checking the contract: a replace on a slot key is accepted instead of refused.
    accept_slot_replace: bool,
}

impl Shared {
    fn call(&self, request: StoreRequest) -> Timed<StoreResponse> {
        let mut store = self.store.lock().unwrap_or_else(PoisonError::into_inner);
        store.set_faults(self.faults);
        store.handle_at(request, STORE_TIME)
    }
}

impl Shared {
    /// `result` with the chain item, if there is one, added after its items.
    fn with_chain(&self, result: Result<Page, ReadError>) -> Result<Page, ReadError> {
        let page = result?;
        let answer = self.call(StoreRequest::Get { key: chain_key() });
        let StoreResponse::Get(chain) = answer.value else {
            panic!("the store did not answer a Get with a Get answer");
        };
        let exhausted = page.exhausted();
        let mut items = page.into_items();
        items.extend(chain?);
        Ok(Page::new(items, exhausted))
    }
}

fn mismatch(expected: &str, got: &StoreResponse) -> ! {
    panic!("the store answered {got:?} where a {expected} answer was expected")
}

impl CasStore for Shared {
    fn put_if_absent(
        &self,
        key: StoreKey,
        value: StoreValue,
    ) -> impl Future<Output = Timed<Result<PutIfAbsentOutcome, WriteError>>> + Send {
        let Timed { value, at } = self.call(StoreRequest::PutIfAbsent { key, value });
        match value {
            StoreResponse::PutIfAbsent(value) => ready(Timed { value, at }),
            other => mismatch("PutIfAbsent", &other),
        }
    }

    fn put_if_version(
        &self,
        key: StoreKey,
        value: StoreValue,
        expected: StoreVersion,
    ) -> impl Future<Output = Timed<Result<PutIfVersionOutcome, WriteError>>> + Send {
        if self.accept_slot_replace && key != chain_key() {
            return ready(Timed {
                value: Ok(PutIfVersionOutcome::Written(expected)),
                at: Some(STORE_TIME),
            });
        }
        let Timed { value, at } = self.call(StoreRequest::PutIfVersion {
            key,
            value,
            expected,
        });
        match value {
            StoreResponse::PutIfVersion(value) => ready(Timed { value, at }),
            other => mismatch("PutIfVersion", &other),
        }
    }

    fn get(
        &self,
        key: StoreKey,
    ) -> impl Future<Output = Timed<Result<Option<Stored>, ReadError>>> + Send {
        let Timed { value, at } = self.call(StoreRequest::Get { key });
        match value {
            StoreResponse::Get(value) => ready(Timed { value, at }),
            other => mismatch("Get", &other),
        }
    }

    fn list_from(
        &self,
        from: StoreKey,
        limit: ListLimit,
    ) -> impl Future<Output = Timed<Result<Page, ReadError>>> + Send {
        let leak = self.leak_chain && from != chain_key();
        let Timed { value, at } = self.call(StoreRequest::ListFrom { from, limit });
        match value {
            StoreResponse::ListFrom(value) if leak => ready(Timed {
                value: self.with_chain(value),
                at,
            }),
            StoreResponse::ListFrom(value) => ready(Timed { value, at }),
            other => mismatch("ListFrom", &other),
        }
    }
}

impl TrimStore for Shared {
    fn delete_run(
        &self,
        from: StoreKey,
        to: StoreKey,
    ) -> impl Future<Output = Result<(), TrimError>> + Send {
        let mut store = self.store.lock().unwrap_or_else(PoisonError::into_inner);
        store.set_faults(self.faults);
        ready(store.delete_run(&from, &to).map(|_| ()))
    }
}

/// Runs a future that never waits: the in-memory store answers on the first poll.
fn run_now<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("a check waited, but the in-memory store never does"),
    }
}

fn shared(store: MemStore, faults: StoreFaults) -> Shared {
    Shared {
        store: Arc::new(Mutex::new(store)),
        faults,
        leak_chain: false,
        accept_slot_replace: false,
    }
}

/// One store per virtual table, all kept in memory. Handles for the same table share its store.
struct Tables {
    tables: Mutex<BTreeMap<VirtualTableId, Arc<Mutex<MemStore>>>>,
    seeds: AtomicU64,
}

impl Tables {
    fn store_for(&self, vt: &VirtualTableId) -> Arc<Mutex<MemStore>> {
        let mut tables = self.tables.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(tables.entry(vt.clone()).or_insert_with(|| {
            let seed = self.seeds.fetch_add(1, Ordering::Relaxed);
            let mem = MemStore::new(seed, StoreFaults::default()).with_short_pages(500_000);
            Arc::new(Mutex::new(mem))
        }))
    }
}

fn stores(main_faults: StoreFaults, leak_chain: bool, accept_slot_replace: bool) -> Stores<Shared> {
    let tables = Arc::new(Tables {
        tables: Mutex::new(BTreeMap::new()),
        seeds: AtomicU64::new(1),
    });
    let impatient_faults = StoreFaults {
        write_indeterminate_ppm: ALWAYS,
        read_unavailable_ppm: ALWAYS,
        ..StoreFaults::default()
    };
    let missing_faults = StoreFaults {
        write_unavailable_ppm: ALWAYS,
        read_unavailable_ppm: ALWAYS,
        ..StoreFaults::default()
    };
    let for_open = Arc::clone(&tables);
    let for_impatient = tables;
    Stores {
        open: Box::new(move |vt| Shared {
            store: for_open.store_for(vt),
            faults: main_faults,
            leak_chain,
            accept_slot_replace,
        }),
        impatient: Box::new(move |vt| Shared {
            store: for_impatient.store_for(vt),
            faults: impatient_faults,
            leak_chain: false,
            accept_slot_replace: false,
        }),
        missing: shared(MemStore::new(3, StoreFaults::default()), missing_faults),
    }
}

fn run_contract(
    main_faults: StoreFaults,
    leak_chain: bool,
    accept_slot_replace: bool,
) -> Result<Observed, Vec<ContractViolation>> {
    run_now(check_store_contract(&stores(
        main_faults,
        leak_chain,
        accept_slot_replace,
    )))
}

#[test]
fn mem_store_meets_the_store_contract() {
    match run_contract(StoreFaults::default(), false, false) {
        Ok(observed) => {
            eprintln!("contract met; observed {observed:?}");
            assert!(observed.short_pages > 0, "no short page was ever returned");
        }
        Err(violations) => {
            for v in &violations {
                eprintln!("violation: {v}");
            }
            panic!("{} contract violation(s)", violations.len());
        }
    }
}

#[test]
fn mem_store_meets_the_trim_contract() {
    let result = run_now(check_trim_contract(&stores(
        StoreFaults::default(),
        false,
        false,
    )));
    if let Err(violations) = result {
        for v in &violations {
            eprintln!("violation: {v}");
        }
        panic!("{} trim contract violation(s)", violations.len());
    }
}

#[test]
fn the_contract_catches_a_store_that_overwrites() {
    let faults = StoreFaults {
        overwrite_ppm: ALWAYS,
        ..StoreFaults::default()
    };
    let violations = run_contract(faults, false, false)
        .expect_err("an overwriting store must violate the contract");
    for v in &violations {
        eprintln!("violation: {v}");
    }
    for check in ["create_once", "create_race_one_winner"] {
        assert!(
            violations.iter().any(|v| v.check == check),
            "{check} did not fail"
        );
    }
}

#[test]
fn the_contract_catches_a_listing_that_leaves_its_group() {
    let violations = run_contract(StoreFaults::default(), true, false)
        .expect_err("a listing that returns the chain item must violate the contract");
    for v in &violations {
        eprintln!("violation: {v}");
    }
    assert!(
        violations.iter().any(|v| matches!(
            v.check,
            "listing_keeps_to_its_loglet" | "listing_ordered_and_bounded"
        )),
        "no listing check failed"
    );
}

#[test]
fn the_contract_catches_a_store_that_replaces_slots() {
    let violations = run_contract(StoreFaults::default(), false, true)
        .expect_err("a store that accepts a slot replace must violate the contract");
    for v in &violations {
        eprintln!("violation: {v}");
    }
    assert!(
        violations.iter().any(|v| v.check == "slot_replace_refused"),
        "slot_replace_refused did not fail"
    );
}

#[test]
fn a_slot_replace_changes_nothing_in_the_mem_store() {
    let mut mem = MemStore::new(1, StoreFaults::default());
    let key = LogletLayout::new(LogletId::new(1), LogPos::new(0)).slot_key(LogPos::new(1));
    let value = |b: &[u8]| StoreValue::try_from(b.to_vec()).unwrap();
    let StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(version))) =
        mem.handle(StoreRequest::PutIfAbsent {
            key: key.clone(),
            value: value(b"a"),
        })
    else {
        panic!("create failed");
    };
    let writes = mem.writes();
    let StoreResponse::PutIfVersion(answer) = mem.handle(StoreRequest::PutIfVersion {
        key: key.clone(),
        value: value(b"b"),
        expected: version.clone(),
    }) else {
        panic!("not a PutIfVersion answer");
    };
    assert_eq!(answer, Err(WriteError::Unavailable));
    assert_eq!(mem.writes(), writes);
    let kept = mem.peek(&key).unwrap();
    assert_eq!(kept.value().as_bytes(), b"a");
    assert_eq!(kept.version(), &version);
}

#[test]
fn listings_never_leave_their_loglet() {
    let mut mem = MemStore::new(1, StoreFaults::default());
    let layout = |loglet| LogletLayout::new(LogletId::new(loglet), LogPos::new(0));
    let slot = |loglet, pos| layout(loglet).slot_key(LogPos::new(pos));
    let mut keys = vec![slot(1, 1), slot(1, 2), slot(1, 3), slot(2, 1), slot(2, 2)];
    keys.push(chain_key());
    for (n, key) in keys.into_iter().enumerate() {
        let value = StoreValue::try_from(vec![u8::try_from(n).unwrap()]).unwrap();
        mem.handle(StoreRequest::PutIfAbsent { key, value });
    }
    let limit = |n| ListLimit::new(std::num::NonZeroU32::new(n).unwrap());
    let cases = [
        (slot(1, 2), 10, vec![slot(1, 2), slot(1, 3)], true),
        (slot(1, 4), 10, vec![], true),
        (slot(3, 1), 10, vec![], true),
        (chain_key(), 10, vec![chain_key()], true),
        (slot(1, 1), 2, vec![slot(1, 1), slot(1, 2)], false),
    ];
    for (from, n, want, exhausted) in cases {
        let StoreResponse::ListFrom(Ok(page)) = mem.handle(StoreRequest::ListFrom {
            from: from.clone(),
            limit: limit(n),
        }) else {
            panic!("listing from {from:?} failed");
        };
        let got: Vec<&StoreKey> = page.items().iter().map(Stored::key).collect();
        assert_eq!(got, want.iter().collect::<Vec<_>>(), "from {from:?}");
        assert_eq!(page.exhausted(), exhausted, "from {from:?}");
    }
}
