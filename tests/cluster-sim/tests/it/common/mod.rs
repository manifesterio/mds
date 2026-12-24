//! Seeds, runs made once and shared by the tests, and a pool of threads to make them.
use manifester_cluster_sim::{Bugs, Run, run_seed};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};

/// How many seeds a sweep runs: `CLUSTER_SIM_SEEDS`, or the fixed count of the fast check.
#[must_use]
pub fn seeds() -> u64 {
    env("CLUSTER_SIM_SEEDS").unwrap_or(16)
}

/// The first seed of a sweep: `CLUSTER_SIM_FIRST`, or 0.
#[must_use]
pub fn first() -> u64 {
    env("CLUSTER_SIM_FIRST").unwrap_or(0)
}

fn env(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|n| n.trim().parse().ok())
}

/// How to run one seed again on its own.
#[must_use]
pub fn replay(seed: u64) -> String {
    format!(
        "replay with: CLUSTER_SIM_SEED={seed} cargo test --release -p manifester-cluster-sim \
         --test it -- one_seed --nocapture"
    )
}

/// At most this many simulations run at once in the whole test binary.
fn slots() -> &'static (Mutex<u64>, Condvar) {
    static SLOTS: OnceLock<(Mutex<u64>, Condvar)> = OnceLock::new();
    SLOTS.get_or_init(|| {
        let cores = std::thread::available_parallelism().map_or(4, |n| n.get() as u64);
        (
            Mutex::new(env("CLUSTER_SIM_THREADS").unwrap_or(cores)),
            Condvar::new(),
        )
    })
}

/// Runs `seed` with `bugs` once a slot is free.
///
/// # Errors
/// When the simulation stops early, with why.
pub fn run(seed: u64, bugs: Bugs) -> Result<Run, String> {
    let (free, freed) = slots();
    {
        let mut free = free.lock().unwrap_or_else(PoisonError::into_inner);
        while *free == 0 {
            free = freed.wait(free).unwrap_or_else(PoisonError::into_inner);
        }
        *free -= 1;
    }
    let run = std::panic::catch_unwind(|| run_seed(seed, bugs)).unwrap_or_else(|panic| {
        let why = panic.downcast_ref::<String>().cloned();
        let why = why.or_else(|| panic.downcast_ref::<&str>().map(ToString::to_string));
        Err(format!(
            "the simulation panicked: {}",
            why.unwrap_or_default()
        ))
    });
    *free.lock().unwrap_or_else(PoisonError::into_inner) += 1;
    freed.notify_one();
    run
}

type Cell = Arc<OnceLock<Arc<Result<Run, String>>>>;

/// The run of `seed` with no bug planted, made once.
pub fn clean(seed: u64) -> Arc<Result<Run, String>> {
    static RUNS: OnceLock<Mutex<BTreeMap<u64, Cell>>> = OnceLock::new();
    let cell = {
        let mut runs = RUNS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Arc::clone(runs.entry(seed).or_default())
    };
    Arc::clone(cell.get_or_init(|| Arc::new(run(seed, Bugs::default()))))
}

/// `each` of the sweep's seeds, on as many threads as there are slots, in seed order.
pub fn sweep<T: Send>(each: impl Fn(u64) -> T + Sync) -> Vec<(u64, T)> {
    let (first, count) = (first(), seeds());
    let next = AtomicU64::new(first);
    let threads = slots().0.lock().map_or(1, |n| (*n).max(1));
    let found = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::SeqCst);
                    if seed >= first + count {
                        break;
                    }
                    let result = each(seed);
                    found
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push((seed, result));
                }
            });
        }
    });
    let mut found = found.into_inner().unwrap_or_else(PoisonError::into_inner);
    found.sort_by_key(|(seed, _)| *seed);
    found
}
