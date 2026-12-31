//! One seed decides everything: a run replays to the same history and hash, in this process and
//! in another one.
use crate::common::{KEPT, clean, first, run, seeds};
use manifester_cluster_sim::Bugs;
use std::process::Command;

/// The seeds run again in another process.
const SEEDS: [u64; 3] = [1, 2, 3];

#[track_caller]
fn hash_of(seed: u64) -> u64 {
    match &*clean(seed) {
        Ok(run) => run.trace_hash,
        Err(error) => panic!("seed {seed}: the run failed: {error}"),
    }
}

#[test]
fn a_seed_replays_to_the_same_history_in_one_process() {
    for seed in first()..first() + seeds().min(KEPT) {
        let again = run(seed, Bugs::default()).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let Ok(earlier) = &*clean(seed) else {
            panic!("seed {seed}: the first run failed");
        };
        assert_eq!(earlier.history, again.history, "seed {seed}");
        assert_eq!(earlier.trace_hash, again.trace_hash, "seed {seed}");
    }
}

#[test]
fn different_seeds_do_different_things() {
    let hashes: std::collections::BTreeSet<u64> = SEEDS.iter().map(|s| hash_of(*s)).collect();
    assert_eq!(hashes.len(), SEEDS.len());
}

/// Prints the trace hash of the seed in `CLUSTER_SIM_TRACE_SEED`, for the test below to read
/// from another process. Does nothing without it.
#[test]
fn prints_the_trace_hash_of_a_seed() {
    let Some(seed) = std::env::var("CLUSTER_SIM_TRACE_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
    else {
        return;
    };
    let run = run(seed, Bugs::default()).unwrap_or_else(|e| panic!("seed {seed}: {e}"));
    println!("trace {seed} {:016x}", run.trace_hash);
}

#[test]
fn a_seed_replays_to_the_same_hash_in_another_process() {
    let exe = std::env::current_exe().expect("the test binary");
    for seed in SEEDS {
        let output = Command::new(&exe)
            .args([
                "--exact",
                "replay::prints_the_trace_hash_of_a_seed",
                "--nocapture",
            ])
            .env("CLUSTER_SIM_TRACE_SEED", seed.to_string())
            .output()
            .expect("run the test binary");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let line = format!("trace {seed} {:016x}", hash_of(seed));
        assert!(
            stdout.lines().any(|l| l == line),
            "seed {seed}: expected {line:?} from the other process, got:\n{stdout}"
        );
    }
}
