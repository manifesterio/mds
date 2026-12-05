//! Several servers on one virtual table, with clients, a faulty network, faulty links to the
//! stores, crashes and clock skew, all drawn from one seed. Every run is checked against a black
//! box linearizability search and a white box replay of the durable log.
use pulicat_server_sim::scenario::{self, Bugs, COMMON, RARE, Run};
use pulicat_server_sim::{Outcome, Violation};
use std::collections::BTreeMap;

/// How many seeds a test runs: `SIM_SEEDS`, a few dozen by default so the fast check stays fast.
fn seeds() -> u64 {
    std::env::var("SIM_SEEDS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(64)
}

/// From this many seeds up, the coverage test also requires the rare paths.
const RARE_FROM: u64 = 200;

fn first_violation(run: &Run, checker: &str) -> Option<Violation> {
    scenario::check_all(run)
        .into_iter()
        .find(|v| v.checker == checker)
}

#[test]
fn every_run_is_correct() {
    for seed in 0..seeds() {
        let run = scenario::run(seed, Bugs::default());
        let violations = scenario::check_all(&run);
        assert!(violations.is_empty(), "seed {seed}: {violations:#?}");
    }
}

#[test]
fn runs_commit_and_read() {
    // A run that did nothing would pass every check, so the history must hold real work.
    for seed in 0..seeds() {
        let run = scenario::run(seed, Bugs::default());
        let commits = run
            .history
            .iter()
            .filter(|e| matches!(e.outcome, Outcome::Committed { .. }))
            .count();
        let reads = run
            .history
            .iter()
            .filter(|e| matches!(e.outcome, Outcome::Value { .. }))
            .count();
        assert!(
            commits >= 5 && reads >= 5,
            "seed {seed}: {commits} commits, {reads} reads"
        );
    }
}

#[test]
fn every_call_after_the_faults_heal_is_answered() {
    for seed in 0..seeds() {
        let run = scenario::run(seed, Bugs::default());
        assert!(run.heal_ms > 0, "seed {seed}: the faults never ended");
        let late: Vec<_> = run
            .history
            .iter()
            .filter(|e| e.start_ms >= run.heal_ms)
            .collect();
        assert!(!late.is_empty(), "seed {seed}: nothing ran after the heal");
        // The last calls of every client are reads that wait for an answer however long it takes.
        let finals = late
            .iter()
            .filter(|e| matches!(e.outcome, Outcome::Value { .. }))
            .count();
        assert!(
            finals >= 6,
            "seed {seed}: only {finals} reads answered after the heal"
        );
        let unanswered: Vec<_> = scenario::check_all(&run)
            .into_iter()
            .filter(|v| v.checker == "answered")
            .collect();
        assert!(unanswered.is_empty(), "seed {seed}: {unanswered:#?}");
    }
}

#[test]
fn a_seed_replays_to_the_same_trace_with_every_fault_on() {
    for seed in 0..seeds().max(32) {
        let (first, second) = (
            scenario::run(seed, Bugs::default()),
            scenario::run(seed, Bugs::default()),
        );
        assert_eq!(first.history, second.history, "seed {seed}");
        assert_eq!(
            first.world.trace_hash(),
            second.world.trace_hash(),
            "seed {seed}"
        );
    }
}

#[test]
fn different_seeds_do_different_things() {
    let hashes: std::collections::BTreeSet<u64> = (0..8)
        .map(|s| scenario::run(s, Bugs::default()).world.trace_hash())
        .collect();
    assert_eq!(hashes.len(), 8);
}

#[test]
fn every_path_is_reached() {
    let n = seeds();
    let mut total: BTreeMap<&'static str, u64> = BTreeMap::new();
    for seed in 0..n {
        for (name, count) in scenario::coverage(&scenario::run(seed, Bugs::default())) {
            *total.entry(name).or_default() += count;
        }
    }
    eprintln!("coverage over {n} seeds: {total:#?}");
    let required = COMMON.iter().chain(if n >= RARE_FROM { RARE } else { &[] });
    let missing: Vec<_> = required
        .filter(|name| total.get(*name).copied().unwrap_or(0) == 0)
        .collect();
    assert!(
        missing.is_empty(),
        "never reached in {n} seeds: {missing:?}"
    );
}

/// Runs `bugs` over the seeds and returns the first seed `checker` flagged.
fn caught_by(name: &str, checker: &str, bugs: Bugs) -> u64 {
    let n = seeds();
    let hit = (0..n).find_map(|seed| {
        let run = scenario::run(seed, bugs);
        first_violation(&run, checker).map(|v| (seed, v))
    });
    let (seed, violation) =
        hit.unwrap_or_else(|| panic!("{name}: {checker} caught nothing in {n} seeds"));
    eprintln!(
        "{name}: caught by {checker} at seed {seed}: {}",
        violation.detail
    );
    seed
}

#[test]
fn a_dropped_acknowledged_write_is_caught_by_the_reference_check() {
    let bugs = Bugs {
        drop_acked_ppm: 20_000,
        ..Bugs::default()
    };
    caught_by("dropped acknowledged write", "reference", bugs);
}

#[test]
fn an_overwritten_slot_is_caught_by_the_reference_check() {
    let bugs = Bugs {
        overwrite_ppm: 300_000,
        ..Bugs::default()
    };
    caught_by("overwritten slot", "reference", bugs);
}

#[test]
fn a_retry_under_a_new_transaction_id_is_caught() {
    let bugs = Bugs {
        retry_new_txn_id: true,
        ..Bugs::default()
    };
    caught_by("retry with a new txn id", "reference", bugs);
    // The black box sees a double apply only when a read or an aborted conditional put shows
    // it, which is rare; a long sweep is sure to include one.
    if seeds() >= RARE_FROM {
        caught_by("retry with a new txn id", "linearizability", bugs);
    }
}

#[test]
fn a_store_that_hides_written_slots_is_caught() {
    let bugs = Bugs {
        hide_slot_ppm: 800_000,
        ..Bugs::default()
    };
    caught_by("hidden slots", "linearizability", bugs);
}
