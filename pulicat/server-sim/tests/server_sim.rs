//! Several servers on one virtual table, with clients, a faulty network, faulty links to the
//! stores, crashes and clock skew, all drawn from one seed. Every run is checked against a black
//! box linearizability search and a white box replay of the durable log.
use pulicat_server_sim::scenario::{self, Bugs, COMMON, RARE, Run};
use pulicat_server_sim::{Outcome, Violation};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

/// How many seeds a test runs: `SIM_SEEDS`, a few dozen by default so the fast check stays fast.
fn seeds() -> u64 {
    std::env::var("SIM_SEEDS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(64)
}

/// From this many seeds up, the coverage test also requires the rare paths.
const RARE_FROM: u64 = 200;

/// The run of `seed` with no defects. A run is the slow part of a test, and several tests look
/// at the same ones, so each is made once.
fn cached(seed: u64) -> Arc<Run> {
    type Cell = Arc<OnceLock<Arc<Run>>>;
    static RUNS: OnceLock<Mutex<BTreeMap<u64, Cell>>> = OnceLock::new();
    let cell = {
        let mut runs = RUNS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(runs.entry(seed).or_default())
    };
    Arc::clone(cell.get_or_init(|| Arc::new(scenario::run(seed, Bugs::default()))))
}

fn first_violation(run: &Run, checker: &str) -> Option<Violation> {
    scenario::check_all(run)
        .into_iter()
        .find(|v| v.checker == checker)
}

#[test]
fn every_run_is_correct() {
    for seed in 0..seeds() {
        let run = cached(seed);
        let violations = scenario::check_all(&run);
        assert!(violations.is_empty(), "seed {seed}: {violations:#?}");
    }
}

#[test]
fn runs_commit_and_read() {
    // A run that did nothing would pass every check, so the history must hold real work.
    for seed in 0..seeds() {
        let run = cached(seed);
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
        let run = cached(seed);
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
        let (first, second) = (cached(seed), scenario::run(seed, Bugs::default()));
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
    let hashes: std::collections::BTreeSet<u64> =
        (0..8).map(|s| cached(s).world.trace_hash()).collect();
    assert_eq!(hashes.len(), 8);
}

#[test]
fn every_path_is_reached() {
    let n = seeds();
    let mut total: BTreeMap<&'static str, u64> = BTreeMap::new();
    for seed in 0..n {
        for (name, count) in scenario::coverage(&cached(seed)) {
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
    // The linearizability search may give up on a history with a great many calls that never
    // got an answer; it must be seldom, or the check says little.
    let gave_up = total.get("lin.gave_up").copied().unwrap_or(0);
    assert!(
        gave_up * 10 <= n,
        "the search gave up on {gave_up} of {n} runs"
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

#[test]
fn an_append_counter_recorded_one_too_high_is_caught_by_the_reference_check() {
    let bugs = Bugs {
        append_counter_off_by_one: true,
        ..Bugs::default()
    };
    caught_by("append counter off by one", "reference", bugs);
}

#[test]
fn an_also_counter_recorded_one_too_high_is_caught_by_the_reference_check() {
    let bugs = Bugs {
        also_counter_off_by_one: true,
        ..Bugs::default()
    };
    caught_by("also counter off by one", "reference", bugs);
}

#[test]
fn a_scan_page_that_loses_an_item_is_caught_by_the_reference_check() {
    let bugs = Bugs {
        scan_drops_item: true,
        ..Bugs::default()
    };
    caught_by("scan page missing an item", "reference", bugs);
}

#[test]
fn the_client_defects_fire_in_at_most_one_seed_in_twenty() {
    let n = seeds();
    for (name, counter, bugs) in [
        (
            "append counter off by one",
            "bug.append_counter_off",
            Bugs {
                append_counter_off_by_one: true,
                ..Bugs::default()
            },
        ),
        (
            "also counter off by one",
            "bug.also_counter_off",
            Bugs {
                also_counter_off_by_one: true,
                ..Bugs::default()
            },
        ),
        (
            "scan page missing an item",
            "bug.scan_item_dropped",
            Bugs {
                scan_drops_item: true,
                ..Bugs::default()
            },
        ),
    ] {
        // The defect is on in a fixed one seed in 32, so only those seeds can fire it.
        let fired = (0..n)
            .filter(|seed| {
                bugs.client_defect(*seed)
                    && scenario::run(*seed, bugs)
                        .world
                        .counters()
                        .all()
                        .contains_key(counter)
            })
            .count() as u64;
        eprintln!("{name}: fired in {fired} of {n} seeds");
        assert!(fired >= 1, "{name} never fired in {n} seeds");
        assert!(fired * 20 <= n, "{name} fired in {fired} of {n} seeds");
    }
}

// ----- the snapshot, trim and reload paths -----

#[test]
fn every_server_answers_a_read_after_the_faults_heal() {
    for seed in 0..seeds() {
        let run = cached(seed);
        for server in ["s0", "s1", "s2"] {
            let answered = run.history.iter().any(|e| {
                e.server == server
                    && e.start_ms >= run.heal_ms
                    && matches!(e.outcome, Outcome::Value { .. })
            });
            assert!(
                answered,
                "seed {seed}: {server} answered no read after the heal"
            );
        }
    }
}

#[test]
fn a_snapshot_store_that_loses_a_part_is_caught_and_the_server_stays_unavailable() {
    let bugs = Bugs {
        snapshot_drops_parts_ppm: 1_000_000,
        ..Bugs::default()
    };
    caught_by("snapshot that lost a part", "snapshot_contents", bugs);
    // Every restart finds a snapshot its checksum refuses: the server does not start, and
    // never serves a wrong value.
    let seed = caught_by("snapshot that lost a part", "available", bugs);
    let run = scenario::run(seed, bugs);
    let found: Vec<_> = scenario::check_all(&run)
        .into_iter()
        .map(|v| v.checker)
        .collect();
    for wrong in ["linearizability", "reference"] {
        assert!(!found.contains(&wrong), "seed {seed}: {found:?}");
    }
}

#[test]
fn a_snapshot_read_that_returns_wrong_bytes_leaves_the_server_unavailable_not_wrong() {
    let bugs = Bugs {
        snapshot_corrupt_read_ppm: 1_000_000,
        ..Bugs::default()
    };
    let seed = caught_by("corrupt snapshot reads", "available", bugs);
    let run = scenario::run(seed, bugs);
    let found: Vec<_> = scenario::check_all(&run)
        .into_iter()
        .map(|v| v.checker)
        .collect();
    for wrong in ["linearizability", "reference", "snapshot_contents"] {
        assert!(!found.contains(&wrong), "seed {seed}: {found:?}");
    }
    caught_by("corrupt snapshot reads", "answered", bugs);
}

#[test]
fn a_loglet_delete_that_overruns_its_range_is_caught() {
    let bugs = Bugs {
        loglet_delete_overrun_ppm: 1_000_000,
        ..Bugs::default()
    };
    caught_by("loglet delete past its end", "trim_referenced", bugs);
}

#[test]
fn a_snapshot_delete_that_removes_the_published_snapshot_is_caught() {
    let bugs = Bugs {
        snapshot_delete_newest_ppm: 1_000_000,
        ..Bugs::default()
    };
    caught_by("snapshot delete of the newest", "trim_referenced", bugs);
}

#[test]
fn a_wall_clock_that_jumps_ahead_on_one_server_makes_trim_early_and_is_caught() {
    let bugs = Bugs {
        lone_clock_jump: true,
        ..Bugs::default()
    };
    caught_by("one fast clock", "trim_grace", bugs);
}

/// Prints the trace hash of seeds 0 and 1 when `PIN_HASH=1`. The split plan compares these
/// hashes before and after a structural change.
#[test]
fn pin_prints_seed_hashes() {
    if std::env::var("PIN_HASH").ok().as_deref() != Some("1") {
        return;
    }
    for seed in 0..2 {
        let run = scenario::run(seed, Bugs::default());
        eprintln!("pin server_sim seed {seed} {:016x}", run.world.trace_hash());
    }
}
