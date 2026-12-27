//! Whole-server runs with a plan written out in full: a server that lags and must reload from a
//! snapshot, one that restarts after a trim, crashes in the middle of a snapshot, a trim and a
//! load, and a snapshot store that misbehaves. Each run is checked like a random one.
use pulicat_core::{StoredChain, chain_key};
use pulicat_server_sim::harness::trim_grace;
use pulicat_server_sim::hooks::CrashPoint;
use pulicat_server_sim::scenario::{Run, Setup, check_all, execute};
use pulicat_server_sim::stores::LinkFaults;
use pulicat_server_sim::{Action, AdminCall, Bugs, Outcome, Timed};

const SEEDS: u64 = 6;

fn at(at_ms: u64, action: Action) -> Timed {
    Timed { at_ms, action }
}

fn setup(plan: Vec<Timed>) -> Setup {
    Setup {
        clients: 2,
        keys: 3,
        calls: 16,
        pace_ms: 200,
        latency: (1, 5),
        heal_ms: 70_000,
        plan,
    }
}

/// A jump of the stores' clocks that carries the garbage of earlier snapshots past its grace.
fn past_grace(seed: u64) -> Action {
    let grace = u64::try_from(trim_grace(seed).as_millis()).unwrap();
    Action::Skew(grace + 1_000)
}

fn count(run: &Run, name: &str) -> u64 {
    run.world.counters().all().get(name).copied().unwrap_or(0)
}

fn correct(seed: u64, run: &Run) {
    let violations = check_all(run);
    assert!(violations.is_empty(), "seed {seed}: {violations:#?}");
}

fn garbage_left(run: &Run) -> usize {
    let stored = run.world.meta().peek(&chain_key()).expect("a chain record");
    StoredChain::from_stored(&stored)
        .unwrap()
        .chain()
        .garbage()
        .len()
}

/// Whether a loglet's slots are still in the store.
fn slots_of(run: &Run, loglet: u64) -> usize {
    let prefix = format!("{loglet:020}/");
    run.world
        .loglets()
        .contents()
        .iter()
        .filter(|(key, ..)| key.starts_with(prefix.as_bytes()))
        .count()
}

const SNAPSHOT: Action = Action::Admin(0, AdminCall::Snapshot);

/// When the trims of these runs begin: long enough after the snapshots that no server can still
/// be using the loglets they dropped.
const TRIM_AT: u64 = 65_000;

fn trim(server: usize) -> Action {
    Action::Admin(server, AdminCall::Trim)
}

#[test]
fn a_server_cut_off_while_the_others_snapshot_reloads_from_the_snapshot() {
    let mut reloads = 0;
    for seed in 0..SEEDS {
        let plan = vec![
            at(200, Action::CutOff(2, true)),
            at(1_800, SNAPSHOT),
            at(3_000, Action::CutOff(2, false)),
        ];
        let run = execute(seed, Bugs::default(), setup(plan));
        correct(seed, &run);
        assert!(count(&run, "snapshots.done") >= 1, "seed {seed}");
        reloads += count(&run, "snapshots.reloads");
    }
    assert!(reloads >= SEEDS / 2, "{reloads} reloads in {SEEDS} seeds");
}

#[test]
fn a_server_cut_off_while_the_others_trim_reloads_from_the_snapshot() {
    for seed in 0..SEEDS {
        let plan = vec![
            at(200, Action::CutOff(2, true)),
            at(1_800, SNAPSHOT),
            at(3_000, Action::CutOff(2, false)),
            at(TRIM_AT - 1_000, past_grace(seed)),
            at(TRIM_AT, trim(1)),
        ];
        let run = execute(seed, Bugs::default(), setup(plan));
        correct(seed, &run);
        assert!(count(&run, "trims.loglets_deleted") >= 1, "seed {seed}");
        assert_eq!(
            slots_of(&run, 1),
            0,
            "seed {seed}: loglet 1 was not deleted"
        );
    }
}

#[test]
fn a_stale_server_believes_its_write_into_a_deleted_loglet_only_if_the_grace_is_too_short() {
    // A server that was cut off keeps using the chain it read, for up to a minute by its own
    // clock. Here the stores' clocks jump past the grace just after the snapshot, trim deletes a
    // loglet with its seal marker, and the stale server writes into the emptied loglet. After a
    // grace of a minute or more, the store's answer comes too long after the chain to be used. A
    // shorter grace, which a real server refuses, lets the server believe the write.
    let (mut strays, mut believed) = (0, 0);
    for seed in 0..24 {
        let plan = vec![
            at(200, Action::CutOff(2, true)),
            at(1_800, SNAPSHOT),
            at(2_300, past_grace(seed)),
            at(2_500, trim(1)),
            at(3_000, Action::CutOff(2, false)),
        ];
        let run = execute(seed, Bugs::default(), setup(plan));
        if trim_grace(seed).as_secs() >= 60 {
            correct(seed, &run);
            if count(&run, "trims.loglets_deleted") >= 1 {
                strays += slots_of(&run, 1);
            }
        } else if check_all(&run).iter().any(|v| v.checker == "reference") {
            believed += 1;
        }
    }
    assert!(strays >= 1, "no stale server wrote into a deleted loglet");
    assert!(believed >= 1, "a short grace did no harm");
}

#[test]
fn a_server_that_restarts_after_a_trim_starts_from_the_snapshot() {
    for seed in 0..SEEDS {
        let plan = vec![
            at(1_800, SNAPSHOT),
            at(TRIM_AT - 1_000, past_grace(seed)),
            at(TRIM_AT, trim(1)),
            at(TRIM_AT + 1_500, Action::Bounce(2)),
            at(TRIM_AT + 2_500, Action::Bounce(0)),
        ];
        let run = execute(seed, Bugs::default(), setup(plan));
        correct(seed, &run);
        assert_eq!(count(&run, "snapshots.startup_loads"), 2, "seed {seed}");
        assert_eq!(
            slots_of(&run, 1),
            0,
            "seed {seed}: loglet 1 was not deleted"
        );
        // Every server answered a read after the heal, the restarted ones from the snapshot.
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
fn a_crash_after_a_part_or_before_the_publish_leaves_a_snapshot_that_is_cleaned_up() {
    for point in [CrashPoint::AfterPart(0), CrashPoint::AfterComplete] {
        for seed in 0..SEEDS {
            let plan = vec![
                at(100, Action::Arm(0, point)),
                at(1_800, SNAPSHOT),
                at(4_000, Action::Admin(1, AdminCall::Snapshot)),
                at(TRIM_AT - 1_000, past_grace(seed)),
                at(TRIM_AT, trim(2)),
            ];
            let run = execute(seed, Bugs::default(), setup(plan));
            correct(seed, &run);
            assert_eq!(
                count(&run, "crash.mid_snapshot"),
                1,
                "{point:?} seed {seed}"
            );
            assert!(count(&run, "snapshots.done") >= 1, "{point:?} seed {seed}");
            // The object of the crashed attempt is gone; only the published one is left.
            assert_eq!(
                run.world.snapshots().object_ids().len(),
                1,
                "{point:?} seed {seed}"
            );
            assert_eq!(garbage_left(&run), 0, "{point:?} seed {seed}");
        }
    }
}

#[test]
fn a_crash_in_the_middle_of_a_trim_is_finished_by_the_next_trim() {
    for seed in 0..SEEDS {
        let plan = vec![
            at(1_500, SNAPSHOT),
            at(2_000, Action::Admin(1, AdminCall::Snapshot)),
            at(TRIM_AT - 1_000, past_grace(seed)),
            at(TRIM_AT - 1, Action::Arm(1, CrashPoint::AfterDeletes(1))),
            at(TRIM_AT, trim(1)),
            at(TRIM_AT + 5_000, trim(2)),
        ];
        let run = execute(seed, Bugs::default(), setup(plan));
        correct(seed, &run);
        assert_eq!(count(&run, "crash.mid_trim"), 1, "seed {seed}");
        assert_eq!(garbage_left(&run), 0, "seed {seed}");
        assert_eq!(slots_of(&run, 1), 0, "seed {seed}");
    }
}

#[test]
fn a_crash_while_a_server_loads_the_snapshot_is_survived() {
    for seed in 0..SEEDS {
        let plan = vec![
            at(1_800, SNAPSHOT),
            at(2_500, Action::Arm(2, CrashPoint::DuringLoad)),
            at(2_600, Action::Bounce(2)),
        ];
        let run = execute(seed, Bugs::default(), setup(plan));
        correct(seed, &run);
        assert_eq!(count(&run, "crash.mid_reload"), 1, "seed {seed}");
        assert!(count(&run, "snapshots.startup_loads") >= 1, "seed {seed}");
    }
}

#[test]
fn two_snapshot_requests_at_once_run_one_snapshot() {
    for seed in 0..SEEDS {
        // Every call to the snapshot store is slow, so the first snapshot is still running when
        // the second request arrives.
        let slow = LinkFaults {
            delay_ppm: 1_000_000,
            ..LinkFaults::default()
        };
        let plan = vec![
            at(0, Action::Faults(0, slow)),
            at(1_800, SNAPSHOT),
            at(1_801, SNAPSHOT),
        ];
        let run = execute(seed, Bugs::default(), setup(plan));
        correct(seed, &run);
        let snapshots: Vec<_> = run.history.iter().filter(|e| e.op == "snapshot").collect();
        assert_eq!(snapshots.len(), 2, "seed {seed}");
        let refused = snapshots
            .iter()
            .filter(|e| matches!(&e.outcome, Outcome::Failed(why) if why == "Unavailable"))
            .count();
        assert_eq!(refused, 1, "seed {seed}: {snapshots:#?}");
    }
}

#[test]
fn snapshots_survive_a_faulty_link_to_the_snapshot_store() {
    let rough = LinkFaults {
        delay_ppm: 500_000,
        error_ppm: 100_000,
        indeterminate_ppm: 100_000,
        // The stores a server calls seldom are likelier to lose or stall a call.
        lost_answer_ppm: 500,
        stall_ppm: 100,
    };
    let (mut faults, mut done) = (0, 0);
    for seed in 0..SEEDS {
        let mut plan: Vec<Timed> = (0..3)
            .map(|s| at(1_000, Action::Faults(s, rough)))
            .collect();
        plan.extend([
            at(1_500, SNAPSHOT),
            at(2_500, Action::Admin(1, AdminCall::Snapshot)),
            at(3_500, Action::Admin(2, AdminCall::Snapshot)),
        ]);
        plan.extend((0..3).map(|s| at(6_000, Action::Faults(s, LinkFaults::default()))));
        let run = execute(seed, Bugs::default(), setup(plan));
        correct(seed, &run);
        faults += [
            "snapshots.delay",
            "snapshots.error",
            "snapshots.indeterminate",
        ]
        .iter()
        .map(|name| count(&run, name))
        .sum::<u64>();
        done += count(&run, "snapshots.done");
    }
    assert!(faults >= 10, "{faults} faults on the snapshot link");
    assert!(done >= 1, "no snapshot succeeded");
}

#[test]
fn a_snapshot_store_out_of_reach_fails_the_snapshot_and_a_later_one_succeeds() {
    let mut cut = 0;
    for seed in 0..SEEDS {
        let plan = vec![
            at(1_000, Action::CutOffSnapshots(0, true)),
            at(1_500, SNAPSHOT),
            at(36_000, Action::CutOffSnapshots(0, false)),
            at(40_000, Action::Admin(1, AdminCall::Snapshot)),
        ];
        let run = execute(seed, Bugs::default(), setup(plan));
        correct(seed, &run);
        assert!(count(&run, "snapshots.failed") >= 1, "seed {seed}");
        assert!(count(&run, "snapshots.done") >= 1, "seed {seed}");
        cut += count(&run, "snapshots.partitioned");
    }
    assert!(cut >= SEEDS, "{cut} calls met the cut");
}
