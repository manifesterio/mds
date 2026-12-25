//! One server, one client: writes, reads, a snapshot, a restart, and replay of whole runs.
use pulicat_server_sim::{Cond, Event, Harness, Outcome, Signal, World};

/// How many seeds the replay test runs: `SIM_SEEDS`, a few by default so the fast check stays
/// fast.
fn seeds() -> u64 {
    std::env::var("SIM_SEEDS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(4)
}

fn value(outcome: &Outcome) -> Option<&[u8]> {
    match outcome {
        Outcome::Value { value, .. } => value.as_deref(),
        other => panic!("expected a read, got {other:?}"),
    }
}

/// Writes, reads, snapshots, restarts the server and reads again.
fn run(seed: u64) -> World {
    let mut harness = Harness::new(seed);
    harness.server("server");
    let written = Signal::new();
    let restarted = Signal::new();
    let (before, after) = (written.clone(), restarted.clone());
    harness.client("client", "server", move |mut client| async move {
        client.put("k1", b"v1", Cond::None).await;
        client.put("k2", b"v2", Cond::NotExists).await;
        client.put("k2", b"again", Cond::NotExists).await;
        client.put("k3", b"early", Cond::Exists).await;
        let k3 = client.put("k3", b"v3", Cond::None).await;
        client.put("k2", b"v2b", Cond::Exists).await;
        for key in ["k1", "k2", "k3"] {
            client.get_linearizable(key).await;
        }
        if let Outcome::Committed { pos, .. } = k3 {
            client.get_at_least("k3", pos).await;
        }
        client.snapshot().await;
        before.set();
        after.wait().await;
        for key in ["k1", "k2", "k3"] {
            client.get_linearizable(key).await;
        }
        client.put("k4", b"v4", Cond::None).await;
        client.get_linearizable("k4").await;
    });
    while !written.is_set() {
        assert!(!harness.step().unwrap(), "the client ended early");
    }
    harness.bounce("server");
    restarted.set();
    harness.run().unwrap();
    harness.into_world()
}

fn reads(history: &[Event], key: &str) -> Vec<Option<Vec<u8>>> {
    history
        .iter()
        .filter(|e| e.op.starts_with("get") && e.keys == [key])
        .map(|e| value(&e.outcome).map(<[u8]>::to_vec))
        .collect()
}

#[test]
fn writes_reads_a_snapshot_and_a_restart() {
    let world = run(0);
    let history = world.history();
    let outcomes: Vec<_> = history
        .iter()
        .filter(|e| e.op == "put")
        .map(|e| matches!(e.outcome, Outcome::Committed { .. }))
        .collect();
    // k1, the first k2 and k3 commit; the second k2 (not-exists) and the early k3 (exists) abort;
    // the conditional replace of k2 commits; then k4 after the restart.
    assert_eq!(outcomes, [true, true, false, false, true, true, true]);

    let some = |v: &[u8]| Some(v.to_vec());
    // Before the restart: three linearizable reads and one at-least read. After: three more.
    assert_eq!(reads(&history, "k1"), [some(b"v1"), some(b"v1")]);
    assert_eq!(reads(&history, "k2"), [some(b"v2b"), some(b"v2b")]);
    assert_eq!(
        reads(&history, "k3"),
        [some(b"v3"), some(b"v3"), some(b"v3")]
    );
    assert_eq!(reads(&history, "k4"), [some(b"v4")]);

    let snapshot = history.iter().find(|e| e.op == "snapshot").unwrap();
    assert_eq!(snapshot.outcome, Outcome::Done);
    assert_eq!(world.snapshots().object_ids().len(), 1);
    assert!(history.iter().all(|e| e.end_ms >= e.start_ms));
}

#[test]
fn a_seed_replays_to_the_same_trace() {
    for seed in 0..seeds() {
        let (first, second) = (run(seed), run(seed));
        assert_eq!(first.history(), second.history(), "seed {seed}");
        assert_eq!(first.trace_hash(), second.trace_hash(), "seed {seed}");
    }
}
