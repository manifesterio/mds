//! The model without a planted bug breaks no invariant, and a seed fixes the whole run.

use mds_kafka_sim::{Event, ModelConfig, run};

use crate::seed_count;

#[test]
fn no_bug_no_violation() {
    let config = ModelConfig::default();
    for seed in 0..seed_count() {
        let outcome = run(seed, &config);
        assert!(
            outcome.violations.is_empty(),
            "seed {seed}: {:?}",
            outcome.violations
        );
    }
}

#[test]
fn the_same_seed_gives_the_same_history() {
    let config = ModelConfig::default();
    for seed in 0..20 {
        let a = run(seed, &config);
        let b = run(seed, &config);
        assert_eq!(a.history, b.history, "seed {seed}");
        assert_eq!(a.state, b.state, "seed {seed}");
    }
}

#[test]
fn a_clean_sweep_exercises_every_kind_of_event() {
    let config = ModelConfig::default();
    let mut counts = [0usize; 6];
    for seed in 0..50 {
        for event in run(seed, &config).history.events {
            let slot = match event {
                Event::Acked { .. } => 0,
                Event::Fetched { .. } => 1,
                Event::Committed { .. } => 2,
                Event::Fenced { .. } => 3,
                Event::ObjectDeleted { .. } => 4,
                Event::HighWatermark { .. } => 5,
            };
            counts[slot] += 1;
        }
    }
    assert!(
        counts.iter().all(|&c| c > 0),
        "events seen (acked, fetched, committed, fenced, deleted, hw): {counts:?}"
    );
}
