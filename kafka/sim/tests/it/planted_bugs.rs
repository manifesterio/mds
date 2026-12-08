//! Each planted bug must be caught by the invariant that guards the rule it breaks.

use mds_kafka_sim::{
    ACKED_RECORDS_FETCHABLE, FENCED_COMMITS_ABORT, HIGH_WATERMARK_MONOTONIC, ModelConfig,
    NO_DANGLING_ENTRY, NO_DUPLICATE_BATCH, OFFSETS_DENSE, PlantedBug, run,
};

const SEEDS: u64 = 200;

#[track_caller]
fn assert_caught(bug: PlantedBug, invariant: &str) {
    let config = ModelConfig {
        bug: Some(bug),
        ..ModelConfig::default()
    };
    let mut seen = std::collections::BTreeSet::new();
    for seed in 0..SEEDS {
        let outcome = run(seed, &config);
        if outcome.violations.iter().any(|v| v.invariant == invariant) {
            println!("{bug:?} caught by '{invariant}' at seed {seed}");
            return;
        }
        seen.extend(outcome.violations.iter().map(|v| v.invariant));
    }
    panic!("{bug:?}: expected a violation of '{invariant}' in {SEEDS} seeds, saw {seen:?}");
}

#[test]
fn reserving_before_the_upload_leaves_holes() {
    assert_caught(PlantedBug::ReserveBeforeUpload, OFFSETS_DENSE);
}

#[test]
fn skipping_the_producer_check_stores_a_batch_twice() {
    assert_caught(PlantedBug::SkipProducerCheck, NO_DUPLICATE_BATCH);
}

#[test]
fn acknowledging_before_the_submit_loses_records() {
    assert_caught(PlantedBug::AckBeforeSubmit, ACKED_RECORDS_FETCHABLE);
}

#[test]
fn deleting_before_the_fence_leaves_a_dangling_entry() {
    assert_caught(PlantedBug::DeleteBeforeFence, NO_DANGLING_ENTRY);
}

#[test]
fn putting_the_counter_lowers_the_high_watermark() {
    assert_caught(PlantedBug::PutCounter, HIGH_WATERMARK_MONOTONIC);
}

#[test]
fn skipping_the_fence_check_lets_a_fenced_run_commit() {
    assert_caught(PlantedBug::SkipFenceCheck, FENCED_COMMITS_ABORT);
}
