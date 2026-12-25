//! The settings and state names of a consumer group.

pub mod join;
pub mod liveness;
pub mod loading;
pub mod offsets;
pub mod rebalance;
pub mod retention;
pub mod static_members;
pub mod sync;
pub mod walkthrough;
pub mod writes;
use mds_kafka_broker_core::group::{Config, State};

#[test]
fn the_defaults_are_kafkas() {
    let config = Config::default();
    assert_eq!(
        (config.min_session_ms, config.max_session_ms),
        (6_000, 1_800_000)
    );
    assert_eq!(config.initial_rebalance_delay_ms, 3_000);
    assert_eq!(config.max_size, 2_147_483_647);
    assert_eq!(config.offset_metadata_max_chars, 4_096);
    assert_eq!(config.write_timeout_ms, 5_000);
    assert_eq!(config.offsets_retention_ms, 604_800_000);
}

#[test]
fn states_have_kafkas_names() {
    let states = [
        (State::Empty, "Empty"),
        (State::PreparingRebalance, "PreparingRebalance"),
        (State::CompletingRebalance, "CompletingRebalance"),
        (State::Stable, "Stable"),
        (State::Dead, "Dead"),
    ];
    for (state, name) in states {
        assert_eq!(state.name(), name);
    }
}
