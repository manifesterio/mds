//! Whole-cluster simulation: real brokers (`mds-kafka-broker-server`) and real pulicat servers
//! (`pulicat-server`) inside a `turmoil` simulation, over the in-memory stores and the simulated
//! TCP of `pulicat-server-sim`. The network, the clock and every random choice come from one
//! seed, so a run can be replayed exactly.
#![forbid(unsafe_code)]
#![allow(clippy::must_use_candidate, clippy::missing_errors_doc)]

pub mod checks;
pub mod coverage;
pub mod history;
pub mod rng;
pub mod table;
pub mod world;

pub use checks::{
    catalog_consistent, check_all, dead_brokers_are_left_out, deleted_topics_stay_deleted,
    metadata_answers_the_clients_zone, no_unknown_server_errors, one_create_wins,
    one_unfenced_run_per_node, partitions_only_grow, producer_ids_are_unique,
    topic_numbers_never_reused,
};
pub use history::{
    Answer, Commit, Event, History, MembershipChange, Op, PartitionAnswer, RunRecord, TopicAnswer,
    TopicRecord, Violation, Write,
};
pub use world::{Action, Bugs, Ending, Layout, Run, Scripted, Timed, World};

/// The run of the scenario `seed` draws, with `bugs` planted.
pub fn run_seed(seed: u64, bugs: Bugs) -> Result<Run, String> {
    let scenario = world::plan::scenario(seed);
    let world = World::new(seed, scenario.layout, bugs);
    world.run(&scenario.script, &scenario.plan, scenario.run_ms)
}
