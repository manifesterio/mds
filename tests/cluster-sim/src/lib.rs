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
    GROUP_SETTLE_MS, aborts_at_the_fence_are_justified, acknowledged_batches_are_stored,
    acknowledged_records_are_fetched, catalog_consistent, check_all, dead_brokers_are_left_out,
    deleted_topics_stay_deleted, deleted_topics_take_no_batches, fenced_runs_commit_nothing,
    fetched_batches_are_the_stored_ones, fetches_stay_below_the_high_watermark, files_commit_once,
    held_bytes_stay_within_the_limit, held_fetch_bytes_stay_within_the_limit,
    high_watermarks_never_fall, latest_offsets_cover_answered_produces, latest_offsets_never_fall,
    metadata_answers_the_clients_zone, no_batch_is_stored_twice, no_unknown_server_errors,
    offsets_are_dense, one_create_wins, one_unfenced_run_per_node, out_of_order_refusals_are_true,
    out_of_range_answers_are_true, partitions_only_grow, producer_ids_are_unique,
    producers_find_their_batches_in_order, produces_are_answered_after_the_heal,
    records_are_fetched_soon_after_their_commit, records_point_at_stored_bytes,
    storage_errors_come_from_failed_reads, topic_numbers_never_reused,
    waiting_fetches_answer_in_time,
};
pub use checks::{
    assignments_are_the_stored_ones, commits_land_only_where_allowed, deleted_groups_leave_nothing,
    empty_groups_have_no_members, empty_groups_without_offsets_are_deleted, generations_never_fall,
    groups_are_written_only_when_asked, groups_commit_only_what_they_read,
    join_phases_end_as_timers_say, leaders_sync_after_the_heal, offset_fetches_show_stored_offsets,
    old_generations_leave_no_member_keys, one_leader_per_generation, one_member_set_per_generation,
    parked_requests_are_answered, replaced_owners_write_no_offsets,
    replaced_owners_write_no_records, replaced_static_ids_are_fenced,
    retention_keeps_what_the_rules_keep, sessions_are_kept, silent_members_are_not_stored,
    stored_leaders_and_instances_are_sound, stored_members_are_the_leaders_sync,
};
pub use checks::{
    deleted_records_stay_deleted, jobs_wait_for_open_gates, log_starts_move_only_as_allowed,
    no_object_is_leaked, objects_are_deleted_only_when_dead, topic_deletes_complete,
};
pub use history::{
    AbortedSubmit, Answer, Commit, CommitOffset, DescribedGroup, Event, Fetch, Fetched,
    FetchedBatch, FetchedOffset, GateClosed, History, JobFault, JobTimes, Listed, MembershipChange,
    Moment, ObjectDelete, Op, PartitionAnswer, RunRecord, Sender, SentBatch, StoredBatch,
    StoredObject, TopicAnswer, TopicRecord, Violation, Write,
};
pub use world::{
    Action, Assignor, Bugs, Consumer, Ending, Layout, Membership, Planned, Producer, Run, Scripted,
    Stall, Timed, World,
};

/// The run of the scenario `seed` draws, with `bugs` planted.
pub fn run_seed(seed: u64, bugs: Bugs) -> Result<Run, String> {
    let scenario = world::plan::scenario(seed);
    let world = World::new(seed, scenario.layout, bugs);
    world.run(
        &scenario.script,
        &scenario.producers,
        &scenario.consumers,
        &scenario.plan,
        scenario.run_ms,
    )
}
