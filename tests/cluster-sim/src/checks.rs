//! One checker per invariant. Each reads a [`History`] and returns the violations it finds.
//!
//! The checkers read the commits of the `cluster` table in their real order, the objects S3
//! held at the end, what the clients were answered, and what the runs did; of a broker's memory
//! only the bytes of requests it held. A call with no answer, or one answered
//! `REQUEST_TIMED_OUT`, may or may not have been applied, so nothing is concluded from it. When a
//! read happened is known only to lie between the start and the end of its call; which entries
//! of the log it may have seen follows from when each entry was sent and first seen (see
//! [`Timeline::window`]).
mod catalog;
pub mod compaction;
mod fetched;
mod group_answers;
mod group_fence;
mod group_offsets;
mod groups;
mod load;
mod producer_ids;
mod registry;
mod removal;
mod routing;
mod stored;

pub use catalog::{
    catalog_consistent, deleted_topics_stay_deleted, no_unknown_server_errors, one_create_wins,
    partitions_only_grow, topic_numbers_never_reused,
};
pub(crate) use fetched::paths as fetch_paths;
pub use fetched::{
    COMMIT_TO_FETCH_MS, READ_ALL_BY_MS, STORAGE_ERROR_LOOKBACK_MS, WAIT_SLACK_MS,
    acknowledged_records_are_fetched, fetched_batches_are_the_stored_ones,
    fetches_stay_below_the_high_watermark, held_fetch_bytes_stay_within_the_limit,
    latest_offsets_cover_answered_produces, latest_offsets_never_fall,
    out_of_range_answers_are_true, records_are_fetched_soon_after_their_commit,
    storage_errors_come_from_failed_reads, waiting_fetches_answer_in_time,
};
pub use group_answers::{
    assignments_are_the_stored_ones, commits_land_only_where_allowed,
    join_phases_end_as_timers_say, leaders_sync_after_the_heal, one_leader_per_generation,
    one_member_set_per_generation, parked_requests_are_answered, replaced_static_ids_are_fenced,
    sessions_are_kept, silent_members_are_not_stored,
};
pub use group_fence::{
    aborts_at_the_fence_are_justified, groups_are_written_only_when_asked,
    replaced_owners_write_no_offsets, replaced_owners_write_no_records,
};
pub use group_offsets::{
    empty_groups_without_offsets_are_deleted, groups_commit_only_what_they_read,
    offset_fetches_show_stored_offsets, retention_keeps_what_the_rules_keep,
};
pub use groups::{
    GROUP_SETTLE_MS, deleted_groups_leave_nothing, empty_groups_have_no_members,
    generations_never_fall, old_generations_leave_no_member_keys,
    stored_leaders_and_instances_are_sound, stored_members_are_the_leaders_sync,
};
pub use load::{SETTLE_MS, held_bytes_stay_within_the_limit, produces_are_answered_after_the_heal};
pub use producer_ids::producer_ids_are_unique;
pub use registry::one_unfenced_run_per_node;
pub use removal::{
    FAULTY_SUBMIT_WAITS_MS, OLD_BOUNDS_MS, SUBMIT_WAITS_MS, deleted_records_stay_deleted,
    jobs_wait_for_open_gates, log_starts_move_only_as_allowed, no_object_is_leaked,
    objects_are_deleted_only_when_dead, topic_deletes_complete,
};
pub(crate) use removal::{deleting, done_by, ended_ms, starts_listed_after_a_delete};
pub use routing::{
    dead_brokers_are_left_out, dead_checked_calls, metadata_answers_the_clients_zone, settled_calls,
};
pub(crate) use stored::{Judged, out_of_order_answers, stored_producer_batches, storing_runs};
pub use stored::{
    acknowledged_batches_are_stored, deleted_topics_take_no_batches, fenced_runs_commit_nothing,
    files_commit_once, high_watermarks_never_fall, no_batch_is_stored_twice, offsets_are_dense,
    out_of_order_refusals_are_true, producers_find_their_batches_in_order,
    records_point_at_stored_bytes,
};

use crate::history::{Answer, Event, History};
use mds_kafka_protocol::ErrorCode;
use std::fmt::Write as _;

/// The most violations one checker reports of one kind: a run that breaks one thing breaks it
/// again and again.
const MOST: usize = 5;

/// A checker: every violation it finds in a history.
pub type Checker = fn(&History) -> Vec<crate::history::Violation>;

/// Every checker that has a body, by name.
pub const ALL: [(&str, Checker); 62] = [
    ("catalog_consistent", catalog_consistent),
    ("topic_numbers_never_reused", topic_numbers_never_reused),
    ("one_create_wins", one_create_wins),
    ("partitions_only_grow", partitions_only_grow),
    ("deleted_topics_stay_deleted", deleted_topics_stay_deleted),
    ("one_unfenced_run_per_node", one_unfenced_run_per_node),
    (
        "metadata_answers_the_clients_zone",
        metadata_answers_the_clients_zone,
    ),
    ("dead_brokers_are_left_out", dead_brokers_are_left_out),
    ("no_unknown_server_errors", no_unknown_server_errors),
    ("producer_ids_are_unique", producer_ids_are_unique),
    ("offsets_are_dense", offsets_are_dense),
    ("no_batch_is_stored_twice", no_batch_is_stored_twice),
    (
        "acknowledged_batches_are_stored",
        acknowledged_batches_are_stored,
    ),
    (
        "records_point_at_stored_bytes",
        records_point_at_stored_bytes,
    ),
    ("high_watermarks_never_fall", high_watermarks_never_fall),
    ("files_commit_once", files_commit_once),
    ("fenced_runs_commit_nothing", fenced_runs_commit_nothing),
    (
        "deleted_topics_take_no_batches",
        deleted_topics_take_no_batches,
    ),
    (
        "producers_find_their_batches_in_order",
        producers_find_their_batches_in_order,
    ),
    (
        "out_of_order_refusals_are_true",
        out_of_order_refusals_are_true,
    ),
    (
        "held_bytes_stay_within_the_limit",
        held_bytes_stay_within_the_limit,
    ),
    (
        "produces_are_answered_after_the_heal",
        produces_are_answered_after_the_heal,
    ),
    (
        "acknowledged_records_are_fetched",
        acknowledged_records_are_fetched,
    ),
    (
        "fetched_batches_are_the_stored_ones",
        fetched_batches_are_the_stored_ones,
    ),
    (
        "fetches_stay_below_the_high_watermark",
        fetches_stay_below_the_high_watermark,
    ),
    (
        "storage_errors_come_from_failed_reads",
        storage_errors_come_from_failed_reads,
    ),
    ("latest_offsets_never_fall", latest_offsets_never_fall),
    (
        "latest_offsets_cover_answered_produces",
        latest_offsets_cover_answered_produces,
    ),
    (
        "waiting_fetches_answer_in_time",
        waiting_fetches_answer_in_time,
    ),
    (
        "records_are_fetched_soon_after_their_commit",
        records_are_fetched_soon_after_their_commit,
    ),
    (
        "held_fetch_bytes_stay_within_the_limit",
        held_fetch_bytes_stay_within_the_limit,
    ),
    (
        "out_of_range_answers_are_true",
        out_of_range_answers_are_true,
    ),
    ("generations_never_fall", generations_never_fall),
    (
        "stored_members_are_the_leaders_sync",
        stored_members_are_the_leaders_sync,
    ),
    ("empty_groups_have_no_members", empty_groups_have_no_members),
    (
        "stored_leaders_and_instances_are_sound",
        stored_leaders_and_instances_are_sound,
    ),
    (
        "old_generations_leave_no_member_keys",
        old_generations_leave_no_member_keys,
    ),
    ("deleted_groups_leave_nothing", deleted_groups_leave_nothing),
    (
        "replaced_owners_write_no_records",
        replaced_owners_write_no_records,
    ),
    (
        "replaced_owners_write_no_offsets",
        replaced_owners_write_no_offsets,
    ),
    (
        "aborts_at_the_fence_are_justified",
        aborts_at_the_fence_are_justified,
    ),
    (
        "groups_are_written_only_when_asked",
        groups_are_written_only_when_asked,
    ),
    (
        "commits_land_only_where_allowed",
        commits_land_only_where_allowed,
    ),
    (
        "replaced_static_ids_are_fenced",
        replaced_static_ids_are_fenced,
    ),
    ("one_leader_per_generation", one_leader_per_generation),
    (
        "assignments_are_the_stored_ones",
        assignments_are_the_stored_ones,
    ),
    (
        "one_member_set_per_generation",
        one_member_set_per_generation,
    ),
    ("sessions_are_kept", sessions_are_kept),
    (
        "silent_members_are_not_stored",
        silent_members_are_not_stored,
    ),
    ("parked_requests_are_answered", parked_requests_are_answered),
    (
        "join_phases_end_as_timers_say",
        join_phases_end_as_timers_say,
    ),
    ("leaders_sync_after_the_heal", leaders_sync_after_the_heal),
    (
        "retention_keeps_what_the_rules_keep",
        retention_keeps_what_the_rules_keep,
    ),
    (
        "empty_groups_without_offsets_are_deleted",
        empty_groups_without_offsets_are_deleted,
    ),
    (
        "offset_fetches_show_stored_offsets",
        offset_fetches_show_stored_offsets,
    ),
    (
        "groups_commit_only_what_they_read",
        groups_commit_only_what_they_read,
    ),
    (
        "objects_are_deleted_only_when_dead",
        objects_are_deleted_only_when_dead,
    ),
    ("no_object_is_leaked", no_object_is_leaked),
    (
        "log_starts_move_only_as_allowed",
        log_starts_move_only_as_allowed,
    ),
    ("deleted_records_stay_deleted", deleted_records_stay_deleted),
    ("topic_deletes_complete", topic_deletes_complete),
    ("jobs_wait_for_open_gates", jobs_wait_for_open_gates),
];

/// Every violation every checker finds.
pub fn check_all(history: &History) -> Vec<crate::history::Violation> {
    ALL.iter().flat_map(|(_, check)| check(history)).collect()
}

fn code(error: ErrorCode) -> i16 {
    error.into()
}

/// The error code and topic id of a topic call's answer.
fn topic_answer(event: &Event) -> Option<(i16, [u8; 16])> {
    match event.answer {
        Answer::Topic {
            error_code,
            topic_id,
        } => Some((error_code, topic_id)),
        _ => None,
    }
}

/// A short name for a topic id in a message.
fn short(id: &[u8; 16]) -> String {
    id.iter().take(4).fold(String::new(), |mut text, b| {
        let _ = write!(text, "{b:02x}");
        text
    })
}
