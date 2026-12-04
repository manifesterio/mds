//! The checks, grouped by what they exercise. Each check uses loglet ids no other check uses.
mod listing;
mod snapshots;
mod tables;
mod trim;
mod writes;

pub(crate) use listing::{
    large_entries_page_through, listing_keeps_to_its_loglet, listing_ordered_and_bounded,
    listing_pages_cover_everything_once, listing_stops_at_a_gap, reads_see_acknowledged_writes,
};
pub(crate) use snapshots::{
    deleted_snapshot_reads_none, deleting_a_missing_snapshot_is_fine, missing_snapshot_reads_none,
    snapshot_is_never_overwritten, snapshot_round_trips_by_ranges,
};
pub(crate) use tables::{
    lost_answer_indeterminate, missing_storage_unavailable, virtual_tables_isolated,
};
pub(crate) use trim::{
    trim_crosses_batches, trim_deletes_exactly_the_range, trim_is_idempotent,
    trim_leaves_other_virtual_tables, trim_range_with_missing_keys_succeeds,
    trim_refuses_bad_ranges, trim_removes_keys_from_reads,
};
pub(crate) use writes::{
    chain_key_works, create_once, create_race_one_winner, replace_on_matching_version,
    replace_race_one_winner, replace_refuses_wrong_version, slot_replace_refused,
    value_sizes_round_trip,
};

use crate::kit::{payload, slot, value};
use crate::page::Want;
use pulicat_core::StoreValue;

/// The slot items of `loglet` at `positions`, holding their usual payloads.
fn wants(loglet: u64, positions: impl IntoIterator<Item = u64>) -> Result<Vec<Want>, String> {
    positions
        .into_iter()
        .map(|pos| {
            Ok(Want {
                key: slot(loglet, pos),
                value: value(&payload(loglet, pos))?,
            })
        })
        .collect()
}

/// The usual payload of one slot.
fn payload_value(loglet: u64, pos: u64) -> Result<StoreValue, String> {
    value(&payload(loglet, pos))
}
