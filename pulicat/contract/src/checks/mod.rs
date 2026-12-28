//! The checks, grouped by what they exercise, and the three suites that run them. Each check uses
//! loglet ids no other check uses.
mod listing;
mod snapshots;
mod tables;
mod trim;
mod writes;

use listing::{
    large_entries_page_through, listing_keeps_to_its_loglet, listing_ordered_and_bounded,
    listing_pages_cover_everything_once, listing_stops_at_a_gap, reads_see_acknowledged_writes,
};
use snapshots::{
    deleted_snapshot_reads_none, deleting_a_missing_snapshot_is_fine, missing_snapshot_reads_none,
    snapshot_is_never_overwritten, snapshot_round_trips_by_ranges,
};
use tables::{
    answers_carry_the_store_time, lost_answer_indeterminate, missing_storage_unavailable,
    virtual_tables_isolated,
};
use trim::{
    trim_crosses_batches, trim_deletes_exactly_the_range, trim_is_idempotent,
    trim_leaves_other_virtual_tables, trim_range_with_missing_keys_succeeds,
    trim_refuses_bad_ranges, trim_removes_keys_from_reads,
};
use writes::{
    chain_key_works, create_once, create_race_one_winner, replace_on_matching_version,
    replace_race_one_winner, replace_refuses_wrong_version, slot_replace_refused,
    value_sizes_round_trip,
};

use crate::kit::{Ctx, payload, slot, value};
use crate::page::Want;
use crate::{ContractViolation, Observed, Stores};
use pulicat_core::{CasStore, SnapshotLocation, SnapshotStore, StoreValue, TrimStore};

/// Runs each listed check in order, with the arguments given, and records the failure of any
/// that fail. The reported name is the function's own name.
macro_rules! run {
    ($found:expr, $($check:ident($($arg:expr),*)),+ $(,)?) => {
        $(
            if let Err(what) = $check($($arg),*).await {
                $found.push(ContractViolation { check: stringify!($check), what });
            }
        )+
    };
}

/// The context of a run and its `main` store, or the violation that `main` is not a usable name.
fn open_main<S>(stores: &Stores<S>) -> Result<(Ctx<'_, S>, S), Vec<ContractViolation>> {
    Ctx::new(stores).map_err(|what| {
        vec![ContractViolation {
            check: "open_main",
            what,
        }]
    })
}

/// Runs every store check against `stores`, in order.
pub(crate) async fn store<S: CasStore>(
    stores: &Stores<S>,
) -> Result<Observed, Vec<ContractViolation>> {
    let (cx, main) = open_main(stores)?;
    let (cx, main) = (&cx, &main);
    let mut found = Vec::new();
    run!(
        found,
        create_once(main),
        create_race_one_winner(main),
        replace_on_matching_version(cx),
        replace_refuses_wrong_version(cx),
        replace_race_one_winner(cx),
        slot_replace_refused(main),
        value_sizes_round_trip(cx, main),
        chain_key_works(cx),
        reads_see_acknowledged_writes(cx, main),
        listing_ordered_and_bounded(cx, main),
        listing_pages_cover_everything_once(cx, main),
        listing_keeps_to_its_loglet(cx, main),
        listing_stops_at_a_gap(cx, main),
        virtual_tables_isolated(cx, main),
        answers_carry_the_store_time(cx),
        missing_storage_unavailable(&stores.missing),
        lost_answer_indeterminate(cx, main),
        large_entries_page_through(cx, main),
    );
    if found.is_empty() {
        Ok(cx.observed())
    } else {
        Err(found)
    }
}

/// Runs every trim check against `stores`, in order.
pub(crate) async fn trim<S: CasStore + TrimStore>(
    stores: &Stores<S>,
) -> Result<(), Vec<ContractViolation>> {
    // The trim checks use virtual tables of their own, but `main` is opened as in the store suite.
    let (cx, _main) = open_main(stores)?;
    let cx = &cx;
    let mut found = Vec::new();
    run!(
        found,
        trim_deletes_exactly_the_range(cx),
        trim_is_idempotent(cx),
        trim_range_with_missing_keys_succeeds(cx),
        trim_removes_keys_from_reads(cx),
        trim_crosses_batches(cx),
        trim_refuses_bad_ranges(cx),
        trim_leaves_other_virtual_tables(cx),
    );
    if found.is_empty() { Ok(()) } else { Err(found) }
}

/// Runs every snapshot object check against `store`, which writes under `at`, in order.
pub(crate) async fn snapshots<S: SnapshotStore>(
    store: &S,
    at: &SnapshotLocation,
) -> Result<(), Vec<ContractViolation>> {
    let mut found = Vec::new();
    run!(
        found,
        snapshot_round_trips_by_ranges(store, at),
        snapshot_is_never_overwritten(store, at),
        missing_snapshot_reads_none(store, at),
        deleted_snapshot_reads_none(store, at),
        deleting_a_missing_snapshot_is_fine(store, at),
    );
    if found.is_empty() { Ok(()) } else { Err(found) }
}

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
