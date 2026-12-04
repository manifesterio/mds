//! The store contract: one set of checks that every `CasStore` backend must pass.
//!
//! The checks cover conditional creates (including races between concurrent callers), reads that
//! see acknowledged writes, listings that return the run of consecutive positions from the start
//! key (ordered, bounded, cut at the first gap, never leaving the loglet, with short pages), large and empty
//! values, the chain key, isolation between virtual tables, and the errors a missing table or a
//! lost answer must produce. They use only the keys the core really writes: slot keys and the
//! chain key.
//!
//! Log slots are write-once: the contract creates them with `put_if_absent`. The version-checked
//! replace, `put_if_version`, succeeds only on the chain key, of which a virtual table has one,
//! so each check that replaces it uses a virtual table of its own. A replace on a slot key is
//! refused as `Unavailable` and changes nothing.
//!
//! A backend runs the contract by building a [`Stores`], which opens a store for any virtual
//! table, and calling [`check_store_contract`]. The crate needs no async runtime: it only awaits the store's own
//! futures, so any executor can drive it.
#![forbid(unsafe_code)]

mod checks;
mod join;
mod kit;
mod page;

use kit::Ctx;
use pulicat_core::{CasStore, SnapshotLocation, SnapshotStore, TrimStore, VirtualTableId};
use std::fmt;

/// The stores one contract run needs, all built by the backend under test.
///
/// Checks that only create slots share virtual table `main`, each on loglets no other check uses.
/// Each check that replaces the chain key opens a virtual table of its own, so the storage must
/// hold any number of virtual tables, all empty when the run starts.
pub struct Stores<S> {
    /// A store for virtual table `vt` over the storage under test, which is empty when the run starts.
    pub open: Box<dyn Fn(&VirtualTableId) -> S>,
    /// A store for virtual table `vt` over the same storage, but no answer ever arrives in time.
    pub impatient: Box<dyn Fn(&VirtualTableId) -> S>,
    /// A store over storage that does not exist, such as a missing table or bucket.
    pub missing: S,
}

impl<S: fmt::Debug> fmt::Debug for Stores<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stores")
            .field("missing", &self.missing)
            .finish_non_exhaustive()
    }
}

/// What a run saw that the contract allows but does not require.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Observed {
    /// Listings that were not exhausted yet returned fewer items than their limit.
    pub short_pages: u32,
}

/// One way the store broke the contract.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContractViolation {
    /// The check that failed.
    pub check: &'static str,
    /// What was expected and what came back.
    pub what: String,
}

impl fmt::Display for ContractViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.check, self.what)
    }
}

/// Runs each named check in order and records the failure of any that fail. The reported name is
/// the function's own name.
macro_rules! run_checks {
    ($cx:expr, $found:expr, $($check:ident),+ $(,)?) => {
        $(
            if let Err(what) = checks::$check($cx).await {
                $found.push(ContractViolation { check: stringify!($check), what });
            }
        )+
    };
}

/// Runs every check against `stores` and returns every violation, not only the first.
///
/// A check stops at its own first failure; the other checks still run.
///
/// # Errors
/// Every violation found, in the order the checks ran.
pub async fn check_store_contract<S: CasStore>(
    stores: &Stores<S>,
) -> Result<Observed, Vec<ContractViolation>> {
    let mut found = Vec::new();
    let cx = match Ctx::new(stores) {
        Ok(cx) => cx,
        Err(what) => {
            found.push(ContractViolation {
                check: "open_main",
                what,
            });
            return Err(found);
        }
    };
    run_checks!(
        &cx,
        found,
        create_once,
        create_race_one_winner,
        replace_on_matching_version,
        replace_refuses_wrong_version,
        replace_race_one_winner,
        slot_replace_refused,
        value_sizes_round_trip,
        chain_key_works,
        reads_see_acknowledged_writes,
        listing_ordered_and_bounded,
        listing_pages_cover_everything_once,
        listing_keeps_to_its_loglet,
        listing_stops_at_a_gap,
        virtual_tables_isolated,
        missing_storage_unavailable,
        lost_answer_indeterminate,
        large_entries_page_through,
    );
    if found.is_empty() {
        Ok(cx.observed())
    } else {
        Err(found)
    }
}

/// Runs each named check against a store and a location and records the failure of any that
/// fail.
macro_rules! run_snapshot_checks {
    ($store:expr, $at:expr, $found:expr, $($check:ident),+ $(,)?) => {
        $(
            if let Err(what) = checks::$check($store, $at).await {
                $found.push(ContractViolation { check: stringify!($check), what });
            }
        )+
    };
}

/// Runs the trim checks against `stores`: deleting the keys of a loglet removes exactly the
/// named run and nothing else, and refuses a range that is not a run of one loglet's slots.
///
/// # Errors
/// Every violation found, in the order the checks ran.
pub async fn check_trim_contract<S: CasStore + TrimStore>(
    stores: &Stores<S>,
) -> Result<(), Vec<ContractViolation>> {
    let mut found = Vec::new();
    let cx = match Ctx::new(stores) {
        Ok(cx) => cx,
        Err(what) => {
            found.push(ContractViolation {
                check: "open_main",
                what,
            });
            return Err(found);
        }
    };
    run_checks!(
        &cx,
        found,
        trim_deletes_exactly_the_range,
        trim_is_idempotent,
        trim_range_with_missing_keys_succeeds,
        trim_removes_keys_from_reads,
        trim_crosses_batches,
        trim_refuses_bad_ranges,
        trim_leaves_other_virtual_tables,
    );
    if found.is_empty() { Ok(()) } else { Err(found) }
}

/// Runs the snapshot object checks against `store`, which writes under `at`. The snapshot ids
/// 1 to 5 must be unused there.
///
/// # Errors
/// Every violation found, in the order the checks ran.
pub async fn check_snapshot_store_contract<S: SnapshotStore>(
    store: &S,
    at: &SnapshotLocation,
) -> Result<(), Vec<ContractViolation>> {
    let mut found = Vec::new();
    run_snapshot_checks!(
        store,
        at,
        found,
        snapshot_round_trips_by_ranges,
        snapshot_is_never_overwritten,
        missing_snapshot_reads_none,
        deleted_snapshot_reads_none,
        deleting_a_missing_snapshot_is_fine,
    );
    if found.is_empty() { Ok(()) } else { Err(found) }
}
