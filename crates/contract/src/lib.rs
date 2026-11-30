//! The store contract: one set of checks that every `CasStore` backend must pass.
//!
//! The checks cover conditional creates and replaces (including races between concurrent
//! callers), reads that see acknowledged writes, ordered and group-scoped listings with short
//! pages, large and empty values, the chain key, isolation between virtual tables, and the
//! errors a missing table or a lost answer must produce. They use only the keys the core really
//! writes: slot keys and the chain key.
//!
//! A backend runs the contract by building a [`Stores`], one store per role, and calling
//! [`check_store_contract`]. The crate needs no async runtime: it only awaits the store's own
//! futures, so any executor can drive it.
#![forbid(unsafe_code)]

mod checks;
mod join;
mod kit;
mod page;

use kit::Ctx;
use pulicat_core::CasStore;
use std::fmt;

/// The stores one contract run needs, all built by the backend under test.
#[derive(Debug)]
pub struct Stores<S> {
    /// Over empty storage. Every check runs here, each on keys no other check uses.
    pub main: S,
    /// Over the same storage as `main`, for another virtual table.
    pub neighbour: S,
    /// Over storage that does not exist, such as a missing table or bucket.
    pub missing: S,
    /// Over the same storage as `main`, but no answer arrives in time.
    pub impatient: S,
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
    let cx = Ctx::new(stores);
    let mut found = Vec::new();
    run_checks!(
        &cx,
        found,
        create_once,
        create_race_one_winner,
        replace_on_matching_version,
        replace_refuses_wrong_version,
        replace_race_one_winner,
        value_sizes_round_trip,
        chain_key_works,
        reads_see_acknowledged_writes,
        listing_ordered_and_bounded,
        listing_pages_cover_everything_once,
        listing_keeps_to_its_loglet,
        virtual_tables_isolated,
        missing_storage_unavailable,
        lost_answer_indeterminate,
    );
    if found.is_empty() {
        Ok(cx.observed())
    } else {
        Err(found)
    }
}
