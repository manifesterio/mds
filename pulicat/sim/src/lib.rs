//! Pulicat simulation harness: a deterministic message bus, seeded randomness, an event log and
//! invariant checks (dev-only). Nothing here reads a clock, spawns a thread or touches the OS
//! beyond the optional `DST_SEED` environment variable.
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_types,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]
// Pedantic noise on trivial accessors / error docs; the types' docs carry the contract.
#![allow(clippy::must_use_candidate, clippy::missing_errors_doc)]

mod bus;
mod loglet_check;
mod replica_check;
mod rng;
mod snapshot_store;
mod store;
mod virtual_check;

pub use bus::*;
pub use loglet_check::*;
pub use replica_check::*;
pub use rng::*;
pub use snapshot_store::*;
pub use store::*;
pub use virtual_check::*;
