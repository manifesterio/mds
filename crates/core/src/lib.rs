//! Pulicat core: the domain types, storage and state-machine traits, and the byte encoding of
//! log entries and chain records. It does no I/O and reads no clock.
//!
//! Every public type has private fields and a validating constructor, and decoding bytes goes
//! through the same checks, so an invalid value cannot be built from outside the crate.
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

#[macro_use]
mod macros;
mod bounded;
mod chain;
mod chain_store;
mod codec;
mod entry;
mod ids;
mod kv;
mod loglet;
mod replica;
mod sm;
mod snapshot;
mod store;
mod txn;
mod virtual_log;

pub use bounded::*;
pub use chain::*;
pub use chain_store::*;
pub use codec::*;
pub use entry::*;
pub use ids::*;
pub use kv::*;
pub use loglet::*;
pub use replica::*;
pub use sm::*;
pub use snapshot::*;
pub use store::*;
pub use txn::*;
pub use virtual_log::*;
