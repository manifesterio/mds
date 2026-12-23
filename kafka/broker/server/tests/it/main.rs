// A test binary has no public API: its helpers need no `# Panics`, `# Errors` or `#[must_use]`.
#![allow(
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::must_use_candidate
)]

pub mod api_versions;
pub mod brokers;
pub mod common;
pub mod configs;
pub mod declared;
pub mod fetch;
pub mod gate;
pub mod groups;
pub mod lifecycle;
pub mod list_offsets;
pub mod listener;
pub mod offsets;
pub mod produce;
pub mod producer_ids;
pub mod retention;
pub mod topics;
pub mod writer;
