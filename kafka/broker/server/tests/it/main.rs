// A test binary has no public API: its helpers need no `# Panics`, `# Errors` or `#[must_use]`.
#![allow(
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::must_use_candidate
)]

pub mod api_versions;
pub mod backpressure;
pub mod brokers;
pub mod collect;
pub mod common;
pub mod configs;
pub mod declared;
pub mod delete_records;
pub mod fetch;
pub mod gate;
pub mod groups;
pub mod jobs;
pub mod lifecycle;
pub mod list_offsets;
pub mod listener;
pub mod produce;
pub mod sweep;
pub mod topics;
pub mod trimmed;
pub mod watermarks;
