// A test binary has no public API: its helpers need no `# Panics`, `# Errors` or `#[must_use]`.
#![allow(
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::must_use_candidate
)]

pub mod api_versions;
pub mod brokers;
pub mod common;
pub mod compaction;
pub mod declared;
pub mod fetch;
pub mod gate;
pub mod groups;
pub mod jobs;
pub mod lifecycle;
pub mod list_offsets;
pub mod listener;
pub mod produce;
pub mod ranges;
pub mod topics;
