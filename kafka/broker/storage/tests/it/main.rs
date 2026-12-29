// A test binary has no public API: its helpers need no `# Panics` or `#[must_use]`.
#![allow(clippy::missing_panics_doc, clippy::must_use_candidate)]

pub mod catalog;
pub mod commits;
pub mod common;
pub mod declared;
pub mod files;
pub mod garbage;
pub mod groups;
pub mod kv;
pub mod log;
pub mod owners;
pub mod producer_ids;
pub mod rebuild;
pub mod recent;
pub mod registry;
pub mod values;
