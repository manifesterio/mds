//! The broker as a sans-IO state machine: inputs in, decisions out, no I/O and no clock. Not built yet.
#![forbid(unsafe_code)]
#![allow(
    clippy::must_use_candidate,
    clippy::doc_markdown,
    clippy::needless_pass_by_value,
    unused_variables
)]

pub mod advertised;
pub mod batch;
pub mod broker_configs;
pub mod cluster;
pub mod configs;
pub mod fetch;
pub mod group;
pub mod ids;
pub mod lanes;
pub mod producer;
pub mod retention;
pub mod topic;
