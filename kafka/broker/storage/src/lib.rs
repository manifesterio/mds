//! The broker's tables in pulicat: the topic catalog, the broker registry, the commits of files
//! and the owners of producers, over the `Kv` service, and the layout of the files brokers write
//! to S3. Every key, value and file format lives here.
#![forbid(unsafe_code)]
#![allow(
    clippy::must_use_candidate,
    clippy::missing_errors_doc,
    dead_code,
    unused_variables
)]

pub mod catalog;
pub mod commits;
pub mod files;
pub mod groups;
pub mod keys;
pub mod kv;
pub mod log;
pub mod owners;
pub mod producer_ids;
pub mod rebuild;
pub mod recent;
pub mod registry;
pub mod values;
