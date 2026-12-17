//! The broker's tables in pulicat: the topic catalog and the broker registry, over the `Kv`
//! service. Every key and value format lives here.
#![forbid(unsafe_code)]
#![allow(
    clippy::must_use_candidate,
    clippy::missing_errors_doc,
    dead_code,
    unused_variables
)]

pub mod catalog;
pub mod keys;
pub mod kv;
pub mod registry;
pub mod values;
