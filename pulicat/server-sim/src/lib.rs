//! Whole-server simulation: real pulicat servers and clients, talking real gRPC, inside a
//! `turmoil` simulation. The stores are the in-memory ones of `pulicat-sim`, injected through
//! `serve_with`; the network, the clock and every random choice come from one seed, so a run can
//! be replayed exactly.
#![forbid(unsafe_code)]
#![allow(
    clippy::must_use_candidate,
    clippy::missing_errors_doc,
    clippy::doc_markdown
)]

pub mod harness;
pub mod net;
pub mod stores;

pub use harness::{Client, Cond, Event, Harness, Outcome, Signal, World};
pub use stores::{SimSnapshotStore, SimStore};
