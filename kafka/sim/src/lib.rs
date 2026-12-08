//! A deterministic reference model of the segment commit path: a fake object store, a model of
//! pulicat's `Submit`, several brokers, fault points, and checkers that see only observed facts.
#![forbid(unsafe_code)]
#![allow(clippy::must_use_candidate, clippy::missing_errors_doc)]

mod broker;
mod client;
mod config;
mod facts;
mod invariants;
mod jobs;
mod model;
mod rng;
mod s3;
mod store;

pub use config::{FaultRates, ModelConfig, PlantedBug};
pub use facts::{
    EntryFact, Event, History, LogEntryView, ObjectKey, Outcome, ProducerSeq, StateView, Violation,
};
pub use invariants::{
    ACKED_RECORDS_FETCHABLE, FENCED_COMMITS_ABORT, HIGH_WATERMARK_MONOTONIC, Invariant,
    NO_DANGLING_ENTRY, NO_DUPLICATE_BATCH, OFFSETS_DENSE, all_invariants,
};
pub use model::run;
