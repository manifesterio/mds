//! The broker process side: serves the Kafka protocol to clients and keeps its state in pulicat,
//! reached over gRPC.
//!
//! Each module uses only those below it: `lifecycle` runs the process, `listener` reads the
//! connections, `dispatch` picks the handler, `handlers` answer, `jobs` delete in the background
//! what nothing reads any more, `compaction` rewrites the level-0 files into lane files and index
//! objects, `groups` holds the groups this broker owns, `state` is what they share, `writer`
//! gathers produced batches into files, keeps them in `segments` and commits them, `topics` keeps
//! the topics produce requests name, `reader` finds the stored bytes of an offset with `segments`,
//! the level-0 files kept in memory, `ranges`, the parts of lane files and index objects kept in
//! memory, and `watermarks`, the ends of the logs, and `gate` is the room the requests a broker
//! holds may take.
//!
//! The library installs no `tracing` subscriber; the host process does.
#![forbid(unsafe_code)]
#![allow(
    clippy::must_use_candidate,
    clippy::doc_markdown,
    clippy::unused_async,
    unused_variables
)]

pub mod compaction;
pub mod config;
pub mod dispatch;
pub mod env;
pub mod gate;
pub mod groups;
pub mod handlers;
pub mod jobs;
pub mod lifecycle;
pub mod listener;
pub mod ranges;
pub mod reader;
pub mod segments;
pub mod state;
pub mod topics;
pub mod watermarks;
pub mod writer;
