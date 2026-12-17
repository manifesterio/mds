//! The gRPC server: a driver around one sans-IO `Replica`. It decodes requests, feeds them to
//! the replica, runs the store calls the replica asks for, and encodes the answers. It makes no
//! protocol decisions of its own.
//!
//! This is a library: [`run::serve`] serves on whatever connections the caller supplies, so a
//! process can embed the server and talk to it over an in-process channel
//! (`pulicat_proto::in_process`), or bind TCP listeners with [`run::Connections::bind`].
//!
//! Logs are `tracing` events, all inside a `pulicat` span with a `virtual_table` field. The
//! library installs no subscriber; the host process does.
#![forbid(unsafe_code)]
#![allow(
    clippy::must_use_candidate,
    clippy::missing_errors_doc,
    clippy::doc_markdown
)]

pub mod admin;
pub mod config;
pub mod convert;
pub mod driver;
pub mod env;
pub mod run;
pub mod service;
pub mod snapshots;
pub mod stores;
pub mod telemetry;

/// The error type of the start-up calls.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The most `Kv` requests the server has in progress across all its connections. A request over
/// it is refused at once with `RESOURCE_EXHAUSTED`. It stays below the core's queue of
/// transactions: a deeper queue only holds requests whose callers time out before their turn, and
/// the server then spends its work on answers nobody waits for.
pub const MAX_REQUESTS_IN_PROGRESS: usize = 1024;
const _: () = assert!(MAX_REQUESTS_IN_PROGRESS < pulicat_core::MAX_QUEUED_TXNS);

/// The generated protobuf and gRPC types, from `pulicat-proto`.
pub use pulicat_proto::v1 as pb;
