//! One process that runs a Kafka broker, the pulicat servers, or both, chosen by [`Roles`].
//!
//! The pulicat role runs one pulicat server per virtual table, each on its own port. A broker
//! always reaches pulicat over gRPC on TCP, also when both roles run in this process. [`start`]
//! brings the chosen roles up from a [`Config`] and returns a [`Running`].
//!
//! The library installs no `tracing` subscriber; the binary does.
#![forbid(unsafe_code)]
#![allow(clippy::missing_errors_doc, clippy::must_use_candidate)]

pub mod config;
pub mod roles;
mod run;

pub use config::{BrokerRole, Config, ConfigError, TableConfig};
pub use roles::{Roles, RolesError};
pub use run::{BoxError, Running, bucket, start};
