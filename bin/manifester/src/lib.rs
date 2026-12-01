//! One process that runs the Kafka controller, a Kafka broker, or both, chosen by [`Roles`].
//!
//! With the controller role the process also runs pulicat: the controller reaches it only over
//! in-process gRPC channels. A broker always reaches the controller over a gRPC channel on TCP,
//! also when both roles run in this process. [`start`] brings the chosen roles up from a
//! [`Config`] and returns a [`Running`].
//!
//! The library installs no `tracing` subscriber; the binary does.
#![forbid(unsafe_code)]
#![allow(clippy::missing_errors_doc, clippy::must_use_candidate)]

pub mod config;
pub mod roles;
mod run;

pub use config::{BrokerConfig, Config, ConfigError, ControllerConfig};
pub use roles::{Roles, RolesError};
pub use run::{BoxError, Running, start};
