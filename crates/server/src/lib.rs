//! The gRPC server: a driver around one sans-IO `Replica`. It decodes requests, feeds them to
//! the replica, runs the store calls the replica asks for, and encodes the answers. It makes no
//! protocol decisions of its own.
#![forbid(unsafe_code)]
#![allow(
    clippy::must_use_candidate,
    clippy::missing_errors_doc,
    clippy::doc_markdown
)]

pub mod config;
pub mod convert;
pub mod decode;
pub mod driver;
pub mod pb;
pub mod run;
pub mod service;
