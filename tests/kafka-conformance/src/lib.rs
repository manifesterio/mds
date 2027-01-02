//! A conformance suite for the Kafka protocol: cases that call a broker over TCP and compare its
//! answers with what Apache Kafka 3.9.1 answers. The cases live in `tests/it`.

pub mod allow;
pub mod case;
pub mod client;
pub mod names;
pub mod target;

pub use case::{Case, Ctx, Failure};
pub use client::{Client, ClientError};
pub use names::Names;
pub use target::{Target, TargetKind, TlsEndpoint};

#[doc(hidden)]
pub use futures::FutureExt;
