//! Backend adapters: implementations of the core `CasStore` trait over real storage services.
//!
//! Logs are `tracing` events. The library installs no subscriber; the host process does.
#![forbid(unsafe_code)]
#![allow(
    clippy::must_use_candidate,
    clippy::missing_errors_doc,
    clippy::doc_markdown
)]

mod address;
mod config;
mod date;
mod dynamo;
pub mod errors;
mod exec;
mod not_built;
mod postgres;
mod s3;
mod snapshot;
mod trim;
mod version;

pub use address::{ItemAddress, KeyShapeError};
pub use aws_sdk_dynamodb::Client as DynamoClient;
pub use config::{DynamoEndpoint, StaticCredentials, connect};
pub use dynamo::{DynamoStore, Item, ItemError, TableNameTooShort, create_table};
pub use exec::execute;
pub use not_built::not_built;
pub use postgres::{
    PostgresClient, PostgresConfigError, PostgresEndpoint, PostgresSetupError, PostgresStore,
    PostgresTls, TableNameTooLong, connect_postgres, create_postgres_tables, pg_config,
};
pub use s3::{
    PrefixUnusable, S3Client, S3ConfigError, S3Endpoint, S3SnapshotStore, S3Store, connect_s3,
    connect_s3_through,
};
pub use snapshot::LocalSnapshotStore;
