//! Backend adapters: implementations of the core `CasStore` trait over real storage services.
#![forbid(unsafe_code)]
#![allow(
    clippy::must_use_candidate,
    clippy::missing_errors_doc,
    clippy::doc_markdown
)]

mod address;
mod config;
mod contract;
mod dynamo;
pub mod errors;
mod exec;
mod postgres;
mod s3;

pub use address::{ItemAddress, KeyShapeError};
pub use aws_sdk_dynamodb::Client as DynamoClient;
pub use config::{DynamoEndpoint, StaticCredentials, connect};
pub use contract::{ContractViolation, check_store_contract};
pub use dynamo::{DynamoStore, Item, ItemError, create_table};
pub use exec::execute;
pub use postgres::PostgresStore;
pub use s3::S3Store;
