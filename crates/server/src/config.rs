//! Process configuration, read once at start from environment variables.
//!
//! | variable                    | meaning                                          | default          |
//! |-----------------------------|--------------------------------------------------|------------------|
//! | `PULICAT_LISTEN`            | address of the client service                    | `0.0.0.0:50051`  |
//! | `PULICAT_ADMIN_LISTEN`      | address of the admin service                     | `127.0.0.1:50052`|
//! | `PULICAT_VIRTUAL_TABLE`     | the virtual table this process serves            | required         |
//! | `PULICAT_META_TABLE`        | DynamoDB table holding the chain record          | required         |
//! | `PULICAT_LOGLET_TABLE`      | DynamoDB table of the first loglet, used only when the chain does not exist yet | required |
//! | `PULICAT_DYNAMO_ENDPOINT`   | endpoint override, for DynamoDB Local            | unset (AWS)      |
//! | `PULICAT_AWS_REGION`        | AWS region                                       | `us-east-1`      |
//! | `PULICAT_TICK_MILLIS`       | milliseconds between ticks                       | `50`             |
//! | `PULICAT_REQUEST_TIMEOUT_MILLIS` | longest one DynamoDB request may take       | `5000`           |
//!
//! Further loglet tables come from the chain record, written by the admin `Extend` call.
use pulicat_adapters::DynamoEndpoint;
use pulicat_core::{TableName, VirtualTableId};
use std::net::SocketAddr;
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub listen: SocketAddr,
    pub admin_listen: SocketAddr,
    pub virtual_table: VirtualTableId,
    pub meta_table: TableName,
    pub first_loglet_table: TableName,
    pub dynamo: DynamoEndpoint,
    pub tick: Duration,
}

/// A variable that is missing or does not parse. Names the variable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError {
    pub variable: &'static str,
    pub problem: String,
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, _f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        todo!()
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    /// Reads the variables above from the process environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        todo!()
    }

    /// The same, from any lookup, so tests need not touch the environment.
    pub fn from_lookup(_get: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        todo!()
    }
}
