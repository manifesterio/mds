//! Process configuration, read once at start from environment variables.
//!
//! | variable                    | meaning                                          | default          |
//! |-----------------------------|--------------------------------------------------|------------------|
//! | `PULICAT_BACKEND`           | the one backend this process serves, for its meta store and its loglets: `dynamo` or `postgres` | `dynamo` |
//! | `PULICAT_LISTEN`            | address of the client service                    | `0.0.0.0:50051`  |
//! | `PULICAT_ADMIN_LISTEN`      | address of the admin service                     | `127.0.0.1:50052`|
//! | `PULICAT_VIRTUAL_TABLE`     | the virtual table this process serves            | required         |
//! | `PULICAT_META_TABLE`        | table (`dynamo`) or table name (`postgres`) holding the chain record | required |
//! | `PULICAT_LOGLET_TABLE`      | the same for the first loglet, used only when the chain does not exist yet | required |
//! | `PULICAT_POSTGRES_URL`      | connection URL of the PostgreSQL primary; read only for `postgres` | required for `postgres` |
//! | `PULICAT_POSTGRES_MAX_CONNECTIONS` | most connections in the PostgreSQL pool; read only for `postgres` | `8` |
//! | `PULICAT_DYNAMO_ENDPOINT`   | endpoint override, for DynamoDB Local; read only for `dynamo` | unset (AWS)      |
//! | `PULICAT_AWS_REGION`        | AWS region; read only for `dynamo`               | `us-east-1`      |
//! | `PULICAT_TICK_MILLIS`       | milliseconds between ticks                       | `50`             |
//! | `PULICAT_REQUEST_TIMEOUT_MILLIS` | longest one backend request may take, for either backend | `5000` |
//! | `PULICAT_STATIC_ACCESS_KEY` | fixed AWS access key, for local use; needs the secret too; read only for `dynamo` | unset (standard chain) |
//! | `PULICAT_STATIC_SECRET_KEY` | fixed AWS secret key, for local use; needs the access key too; read only for `dynamo` | unset |
//!
//! Further loglet tables come from the chain record, written by the admin `Extend` call; they
//! must be on the backend the process serves. The server never creates tables: an operator
//! creates the meta table and every loglet table first (for `postgres`, a table name `<n>` is
//! the pair `<n>_log` and `<n>_meta`).
use pulicat_adapters::{DynamoEndpoint, PostgresEndpoint, PostgresTls, StaticCredentials};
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
    pub backend: BackendConfig,
    pub tick: Duration,
}

/// The backend a process serves, with how to reach it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BackendConfig {
    Dynamo(DynamoEndpoint),
    Postgres(PostgresEndpoint),
}

/// A variable that is missing or does not parse. Names the variable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError {
    pub variable: &'static str,
    pub problem: String,
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.variable, self.problem)
    }
}

impl std::error::Error for ConfigError {}

fn error(variable: &'static str, problem: impl std::fmt::Display) -> ConfigError {
    ConfigError {
        variable,
        problem: problem.to_string(),
    }
}

impl Config {
    /// Reads the variables above from the process environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// The same, from any lookup, so tests need not touch the environment.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let required = |name: &'static str| get(name).ok_or_else(|| error(name, "is not set"));
        let parsed = |name: &'static str, default: &str| -> Result<String, ConfigError> {
            Ok(get(name).unwrap_or_else(|| default.to_owned()))
        };
        let millis = |name: &'static str, default: &str| -> Result<Duration, ConfigError> {
            let millis: u64 = parsed(name, default)?.parse().map_err(|e| error(name, e))?;
            Ok(Duration::from_millis(millis))
        };
        let address = |name: &'static str, default: &str| -> Result<SocketAddr, ConfigError> {
            parsed(name, default)?.parse().map_err(|e| error(name, e))
        };
        let named = |name: &'static str| -> Result<TableName, ConfigError> {
            TableName::try_from(required(name)?).map_err(|e| error(name, e))
        };
        let request_timeout = millis("PULICAT_REQUEST_TIMEOUT_MILLIS", "5000")?;
        let backend = match parsed("PULICAT_BACKEND", "dynamo")?.as_str() {
            "dynamo" => {
                let static_credentials = match (
                    get("PULICAT_STATIC_ACCESS_KEY"),
                    get("PULICAT_STATIC_SECRET_KEY"),
                ) {
                    (Some(access_key), Some(secret_key)) => Some(StaticCredentials {
                        access_key,
                        secret_key,
                    }),
                    (None, None) => None,
                    (Some(_), None) => {
                        return Err(error("PULICAT_STATIC_SECRET_KEY", "is not set"));
                    }
                    (None, Some(_)) => {
                        return Err(error("PULICAT_STATIC_ACCESS_KEY", "is not set"));
                    }
                };
                BackendConfig::Dynamo(DynamoEndpoint {
                    endpoint_url: get("PULICAT_DYNAMO_ENDPOINT"),
                    region: get("PULICAT_AWS_REGION").unwrap_or_else(|| "us-east-1".to_owned()),
                    request_timeout,
                    static_credentials,
                })
            }
            "postgres" => {
                let max_connections: usize = parsed("PULICAT_POSTGRES_MAX_CONNECTIONS", "8")?
                    .parse()
                    .map_err(|e| error("PULICAT_POSTGRES_MAX_CONNECTIONS", e))?;
                if max_connections == 0 {
                    return Err(error(
                        "PULICAT_POSTGRES_MAX_CONNECTIONS",
                        "must be at least 1",
                    ));
                }
                BackendConfig::Postgres(PostgresEndpoint {
                    url: required("PULICAT_POSTGRES_URL")?,
                    request_timeout,
                    max_connections,
                    tls: PostgresTls::Off,
                })
            }
            other => {
                return Err(error(
                    "PULICAT_BACKEND",
                    format!("unknown backend {other:?}; expected dynamo or postgres"),
                ));
            }
        };
        let tick = millis("PULICAT_TICK_MILLIS", "50")?;
        if tick.is_zero() {
            return Err(error("PULICAT_TICK_MILLIS", "must be at least 1"));
        }
        Ok(Self {
            listen: address("PULICAT_LISTEN", "0.0.0.0:50051")?,
            admin_listen: address("PULICAT_ADMIN_LISTEN", "127.0.0.1:50052")?,
            virtual_table: VirtualTableId::try_from(required("PULICAT_VIRTUAL_TABLE")?)
                .map_err(|e| error("PULICAT_VIRTUAL_TABLE", e))?,
            meta_table: named("PULICAT_META_TABLE")?,
            first_loglet_table: named("PULICAT_LOGLET_TABLE")?,
            backend,
            tick,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lookup(extra: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let mut vars: Vec<(String, String)> = [
            ("PULICAT_VIRTUAL_TABLE", "orders"),
            ("PULICAT_META_TABLE", "meta"),
            ("PULICAT_LOGLET_TABLE", "log-a"),
        ]
        .iter()
        .chain(extra)
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
        vars.reverse();
        move |name| vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone())
    }

    #[test]
    fn defaults() {
        let config = Config::from_lookup(lookup(&[])).unwrap();
        assert_eq!(config.tick, Duration::from_millis(50));
        let BackendConfig::Dynamo(dynamo) = config.backend else {
            panic!("the default backend is dynamo");
        };
        assert_eq!(dynamo.region, "us-east-1");
        assert_eq!(dynamo.static_credentials, None);
    }

    #[test]
    fn postgres_needs_a_url() {
        let err = Config::from_lookup(lookup(&[("PULICAT_BACKEND", "postgres")])).unwrap_err();
        assert_eq!(err.variable, "PULICAT_POSTGRES_URL");
    }

    #[test]
    fn postgres_with_a_url() {
        let config = Config::from_lookup(lookup(&[
            ("PULICAT_BACKEND", "postgres"),
            ("PULICAT_POSTGRES_URL", "postgres://localhost/db"),
        ]))
        .unwrap();
        let BackendConfig::Postgres(postgres) = config.backend else {
            panic!("the backend is postgres");
        };
        assert_eq!(postgres.url, "postgres://localhost/db");
        assert_eq!(postgres.max_connections, 8);
        assert_eq!(postgres.request_timeout, Duration::from_secs(5));
    }

    #[test]
    fn unknown_backend_is_an_error() {
        let err = Config::from_lookup(lookup(&[("PULICAT_BACKEND", "s3")])).unwrap_err();
        assert_eq!(err.variable, "PULICAT_BACKEND");
    }

    #[test]
    fn errors_name_the_variable() {
        let missing = Config::from_lookup(|_| None).unwrap_err();
        assert_eq!(missing.variable, "PULICAT_VIRTUAL_TABLE");
        let bad = Config::from_lookup(lookup(&[("PULICAT_TICK_MILLIS", "x")])).unwrap_err();
        assert_eq!(bad.variable, "PULICAT_TICK_MILLIS");
        let half = Config::from_lookup(lookup(&[("PULICAT_STATIC_ACCESS_KEY", "a")])).unwrap_err();
        assert_eq!(half.variable, "PULICAT_STATIC_SECRET_KEY");
    }
}
