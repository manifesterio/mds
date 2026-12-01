//! How to reach PostgreSQL. One client (a connection pool) serves every table; each table is
//! named by the store that uses it. The store requires the primary and durable commits, and
//! [`pg_config`] enforces both on every connection.
use crate::not_built;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod, Runtime};
use std::time::Duration;
use tokio_postgres::NoTls;
use tokio_postgres::config::TargetSessionAttrs;

/// Whether the connection to PostgreSQL uses TLS.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum PostgresTls {
    /// Connects in plain text.
    #[default]
    Off,
    /// Connects only over TLS.
    Required,
}

/// Connection settings for the PostgreSQL primary.
#[derive(Clone, PartialEq, Eq)]
pub struct PostgresEndpoint {
    /// A libpq-style connection string or a `postgres://` URL. It may contain a password.
    pub url: String,
    /// The longest one store call may take, end to end, including taking a connection from the
    /// pool. A call that runs past it ends as possibly applied.
    pub request_timeout: Duration,
    /// The most connections the pool opens.
    pub max_connections: usize,
    /// Whether to connect over TLS.
    pub tls: PostgresTls,
}

impl std::fmt::Debug for PostgresEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresEndpoint")
            .field("url", &"<hidden>")
            .field("request_timeout", &self.request_timeout)
            .field("max_connections", &self.max_connections)
            .field("tls", &self.tls)
            .finish()
    }
}

/// A connection pool and the per-call deadline that goes with it.
#[derive(Clone)]
pub struct PostgresClient {
    pool: deadpool_postgres::Pool,
    request_timeout: Duration,
}

impl std::fmt::Debug for PostgresClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresClient")
            .field("request_timeout", &self.request_timeout)
            .finish_non_exhaustive()
    }
}

impl PostgresClient {
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }
    pub(crate) fn pool(&self) -> &deadpool_postgres::Pool {
        &self.pool
    }
}

/// The endpoint could not be turned into a pool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostgresConfigError {
    message: String,
}

impl std::fmt::Display for PostgresConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid PostgreSQL endpoint: {}", self.message)
    }
}

impl std::error::Error for PostgresConfigError {}

/// Parses `url` and adds what the store requires of every connection: a server that accepts
/// writes (a read-only standby is refused when connecting), and `synchronous_commit=on`, so a
/// commit is acknowledged only once it is durable, whatever the server's or role's default.
/// Options already in the URL are kept; the setting is appended after them, so it wins.
pub fn pg_config(url: &str) -> Result<tokio_postgres::Config, PostgresConfigError> {
    let mut config: tokio_postgres::Config =
        url.parse()
            .map_err(|e: tokio_postgres::Error| PostgresConfigError {
                message: e.to_string(),
            })?;
    config.target_session_attrs(TargetSessionAttrs::ReadWrite);
    let options = match config.get_options() {
        Some(existing) if !existing.trim().is_empty() => {
            format!("{existing} -c synchronous_commit=on")
        }
        _ => "-c synchronous_commit=on".to_owned(),
    };
    config.options(&options);
    Ok(config)
}

/// Builds a pool from `endpoint`, in plain text (TLS is not built) and with deadpool's fast recycling. No connection
/// is opened until the first call.
pub fn connect_postgres(
    endpoint: &PostgresEndpoint,
) -> Result<PostgresClient, PostgresConfigError> {
    let fail = |e: &dyn std::fmt::Display| PostgresConfigError {
        message: e.to_string(),
    };
    if endpoint.tls == PostgresTls::Required {
        not_built("TLS connections to PostgreSQL");
        return Err(PostgresConfigError {
            message: "TLS is not built yet".to_owned(),
        });
    }
    let config = pg_config(&endpoint.url)?;
    let manager = Manager::from_config(
        config,
        NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    let pool = Pool::builder(manager)
        .max_size(endpoint.max_connections)
        .runtime(Runtime::Tokio1)
        .build()
        .map_err(|e| fail(&e))?;
    Ok(PostgresClient {
        pool,
        request_timeout: endpoint.request_timeout,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_debug_hides_the_url() {
        let endpoint = PostgresEndpoint {
            url: "postgres://user:secret@host/db".to_owned(),
            request_timeout: Duration::from_secs(5),
            max_connections: 4,
            tls: PostgresTls::Off,
        };
        let text = format!("{endpoint:?}");
        assert!(!text.contains("secret"), "{text}");
        assert!(text.contains("<hidden>"), "{text}");
    }

    #[test]
    fn a_malformed_url_is_a_config_error() {
        let endpoint = PostgresEndpoint {
            url: "postgres://host:notaport/db".to_owned(),
            request_timeout: Duration::from_secs(5),
            max_connections: 4,
            tls: PostgresTls::Off,
        };
        assert!(connect_postgres(&endpoint).is_err());
    }

    #[test]
    fn required_tls_is_a_config_error_and_off_builds_a_pool() {
        let mut endpoint = PostgresEndpoint {
            url: "postgres://user@localhost/db".to_owned(),
            request_timeout: Duration::from_secs(5),
            max_connections: 4,
            tls: PostgresTls::Required,
        };
        let err = connect_postgres(&endpoint).unwrap_err();
        assert!(err.to_string().contains("TLS is not built yet"), "{err}");
        endpoint.tls = PostgresTls::Off;
        assert!(connect_postgres(&endpoint).is_ok());
    }

    #[test]
    fn a_plain_url_gets_both_settings() {
        let config = pg_config("postgres://user@localhost/db").unwrap();
        assert_eq!(
            config.get_target_session_attrs(),
            TargetSessionAttrs::ReadWrite
        );
        assert_eq!(config.get_options(), Some("-c synchronous_commit=on"));
    }

    #[test]
    fn existing_options_are_kept() {
        let config =
            pg_config("postgres://user@localhost/db?options=-c%20statement_timeout%3D5000")
                .unwrap();
        assert_eq!(
            config.get_options(),
            Some("-c statement_timeout=5000 -c synchronous_commit=on")
        );
    }

    #[test]
    fn an_explicit_any_is_overridden_to_read_write() {
        let config = pg_config("postgres://user@localhost/db?target_session_attrs=any").unwrap();
        assert_eq!(
            config.get_target_session_attrs(),
            TargetSessionAttrs::ReadWrite
        );
    }

    #[test]
    fn config_error_displays_its_message() {
        let e = PostgresConfigError {
            message: "bad".to_owned(),
        };
        assert_eq!(e.to_string(), "invalid PostgreSQL endpoint: bad");
    }
}
