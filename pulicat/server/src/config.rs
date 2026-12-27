//! Process configuration, read once at start from environment variables. [`Config`] is what the
//! server runs on and can also be built in code with [`Config::new`]; [`Listen`] is where the
//! two services listen when they serve on TCP.
//!
//! | variable                    | meaning                                          | default          |
//! |-----------------------------|--------------------------------------------------|------------------|
//! | `PULICAT_BACKEND`           | the one backend this process serves, for its meta store and its loglets: `dynamo`, `postgres` or `s3` | `dynamo` |
//! | `PULICAT_LISTEN`            | address of the client service; read by [`Listen`] | `0.0.0.0:50051`  |
//! | `PULICAT_ADMIN_LISTEN`      | address of the admin service; read by [`Listen`]  | `127.0.0.1:50052`|
//! | `PULICAT_METRICS_LISTEN`    | address of the metrics endpoint; read by `pulicat serve` | `127.0.0.1:9464` |
//! | `PULICAT_VIRTUAL_TABLE`     | the virtual table this process serves            | required         |
//! | `PULICAT_META_TABLE`        | table (`dynamo`), table name (`postgres`) or key prefix (`s3`) holding the chain record | required |
//! | `PULICAT_LOGLET_TABLE`      | the same for the first loglet, used only when the chain does not exist yet | required |
//! | `PULICAT_S3_BUCKET`         | the bucket of the meta store and the first loglet; read only for `s3` | required for `s3` |
//! | `PULICAT_S3_ENDPOINT`       | endpoint override, for an S3-compatible server such as SeaweedFS; read only for `s3` | unset (AWS)      |
//! | `PULICAT_POSTGRES_URL`      | connection URL of the PostgreSQL primary; read only for `postgres` | required for `postgres` |
//! | `PULICAT_POSTGRES_MAX_CONNECTIONS` | most connections in the PostgreSQL pool; read only for `postgres` | `8` |
//! | `PULICAT_DYNAMO_ENDPOINT`   | endpoint override, for DynamoDB Local; read only for `dynamo` | unset (AWS)      |
//! | `PULICAT_AWS_REGION`        | AWS region; read only for `dynamo` and `s3`            | `us-east-1`      |
//! | `PULICAT_SNAPSHOT_BUCKET`  | the S3 bucket snapshots are written to; absent means snapshots are unavailable | unset |
//! | `PULICAT_SNAPSHOT_S3_ENDPOINT` | endpoint override of the S3 server snapshots go to, whatever backend the log is on; defaults to `PULICAT_S3_ENDPOINT` for `s3`, else AWS. Region and static credentials are those of `PULICAT_AWS_REGION`, `PULICAT_STATIC_ACCESS_KEY` and `PULICAT_STATIC_SECRET_KEY` | unset |
//! | `PULICAT_SNAPSHOT_PREFIX`  | key prefix of snapshot objects within that bucket | `pulicat`        |
//! | `PULICAT_TRIM_GRACE_SECS`  | seconds garbage waits before it is deleted; at least 120  | `86400`  |
//! | `PULICAT_SNAPSHOT_BYTES_PER_SEC` | most bytes per second a snapshot writes to S3 | `16777216` |
//! | `PULICAT_TICK_MILLIS`       | milliseconds between ticks                       | `50`             |
//! | `PULICAT_REQUEST_TIMEOUT_MILLIS` | longest one backend request may take, for any backend; at most a quarter of what `PULICAT_TRIM_GRACE_SECS` leaves above 60 s | `5000` |
//! | `PULICAT_STATIC_ACCESS_KEY` | fixed AWS access key, for local use; needs the secret too; read only for `dynamo` and `s3` | unset (standard chain) |
//! | `PULICAT_STATIC_SECRET_KEY` | fixed AWS secret key, for local use; needs the access key too; read only for `dynamo` and `s3` | unset |
//!
//! Further loglet tables come from the chain record, written by the admin `Extend` call; they
//! must be on the backend the process serves: an `Extend` to another backend is refused with
//! `INVALID_ARGUMENT`, and one whose storage cannot be read with `FAILED_PRECONDITION`; in both
//! cases nothing is written. The server never creates tables: an operator
//! creates the meta table and every loglet table first (for `postgres`, a table name `<n>` is
//! the pair `<n>_log` and `<n>_meta`). For `s3` nothing is created beforehand but the bucket;
//! `PULICAT_META_TABLE` and `PULICAT_LOGLET_TABLE` are key prefixes within it.
use pulicat_adapters::{
    DynamoEndpoint, PostgresEndpoint, PostgresTls, S3Endpoint, StaticCredentials,
};
use pulicat_core::{BucketName, CHAIN_MAX_AGE_NANOS, KeyPrefix, TableName, VirtualTableId};
use std::net::SocketAddr;
use std::time::Duration;

/// Milliseconds between ticks when nothing says otherwise.
const DEFAULT_TICK_MILLIS: u64 = 50;

/// The time between ticks when nothing says otherwise.
pub const DEFAULT_TICK: Duration = Duration::from_millis(DEFAULT_TICK_MILLIS);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub virtual_table: VirtualTableId,
    pub meta_table: TableName,
    pub first_loglet_table: TableName,
    pub backend: BackendConfig,
    pub tick: Duration,
    /// The bucket snapshots are written to. `None` until snapshots are set up: snapshots are
    /// unavailable.
    pub snapshot_bucket: Option<BucketName>,
    /// How to reach the S3 server snapshots are written to. Snapshots live in S3 whatever backend
    /// the log is on; [`Config::new`] derives this from the backend (the same endpoint for an S3
    /// backend, else the regional AWS endpoint), and code may replace it.
    pub snapshot_endpoint: S3Endpoint,
    /// Key prefix of snapshot objects within the snapshot bucket.
    pub snapshot_prefix: KeyPrefix,
    /// How long garbage waits before it may be deleted. A value read from the environment is at
    /// least two minutes; a `Config` built in code may hold any value, including zero, so tests need
    /// not wait.
    pub trim_grace: Duration,
    /// The most bytes per second a snapshot writes to S3.
    pub snapshot_bytes_per_sec: u64,
}

/// The shortest grace period for garbage, in seconds. A server uses a loglet's answer up to
/// `CHAIN_MAX_AGE_NANOS` (60 s) after the store gave it the chain that lists the loglet. Trim
/// deletes a loglet together with its seal, so a shorter grace could let a server write into a
/// deleted loglet and acknowledge a commit that is not in the log. What the grace leaves above
/// 60 s is shared by how far the stores' clocks may differ and by [`max_request_timeout`].
const MIN_TRIM_GRACE_SECS: u64 = 120;
const DEFAULT_TRIM_GRACE_SECS: u64 = 86_400;
const DEFAULT_SNAPSHOT_BYTES_PER_SEC: u64 = 16 * 1024 * 1024;

/// The longest store request timeout that is safe with `trim_grace`. The time on an answer can
/// differ from when the store did the work by as much as the request took. That can happen twice,
/// for the chain read and for the log request, so together they use up at most half of what the
/// grace leaves above the age limit of the chain; the other half is for the clocks.
fn max_request_timeout(trim_grace: Duration) -> Duration {
    trim_grace.saturating_sub(Duration::from_nanos(CHAIN_MAX_AGE_NANOS)) / 4
}

/// Where the two services listen when they serve on TCP.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Listen {
    /// The `Kv` service.
    pub client: SocketAddr,
    /// The `Admin` service.
    pub admin: SocketAddr,
}

impl Listen {
    /// Reads `PULICAT_LISTEN` and `PULICAT_ADMIN_LISTEN` from the process environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// The same, from any lookup.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let address = |name: &'static str, default: &str| -> Result<SocketAddr, ConfigError> {
            get(name)
                .unwrap_or_else(|| default.to_owned())
                .parse()
                .map_err(|e| error(name, e))
        };
        Ok(Self {
            client: address("PULICAT_LISTEN", "0.0.0.0:50051")?,
            admin: address("PULICAT_ADMIN_LISTEN", "127.0.0.1:50052")?,
        })
    }
}

/// The backend a process serves, with how to reach it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BackendConfig {
    Dynamo(DynamoEndpoint),
    Postgres(PostgresEndpoint),
    /// One bucket on S3 or a compatible server.
    S3 {
        endpoint: S3Endpoint,
        bucket: BucketName,
    },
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

/// The S3 endpoint snapshots use when nothing says otherwise: the backend's own for S3, else
/// the regional AWS endpoint.
fn default_snapshot_endpoint(backend: &BackendConfig) -> S3Endpoint {
    match backend {
        BackendConfig::S3 { endpoint, .. } => endpoint.clone(),
        _ => S3Endpoint {
            endpoint_url: None,
            region: "us-east-1".to_owned(),
            request_timeout: Duration::from_secs(5),
            static_credentials: None,
        },
    }
}

fn default_snapshot_prefix() -> KeyPrefix {
    KeyPrefix::try_from("pulicat".to_owned()).unwrap_or_else(|_| unreachable!("a valid prefix"))
}

/// The snapshot bucket, key prefix, trim grace period and write rate limit. Fails if
/// `request_timeout` is too long for the grace.
fn snapshot_settings(
    get: &impl Fn(&str) -> Option<String>,
    request_timeout: Duration,
) -> Result<(Option<BucketName>, KeyPrefix, Duration, u64), ConfigError> {
    let text = |name: &'static str, default: &str| get(name).unwrap_or_else(|| default.to_owned());
    let snapshot_bucket = get("PULICAT_SNAPSHOT_BUCKET")
        .map(|b| BucketName::try_from(b).map_err(|e| error("PULICAT_SNAPSHOT_BUCKET", e)))
        .transpose()?;
    let snapshot_prefix = KeyPrefix::try_from(text("PULICAT_SNAPSHOT_PREFIX", "pulicat"))
        .map_err(|e| error("PULICAT_SNAPSHOT_PREFIX", e))?;
    let grace_secs: u64 = text(
        "PULICAT_TRIM_GRACE_SECS",
        &DEFAULT_TRIM_GRACE_SECS.to_string(),
    )
    .parse()
    .map_err(|e| error("PULICAT_TRIM_GRACE_SECS", e))?;
    if grace_secs < MIN_TRIM_GRACE_SECS {
        return Err(error(
            "PULICAT_TRIM_GRACE_SECS",
            format!("must be at least {MIN_TRIM_GRACE_SECS}"),
        ));
    }
    let grace = Duration::from_secs(grace_secs);
    let longest = max_request_timeout(grace);
    if request_timeout > longest {
        return Err(error(
            "PULICAT_REQUEST_TIMEOUT_MILLIS",
            format!(
                "must be at most {}, a quarter of what PULICAT_TRIM_GRACE_SECS leaves above 60 s",
                longest.as_millis()
            ),
        ));
    }
    let bytes_per_sec: u64 = text(
        "PULICAT_SNAPSHOT_BYTES_PER_SEC",
        &DEFAULT_SNAPSHOT_BYTES_PER_SEC.to_string(),
    )
    .parse()
    .map_err(|e| error("PULICAT_SNAPSHOT_BYTES_PER_SEC", e))?;
    if bytes_per_sec == 0 {
        return Err(error(
            "PULICAT_SNAPSHOT_BYTES_PER_SEC",
            "must be at least 1",
        ));
    }
    Ok((snapshot_bucket, snapshot_prefix, grace, bytes_per_sec))
}

impl Config {
    /// A configuration with the default tick.
    pub fn new(
        virtual_table: VirtualTableId,
        meta_table: TableName,
        first_loglet_table: TableName,
        backend: BackendConfig,
    ) -> Self {
        Self {
            virtual_table,
            meta_table,
            first_loglet_table,
            snapshot_endpoint: default_snapshot_endpoint(&backend),
            backend,
            tick: DEFAULT_TICK,
            snapshot_bucket: None,
            snapshot_prefix: default_snapshot_prefix(),
            trim_grace: Duration::from_secs(DEFAULT_TRIM_GRACE_SECS),
            snapshot_bytes_per_sec: DEFAULT_SNAPSHOT_BYTES_PER_SEC,
        }
    }

    /// The longest one backend request may take.
    pub fn request_timeout(&self) -> Duration {
        match &self.backend {
            BackendConfig::Dynamo(endpoint) => endpoint.request_timeout,
            BackendConfig::Postgres(endpoint) => endpoint.request_timeout,
            BackendConfig::S3 { endpoint, .. } => endpoint.request_timeout,
        }
    }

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
        let named = |name: &'static str| -> Result<TableName, ConfigError> {
            TableName::try_from(required(name)?).map_err(|e| error(name, e))
        };
        let request_timeout = millis("PULICAT_REQUEST_TIMEOUT_MILLIS", "5000")?;
        let static_credentials = || match (
            get("PULICAT_STATIC_ACCESS_KEY"),
            get("PULICAT_STATIC_SECRET_KEY"),
        ) {
            (Some(access_key), Some(secret_key)) => Ok(Some(StaticCredentials {
                access_key,
                secret_key,
            })),
            (None, None) => Ok(None),
            (Some(_), None) => Err(error("PULICAT_STATIC_SECRET_KEY", "is not set")),
            (None, Some(_)) => Err(error("PULICAT_STATIC_ACCESS_KEY", "is not set")),
        };
        let region = || get("PULICAT_AWS_REGION").unwrap_or_else(|| "us-east-1".to_owned());
        let backend = match parsed("PULICAT_BACKEND", "dynamo")?.as_str() {
            "dynamo" => BackendConfig::Dynamo(DynamoEndpoint {
                endpoint_url: get("PULICAT_DYNAMO_ENDPOINT"),
                region: region(),
                request_timeout,
                static_credentials: static_credentials()?,
            }),
            "s3" => BackendConfig::S3 {
                bucket: BucketName::try_from(required("PULICAT_S3_BUCKET")?)
                    .map_err(|e| error("PULICAT_S3_BUCKET", e))?,
                endpoint: S3Endpoint {
                    endpoint_url: get("PULICAT_S3_ENDPOINT"),
                    region: region(),
                    request_timeout,
                    static_credentials: static_credentials()?,
                },
            },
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
                    format!("unknown backend {other:?}; expected dynamo, postgres or s3"),
                ));
            }
        };
        let tick = millis("PULICAT_TICK_MILLIS", &DEFAULT_TICK_MILLIS.to_string())?;
        if tick.is_zero() {
            return Err(error("PULICAT_TICK_MILLIS", "must be at least 1"));
        }
        let (snapshot_bucket, snapshot_prefix, trim_grace, snapshot_bytes_per_sec) =
            snapshot_settings(&get, request_timeout)?;
        let mut snapshot_endpoint = default_snapshot_endpoint(&backend);
        if let Some(url) = get("PULICAT_SNAPSHOT_S3_ENDPOINT") {
            snapshot_endpoint.endpoint_url = Some(url);
        }
        snapshot_endpoint.region = region();
        snapshot_endpoint.request_timeout = request_timeout;
        snapshot_endpoint.static_credentials = static_credentials()?;
        Ok(Self {
            snapshot_endpoint,
            virtual_table: VirtualTableId::try_from(required("PULICAT_VIRTUAL_TABLE")?)
                .map_err(|e| error("PULICAT_VIRTUAL_TABLE", e))?,
            meta_table: named("PULICAT_META_TABLE")?,
            first_loglet_table: named("PULICAT_LOGLET_TABLE")?,
            backend,
            tick,
            snapshot_bucket,
            snapshot_prefix,
            trim_grace,
            snapshot_bytes_per_sec,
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
        assert_eq!(config.tick, DEFAULT_TICK);
        let BackendConfig::Dynamo(dynamo) = config.backend else {
            panic!("the default backend is dynamo");
        };
        assert_eq!(dynamo.region, "us-east-1");
        assert_eq!(dynamo.static_credentials, None);
    }

    #[test]
    fn snapshot_settings_default() {
        let config = Config::from_lookup(lookup(&[])).unwrap();
        assert_eq!(config.snapshot_bucket, None);
        assert_eq!(config.snapshot_prefix.as_str(), "pulicat");
        assert_eq!(config.trim_grace, Duration::from_hours(24));
        assert_eq!(config.snapshot_bytes_per_sec, 16 * 1024 * 1024);
    }

    #[test]
    fn snapshot_settings_are_read() {
        let config = Config::from_lookup(lookup(&[
            ("PULICAT_SNAPSHOT_BUCKET", "snaps"),
            ("PULICAT_SNAPSHOT_PREFIX", "a/b"),
            ("PULICAT_TRIM_GRACE_SECS", "3600"),
            ("PULICAT_SNAPSHOT_BYTES_PER_SEC", "1000"),
        ]))
        .unwrap();
        assert_eq!(config.snapshot_bucket.unwrap().as_str(), "snaps");
        assert_eq!(config.snapshot_prefix.as_str(), "a/b");
        assert_eq!(config.trim_grace, Duration::from_secs(3600));
        assert_eq!(config.snapshot_bytes_per_sec, 1000);
    }

    #[test]
    fn snapshots_reach_s3_through_their_own_endpoint_on_any_backend() {
        let config = Config::from_lookup(lookup(&[
            ("PULICAT_SNAPSHOT_S3_ENDPOINT", "http://localhost:8333"),
            ("PULICAT_AWS_REGION", "eu-west-1"),
            ("PULICAT_STATIC_ACCESS_KEY", "k"),
            ("PULICAT_STATIC_SECRET_KEY", "s"),
        ]))
        .unwrap();
        let endpoint = config.snapshot_endpoint;
        assert_eq!(
            endpoint.endpoint_url.as_deref(),
            Some("http://localhost:8333")
        );
        assert_eq!(endpoint.region, "eu-west-1");
        assert!(endpoint.static_credentials.is_some());
    }

    #[test]
    fn an_s3_backend_sends_snapshots_to_its_own_endpoint_by_default() {
        let config = Config::from_lookup(lookup(&[
            ("PULICAT_BACKEND", "s3"),
            ("PULICAT_S3_BUCKET", "pulicat"),
            ("PULICAT_S3_ENDPOINT", "http://localhost:8333"),
        ]))
        .unwrap();
        assert_eq!(
            config.snapshot_endpoint.endpoint_url.as_deref(),
            Some("http://localhost:8333")
        );
    }

    #[test]
    fn a_short_trim_grace_is_refused() {
        let err = Config::from_lookup(lookup(&[("PULICAT_TRIM_GRACE_SECS", "119")])).unwrap_err();
        assert_eq!(err.variable, "PULICAT_TRIM_GRACE_SECS");
        let config = Config::from_lookup(lookup(&[("PULICAT_TRIM_GRACE_SECS", "120")])).unwrap();
        assert_eq!(config.trim_grace, Duration::from_secs(120));
        let err = Config::from_lookup(lookup(&[("PULICAT_SNAPSHOT_BUCKET", "No")])).unwrap_err();
        assert_eq!(err.variable, "PULICAT_SNAPSHOT_BUCKET");
        let err =
            Config::from_lookup(lookup(&[("PULICAT_SNAPSHOT_BYTES_PER_SEC", "0")])).unwrap_err();
        assert_eq!(err.variable, "PULICAT_SNAPSHOT_BYTES_PER_SEC");
    }

    #[test]
    fn a_request_timeout_over_a_quarter_of_the_spare_trim_grace_is_refused() {
        let timeout = |millis, grace| {
            Config::from_lookup(lookup(&[
                ("PULICAT_REQUEST_TIMEOUT_MILLIS", millis),
                ("PULICAT_TRIM_GRACE_SECS", grace),
            ]))
            .map(|c| c.request_timeout())
        };
        for (longest, over, grace) in [("15000", "15001", "120"), ("30000", "30001", "180")] {
            let longest_ms: u64 = longest.parse().unwrap();
            assert_eq!(
                timeout(longest, grace),
                Ok(Duration::from_millis(longest_ms))
            );
            let err = timeout(over, grace).unwrap_err();
            assert_eq!(err.variable, "PULICAT_REQUEST_TIMEOUT_MILLIS");
            assert!(err.problem.contains("PULICAT_TRIM_GRACE_SECS"), "{err}");
            assert!(err.problem.contains(longest), "{err}");
        }
        assert_eq!(timeout("5000", "120"), Ok(Duration::from_secs(5)));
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
        let err = Config::from_lookup(lookup(&[("PULICAT_BACKEND", "gcs")])).unwrap_err();
        assert_eq!(err.variable, "PULICAT_BACKEND");
        assert!(err.problem.contains("s3"), "{}", err.problem);
    }

    #[test]
    fn s3_needs_a_bucket() {
        let err = Config::from_lookup(lookup(&[("PULICAT_BACKEND", "s3")])).unwrap_err();
        assert_eq!(err.variable, "PULICAT_S3_BUCKET");
        let err = Config::from_lookup(lookup(&[
            ("PULICAT_BACKEND", "s3"),
            ("PULICAT_S3_BUCKET", "Not A Bucket"),
        ]))
        .unwrap_err();
        assert_eq!(err.variable, "PULICAT_S3_BUCKET");
    }

    #[test]
    fn s3_defaults() {
        let config = Config::from_lookup(lookup(&[
            ("PULICAT_BACKEND", "s3"),
            ("PULICAT_S3_BUCKET", "pulicat"),
        ]))
        .unwrap();
        let BackendConfig::S3 { endpoint, bucket } = config.backend else {
            panic!("the backend is s3");
        };
        assert_eq!(bucket.as_str(), "pulicat");
        assert_eq!(endpoint.endpoint_url, None);
        assert_eq!(endpoint.region, "us-east-1");
        assert_eq!(endpoint.request_timeout, Duration::from_secs(5));
        assert_eq!(endpoint.static_credentials, None);
        assert_eq!(config.meta_table.as_str(), "meta");
        assert_eq!(config.first_loglet_table.as_str(), "log-a");
    }

    #[test]
    fn s3_with_endpoint_and_static_keys() {
        let config = Config::from_lookup(lookup(&[
            ("PULICAT_BACKEND", "s3"),
            ("PULICAT_S3_BUCKET", "pulicat"),
            ("PULICAT_S3_ENDPOINT", "http://localhost:8333"),
            ("PULICAT_AWS_REGION", "eu-west-1"),
            ("PULICAT_STATIC_ACCESS_KEY", "dummy"),
            ("PULICAT_STATIC_SECRET_KEY", "dummysecret"),
            ("PULICAT_REQUEST_TIMEOUT_MILLIS", "250"),
        ]))
        .unwrap();
        let BackendConfig::S3 { endpoint, .. } = config.backend else {
            panic!("the backend is s3");
        };
        assert_eq!(
            endpoint.endpoint_url.as_deref(),
            Some("http://localhost:8333")
        );
        assert_eq!(endpoint.region, "eu-west-1");
        assert_eq!(endpoint.request_timeout, Duration::from_millis(250));
        assert_eq!(
            endpoint.static_credentials,
            Some(StaticCredentials {
                access_key: "dummy".to_owned(),
                secret_key: "dummysecret".to_owned(),
            })
        );
    }

    #[test]
    fn s3_static_keys_come_as_a_pair() {
        let err = Config::from_lookup(lookup(&[
            ("PULICAT_BACKEND", "s3"),
            ("PULICAT_S3_BUCKET", "pulicat"),
            ("PULICAT_STATIC_SECRET_KEY", "x"),
        ]))
        .unwrap_err();
        assert_eq!(err.variable, "PULICAT_STATIC_ACCESS_KEY");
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

    #[test]
    fn new_uses_the_default_tick() {
        let config = Config::from_lookup(lookup(&[])).unwrap();
        let built = Config::new(
            config.virtual_table.clone(),
            config.meta_table.clone(),
            config.first_loglet_table.clone(),
            config.backend.clone(),
        );
        assert_eq!(built, config);
    }

    #[test]
    fn listen_defaults() {
        let listen = Listen::from_lookup(|_| None).unwrap();
        assert_eq!(listen.client, "0.0.0.0:50051".parse().unwrap());
        assert_eq!(listen.admin, "127.0.0.1:50052".parse().unwrap());
    }

    #[test]
    fn listen_reads_both_addresses() {
        let listen = Listen::from_lookup(lookup(&[
            ("PULICAT_LISTEN", "127.0.0.1:1"),
            ("PULICAT_ADMIN_LISTEN", "127.0.0.1:2"),
        ]))
        .unwrap();
        assert_eq!(listen.client.port(), 1);
        assert_eq!(listen.admin.port(), 2);
    }

    #[test]
    fn listen_errors_name_the_variable() {
        let bad = Listen::from_lookup(lookup(&[("PULICAT_LISTEN", "nope")])).unwrap_err();
        assert_eq!(bad.variable, "PULICAT_LISTEN");
        let bad = Listen::from_lookup(lookup(&[("PULICAT_ADMIN_LISTEN", "nope")])).unwrap_err();
        assert_eq!(bad.variable, "PULICAT_ADMIN_LISTEN");
    }
}
