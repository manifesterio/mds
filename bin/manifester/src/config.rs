//! Process configuration, read from environment variables with [`Config::from_lookup`].
//!
//! | variable                 | meaning                                                          | default            |
//! |--------------------------|------------------------------------------------------------------|--------------------|
//! | `MANIFESTER_ROLES`       | `broker`, `pulicat` or `broker,pulicat`; `--roles=` overrides it | `broker,pulicat`   |
//! | `PULICAT_*`              | pulicat role: the variables of `pulicat_server::config::Config` and `Listen`, for every table. `PULICAT_VIRTUAL_TABLE` is ignored: the virtual table is the table's name | see there |
//! | `PULICAT_CLUSTER_*`      | pulicat role: the same for the `cluster` table, over `PULICAT_*`; for example `PULICAT_CLUSTER_META_TABLE`, `PULICAT_CLUSTER_LISTEN` | -  |
//! | `PULICAT_GROUPS_*`       | pulicat role: the same for the `groups` table. It listens on ports 50053 (clients) and 50054 (admin) unless `PULICAT_GROUPS_LISTEN` and `PULICAT_GROUPS_ADMIN_LISTEN` say otherwise: `PULICAT_LISTEN` and `PULICAT_ADMIN_LISTEN` do not reach it | - |
//! | `MANIFESTER_METRICS_LISTEN` | either role: address of the metrics endpoint; read by `manifester serve` | `127.0.0.1:9464` |
//! | `MDS_BROKER_ID`          | broker role: this broker's node id                               | `0`                |
//! | `MDS_KAFKA_LISTEN`       | broker role: where the Kafka listener binds                      | `0.0.0.0:9092`     |
//! | `MDS_KAFKA_ADVERTISED`   | broker role: the `host:port` clients are told to connect to      | `localhost` and the bound port |
//! | `MDS_ZONE`               | broker role: the zone the broker is in                           | none               |
//! | `MDS_KAFKA_TLS_CERT`     | broker role: the PEM file of the certificate chain; with the key, the listener serves TLS only; `--tls-cert=` overrides it | none: plaintext |
//! | `MDS_KAFKA_TLS_KEY`      | broker role: the PEM file of the private key; set both or neither; `--tls-key=` overrides it | none |
//! | `MDS_KAFKA_TLS_KEY_PASSPHRASE_FILE` | broker role: the file that holds the passphrase of an encrypted key; `--tls-key-passphrase-file=` overrides it | none |
//! | `MDS_CLUSTER_ADDR`       | broker role: `host:port` of the pulicat server of `cluster`; required when the process has no pulicat role, ignored otherwise | - |
//! | `MDS_GROUPS_ADDR`        | broker role: `host:port` of the pulicat server of `groups`; required when the process has no pulicat role, ignored otherwise | - |
//! | `MDS_NUM_PARTITIONS`     | broker role: the partitions of an auto-created topic, if this broker opens the cluster first | `1` |
//! | `MDS_AUTO_CREATE_TOPICS` | broker role: `true` or `false`, if this broker opens the cluster first | `true`     |
//! | `MDS_GROUP_INITIAL_REBALANCE_DELAY_MS` | broker role: how long the broker waits for more members before the first rebalance of a new group completes, in milliseconds; Kafka's `group.initial.rebalance.delay.ms` | `3000` |
//! | `MDS_GROUP_RETENTION_INTERVAL_MS` | broker role: how often the committed offsets of the groups are looked at for those to delete, in milliseconds | `600000` |
//! | `MDS_RETENTION_INTERVAL_MS` | broker role: the time between two passes of the broker's background jobs, in milliseconds: retention, and the cleanup of dead files, deleted topics and brokers that are gone | `300000` |
//! | `MDS_GC_DELAY_MS`        | broker role: how long the object of a file is kept once no partition needs it, and the data of a topic once it is deleted, in milliseconds; not below `MDS_PRODUCER_HISTORY_MS` | `600000` |
//! | `MDS_ORPHAN_SWEEP_DELAY_MS` | broker role: how long after a broker is gone, or gives a file up, the objects it never committed are deleted, in milliseconds; not below `MDS_PRODUCER_HISTORY_MS` | `3600000` |
//! | `MDS_PRODUCER_HISTORY_MS` | broker role: how far back the files of an idempotent producer are read when another broker takes it over, in milliseconds; at least as long as producers retry | `300000` |
//! | `MDS_REQUEST_MEMORY_BYTES` | broker role: the most bytes of requests the broker holds; past them it reads no request and accepts no connection until some are answered | an eighth of the memory the process may use: cgroup v2 `memory.max`, else cgroup v1 `memory.limit_in_bytes`, no more than `MemTotal` of `/proc/meminfo`; 1 GiB when none is known |
//! | `MDS_FETCH_MEMORY_BYTES` | broker role: the most bytes of fetched records the broker holds in answers not yet sent; past them a connection that has fetched reads no request until some are sent | an eighth of the memory the process may use, found as for `MDS_REQUEST_MEMORY_BYTES` |
//! | `MDS_SEGMENT_CACHE_BYTES` | broker role: the most bytes of files the broker keeps in memory for reads; past them the least recently used file is dropped | a quarter of the memory the process may use, found as for `MDS_REQUEST_MEMORY_BYTES` |
//! | `MDS_S3_BUCKET`          | broker role: the bucket the broker puts its files in, under the cluster's id | required |
//! | `MDS_S3_ENDPOINT`        | broker role: endpoint override, for an S3-compatible server such as SeaweedFS | unset (AWS) |
//! | `MDS_AWS_REGION`         | broker role: the bucket's AWS region                             | `us-east-1`        |
//! | `MDS_STATIC_ACCESS_KEY`  | broker role: fixed AWS access key, for local use; needs the secret too | unset (standard chain) |
//! | `MDS_STATIC_SECRET_KEY`  | broker role: fixed AWS secret key, for local use; needs the access key too | unset   |
use crate::roles::Roles;
use mds_kafka_broker_core::ids::{NodeId, Zone};
use mds_kafka_broker_server::config::{BrokerConfig, TlsFiles};
use pulicat_adapters::{S3Endpoint, StaticCredentials};
use pulicat_server::config::{Config as PulicatConfig, Listen};
use std::fmt::Display;
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::str::FromStr;
use std::time::Duration;

/// The virtual tables of the pulicat role, one server each.
pub const TABLES: &[&str] = &["cluster", "groups"];

/// The table the broker keeps its catalog and registry in.
pub const CLUSTER: &str = "cluster";

/// The table the broker keeps its consumer groups in.
pub const GROUPS: &str = "groups";

/// Where the server of `groups` listens for clients and for the administrator unless told
/// otherwise: not where `cluster` listens.
const GROUPS_LISTEN: &str = "0.0.0.0:50053";
const GROUPS_ADMIN_LISTEN: &str = "127.0.0.1:50054";

/// The memory a process is taken to have when nothing says how much it may use.
const UNKNOWN_MEMORY: u64 = 1 << 30;

/// The share of its memory a broker lets requests hold: an eighth, because a held byte was
/// measured to cost about 3.2 bytes of memory at the peak, so a quarter could take 80% of it.
const REQUEST_SHARE: u64 = 8;

/// The share of its memory a broker lets the records of answers not yet sent hold: an eighth. An
/// answer's records are shared with the files kept for reads and are copied once into the bytes
/// sent, so a held byte costs up to two bytes of memory while its answer is encoded and one after.
const FETCH_SHARE: u64 = 8;

/// The share of its memory a broker keeps files in: a quarter.
const SEGMENT_CACHE_SHARE: u64 = 4;

/// The longest one request to the broker's bucket may take.
const S3_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// One pulicat server of the pulicat role.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableConfig {
    /// Its virtual table is the table's name.
    pub pulicat: PulicatConfig,
    pub listen: Listen,
}

/// The broker role.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerRole {
    /// An advertised port of 0 stands for the port the listener bound.
    pub broker: BrokerConfig,
    /// Where the Kafka listener binds (port 0 picks a free port).
    pub listen: SocketAddr,
    /// `host:port` of the pulicat server of `cluster`, for a process without the pulicat role.
    pub cluster_addr: Option<String>,
    /// `host:port` of the pulicat server of `groups`, for a process without the pulicat role.
    pub groups_addr: Option<String>,
    /// The bucket the broker puts its files in, and how to reach it.
    pub bucket: String,
    pub s3: S3Endpoint,
}

/// What a process runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// One pulicat server per table; empty without the pulicat role.
    pub tables: Vec<TableConfig>,
    pub broker: Option<BrokerRole>,
}

/// A variable that is missing or does not parse.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError {
    pub variable: String,
    pub problem: String,
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.variable, self.problem)
    }
}

impl std::error::Error for ConfigError {}

fn error(variable: &str, problem: impl Display) -> ConfigError {
    ConfigError {
        variable: variable.to_owned(),
        problem: problem.to_string(),
    }
}

impl Config {
    /// Reads the variables above from `get`, such as `std::env::var`.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let roles = get("MANIFESTER_ROLES").unwrap_or_else(|| "broker,pulicat".to_owned());
        let roles = Roles::parse(&roles).map_err(|e| error("MANIFESTER_ROLES", e))?;
        let tables = TABLES.iter().filter(|_| roles.pulicat);
        let tables = tables
            .map(|name| table(name, &get))
            .collect::<Result<_, _>>()?;
        let broker = roles.broker.then(|| broker(&get, roles.pulicat));
        Ok(Self {
            tables,
            broker: broker.transpose()?,
        })
    }
}

/// The settings of the table `name`: `PULICAT_<NAME>_X` where it is set, else `PULICAT_X`. The
/// server of `groups` takes its listen addresses from `PULICAT_GROUPS_LISTEN` and
/// `PULICAT_GROUPS_ADMIN_LISTEN` alone, else its own ports.
fn table(name: &str, get: &impl Fn(&str) -> Option<String>) -> Result<TableConfig, ConfigError> {
    let own = |variable: &str| {
        variable.replacen("PULICAT_", &format!("PULICAT_{}_", name.to_uppercase()), 1)
    };
    let lookup = |variable: &str| match variable {
        "PULICAT_VIRTUAL_TABLE" => Some(name.to_owned()),
        "PULICAT_LISTEN" if name == GROUPS => {
            get(&own(variable)).or(Some(GROUPS_LISTEN.to_owned()))
        }
        "PULICAT_ADMIN_LISTEN" if name == GROUPS => {
            get(&own(variable)).or(Some(GROUPS_ADMIN_LISTEN.to_owned()))
        }
        _ => get(&own(variable)).or_else(|| get(variable)),
    };
    let named = |e: pulicat_server::config::ConfigError| error(&own(e.variable), e.problem);
    Ok(TableConfig {
        pulicat: PulicatConfig::from_lookup(lookup).map_err(named)?,
        listen: Listen::from_lookup(lookup).map_err(named)?,
    })
}

/// The value of `variable`, if it is set.
fn parsed<T: FromStr>(
    get: &impl Fn(&str) -> Option<String>,
    variable: &str,
) -> Result<Option<T>, ConfigError>
where
    T::Err: Display,
{
    get(variable)
        .map(|text| text.parse().map_err(|e| error(variable, e)))
        .transpose()
}

/// The milliseconds of `variable`, at least 1, or `default` when it is not set.
fn millis(
    get: &impl Fn(&str) -> Option<String>,
    variable: &str,
    default: Duration,
) -> Result<Duration, ConfigError> {
    let set: Option<NonZeroU64> = parsed(get, variable)?;
    Ok(set.map_or(default, |ms| Duration::from_millis(ms.get())))
}

fn broker(
    get: &impl Fn(&str) -> Option<String>,
    with_pulicat: bool,
) -> Result<BrokerRole, ConfigError> {
    let listen: SocketAddr =
        parsed(get, "MDS_KAFKA_LISTEN")?.unwrap_or(([0, 0, 0, 0], 9092).into());
    let advertised = get("MDS_KAFKA_ADVERTISED");
    let advertised = advertised.unwrap_or_else(|| format!("localhost:{}", listen.port()));
    let bad = |problem: String| error("MDS_KAFKA_ADVERTISED", problem);
    let (host, port) = advertised
        .rsplit_once(':')
        .ok_or_else(|| bad("is not host:port".to_owned()))?;
    let port = port
        .parse()
        .map_err(|e: std::num::ParseIntError| bad(e.to_string()))?;
    let node = parsed(get, "MDS_BROKER_ID")?.unwrap_or(0);
    if node < 0 {
        return Err(error("MDS_BROKER_ID", "must not be negative"));
    }
    let mut broker = BrokerConfig::new(NodeId(node), host.to_owned(), port);
    broker.zone = get("MDS_ZONE").map(Zone);
    broker.tls = TlsFiles::from_lookup(get).map_err(|(variable, why)| error(variable, why))?;
    broker.num_partitions = parsed(get, "MDS_NUM_PARTITIONS")?.unwrap_or(broker.num_partitions);
    if broker.num_partitions == 0 {
        return Err(error("MDS_NUM_PARTITIONS", "must be at least 1"));
    }
    broker.auto_create_topics =
        parsed(get, "MDS_AUTO_CREATE_TOPICS")?.unwrap_or(broker.auto_create_topics);
    broker.group.initial_rebalance_delay_ms = parsed(get, "MDS_GROUP_INITIAL_REBALANCE_DELAY_MS")?
        .unwrap_or(broker.group.initial_rebalance_delay_ms);
    for (variable, setting) in [
        (
            "MDS_GROUP_RETENTION_INTERVAL_MS",
            &mut broker.group_retention_interval,
        ),
        ("MDS_RETENTION_INTERVAL_MS", &mut broker.retention_interval),
        ("MDS_GC_DELAY_MS", &mut broker.gc_delay),
        ("MDS_ORPHAN_SWEEP_DELAY_MS", &mut broker.orphan_sweep_delay),
        ("MDS_PRODUCER_HISTORY_MS", &mut broker.producer_history),
    ] {
        *setting = millis(get, variable, *setting)?;
    }
    for (variable, delay) in [
        ("MDS_GC_DELAY_MS", broker.gc_delay),
        ("MDS_ORPHAN_SWEEP_DELAY_MS", broker.orphan_sweep_delay),
    ] {
        if delay < broker.producer_history {
            let problem = "must not be below MDS_PRODUCER_HISTORY_MS";
            return Err(error(variable, problem));
        }
    }
    broker.request_memory_bytes = match parsed(get, "MDS_REQUEST_MEMORY_BYTES")? {
        Some(bytes) => bytes,
        None => memory_share(read_file, REQUEST_SHARE),
    };
    broker.fetch_memory_bytes = match parsed(get, "MDS_FETCH_MEMORY_BYTES")? {
        Some(bytes) => bytes,
        None => memory_share(read_file, FETCH_SHARE),
    };
    broker.segment_cache_bytes = match parsed(get, "MDS_SEGMENT_CACHE_BYTES")? {
        Some(bytes) => bytes,
        None => memory_share(read_file, SEGMENT_CACHE_SHARE),
    };
    let addr = |variable: &str| {
        let addr = get(variable);
        if addr.is_none() && !with_pulicat {
            let problem = "is not set; a broker without the pulicat role needs it";
            return Err(error(variable, problem));
        }
        Ok(addr)
    };
    let cluster_addr = addr("MDS_CLUSTER_ADDR")?;
    let groups_addr = addr("MDS_GROUPS_ADDR")?;
    let bucket = get("MDS_S3_BUCKET");
    let bucket = bucket.ok_or_else(|| error("MDS_S3_BUCKET", "is not set"))?;
    let static_credentials = match (get("MDS_STATIC_ACCESS_KEY"), get("MDS_STATIC_SECRET_KEY")) {
        (Some(access_key), Some(secret_key)) => Some(StaticCredentials {
            access_key,
            secret_key,
        }),
        (None, None) => None,
        (Some(_), None) => return Err(error("MDS_STATIC_SECRET_KEY", "is not set")),
        (None, Some(_)) => return Err(error("MDS_STATIC_ACCESS_KEY", "is not set")),
    };
    let s3 = S3Endpoint {
        endpoint_url: get("MDS_S3_ENDPOINT"),
        region: get("MDS_AWS_REGION").unwrap_or_else(|| "us-east-1".to_owned()),
        request_timeout: S3_REQUEST_TIMEOUT,
        static_credentials,
    };
    Ok(BrokerRole {
        broker,
        listen,
        cluster_addr,
        groups_addr,
        bucket,
        s3,
    })
}

/// The text of the file at `path`, if it can be read.
fn read_file(path: &str) -> Option<String> {
    std::fs::read_to_string(path).ok()
}

/// `1 / share` of the memory the process may use, from the files `read` returns by path: the
/// limit of its cgroup (v2, else v1), no more than the machine's `MemTotal`, else 1 GiB.
pub fn memory_share(read: impl Fn(&str) -> Option<String>, share: u64) -> usize {
    let bytes = |path| read(path)?.trim().parse::<u64>().ok();
    let cgroup = bytes("/sys/fs/cgroup/memory.max")
        .or_else(|| bytes("/sys/fs/cgroup/memory/memory.limit_in_bytes"));
    let machine = read("/proc/meminfo").and_then(|text| mem_total(&text));
    let memory = match (cgroup, machine) {
        (Some(cgroup), Some(machine)) => cgroup.min(machine),
        (cgroup, machine) => cgroup.or(machine).unwrap_or(UNKNOWN_MEMORY),
    };
    usize::try_from(memory / share).unwrap_or(usize::MAX)
}

/// The `MemTotal` line of `/proc/meminfo`, in bytes.
fn mem_total(meminfo: &str) -> Option<u64> {
    let line = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lookup(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let vars: Vec<(String, String)> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |name| vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone())
    }

    fn with_pulicat(extra: &[(&str, &str)]) -> Result<Config, ConfigError> {
        let pulicat = [
            ("PULICAT_META_TABLE", "meta"),
            ("PULICAT_LOGLET_TABLE", "log-a"),
            ("MDS_S3_BUCKET", "files"),
        ];
        Config::from_lookup(lookup(&[&pulicat[..], extra].concat()))
    }

    #[test]
    fn both_roles_by_default() {
        let config = with_pulicat(&[]).unwrap();
        let [cluster, groups] = &config.tables[..] else {
            panic!("expected two tables, got {:?}", config.tables);
        };
        assert_eq!(cluster.pulicat.virtual_table.as_str(), "cluster");
        assert_eq!(cluster.listen.client, "0.0.0.0:50051".parse().unwrap());
        assert_eq!(groups.pulicat.virtual_table.as_str(), "groups");
        let role = config.broker.unwrap();
        let mut expected = BrokerConfig::new(NodeId(0), "localhost".to_owned(), 9092);
        expected.ready_timeout = role.broker.ready_timeout;
        expected.request_memory_bytes = role.broker.request_memory_bytes;
        expected.fetch_memory_bytes = role.broker.fetch_memory_bytes;
        expected.segment_cache_bytes = role.broker.segment_cache_bytes;
        assert_eq!(role.broker, expected);
        assert_eq!(role.listen, "0.0.0.0:9092".parse().unwrap());
        assert_eq!((role.cluster_addr, role.groups_addr), (None, None));
    }

    #[test]
    fn the_groups_table_does_not_listen_where_the_cluster_table_does() {
        let config = with_pulicat(&[]).unwrap();
        let groups = &config.tables[1];
        assert_eq!(groups.listen.client, "0.0.0.0:50053".parse().unwrap());
        assert_eq!(groups.listen.admin, "127.0.0.1:50054".parse().unwrap());
        assert_eq!(
            config.tables[0].listen.admin,
            "127.0.0.1:50052".parse().unwrap()
        );
        let common = with_pulicat(&[
            ("PULICAT_LISTEN", "127.0.0.1:7000"),
            ("PULICAT_ADMIN_LISTEN", "127.0.0.1:7001"),
        ])
        .unwrap();
        assert_eq!(
            common.tables[0].listen.client,
            "127.0.0.1:7000".parse().unwrap()
        );
        assert_eq!(common.tables[1].listen, groups.listen);
        let own = with_pulicat(&[
            ("PULICAT_GROUPS_LISTEN", "127.0.0.1:7100"),
            ("PULICAT_GROUPS_ADMIN_LISTEN", "127.0.0.1:7101"),
        ])
        .unwrap();
        assert_eq!(
            own.tables[1].listen.client,
            "127.0.0.1:7100".parse().unwrap()
        );
        assert_eq!(
            own.tables[1].listen.admin,
            "127.0.0.1:7101".parse().unwrap()
        );
        assert_eq!(own.tables[0].listen, config.tables[0].listen);
    }

    #[test]
    fn a_table_variable_wins_over_the_common_one() {
        let config = with_pulicat(&[
            ("PULICAT_CLUSTER_META_TABLE", "cluster-meta"),
            ("PULICAT_CLUSTER_LISTEN", "127.0.0.1:7000"),
            ("PULICAT_VIRTUAL_TABLE", "orders"),
        ])
        .unwrap();
        let table = &config.tables[0];
        assert_eq!(table.pulicat.virtual_table.as_str(), "cluster");
        assert_eq!(table.pulicat.meta_table.as_str(), "cluster-meta");
        assert_eq!(table.pulicat.first_loglet_table.as_str(), "log-a");
        assert_eq!(table.listen.client, "127.0.0.1:7000".parse().unwrap());
    }

    #[test]
    fn a_broker_alone_reads_its_variables_and_needs_the_address_of_each_table() {
        let broker = [
            ("MANIFESTER_ROLES", "broker"),
            ("MDS_BROKER_ID", "7"),
            ("MDS_KAFKA_LISTEN", "127.0.0.1:0"),
            ("MDS_KAFKA_ADVERTISED", "kafka.example:19092"),
            ("MDS_ZONE", "use1-az2"),
            ("MDS_NUM_PARTITIONS", "4"),
            ("MDS_AUTO_CREATE_TOPICS", "false"),
            ("MDS_S3_BUCKET", "files"),
        ];
        let err = Config::from_lookup(lookup(&broker)).unwrap_err();
        assert_eq!(err.variable, "MDS_CLUSTER_ADDR");
        let cluster = [&broker[..], &[("MDS_CLUSTER_ADDR", "pulicat:50051")]].concat();
        let err = Config::from_lookup(lookup(&cluster)).unwrap_err();
        assert_eq!(err.variable, "MDS_GROUPS_ADDR");
        let with_addr = [&cluster[..], &[("MDS_GROUPS_ADDR", "pulicat:50053")]].concat();
        let config = Config::from_lookup(lookup(&with_addr)).unwrap();
        assert!(config.tables.is_empty(), "{:?}", config.tables);
        let role = config.broker.unwrap();
        let b = &role.broker;
        assert_eq!(
            (b.node_id, b.zone.clone()),
            (NodeId(7), Some(Zone::from("use1-az2")))
        );
        assert_eq!(
            (b.advertised_host.as_str(), b.advertised_port),
            ("kafka.example", 19092)
        );
        assert_eq!((b.num_partitions, b.auto_create_topics), (4, false));
        assert_eq!(role.listen, "127.0.0.1:0".parse().unwrap());
        assert_eq!(role.cluster_addr.as_deref(), Some("pulicat:50051"));
        assert_eq!(role.groups_addr.as_deref(), Some("pulicat:50053"));
    }

    #[test]
    fn the_broker_reads_where_its_bucket_is() {
        let role = with_pulicat(&[]).unwrap().broker.unwrap();
        let aws = S3Endpoint {
            endpoint_url: None,
            region: "us-east-1".to_owned(),
            request_timeout: Duration::from_secs(5),
            static_credentials: None,
        };
        assert_eq!((role.bucket.as_str(), &role.s3), ("files", &aws));
        let local = with_pulicat(&[
            ("MDS_S3_ENDPOINT", "http://localhost:8333"),
            ("MDS_AWS_REGION", "eu-west-1"),
            ("MDS_STATIC_ACCESS_KEY", "id"),
            ("MDS_STATIC_SECRET_KEY", "secret"),
        ]);
        let s3 = local.unwrap().broker.unwrap().s3;
        let keys = StaticCredentials {
            access_key: "id".to_owned(),
            secret_key: "secret".to_owned(),
        };
        assert_eq!(s3.endpoint_url.as_deref(), Some("http://localhost:8333"));
        assert_eq!(
            (s3.region.as_str(), s3.static_credentials),
            ("eu-west-1", Some(keys))
        );
        let no_bucket = [
            ("PULICAT_META_TABLE", "meta"),
            ("PULICAT_LOGLET_TABLE", "log-a"),
        ];
        let err = Config::from_lookup(lookup(&no_bucket)).unwrap_err();
        assert_eq!(err.variable, "MDS_S3_BUCKET");
        for (set, missing) in [
            ("MDS_STATIC_ACCESS_KEY", "MDS_STATIC_SECRET_KEY"),
            ("MDS_STATIC_SECRET_KEY", "MDS_STATIC_ACCESS_KEY"),
        ] {
            let err = with_pulicat(&[(set, "x")]).unwrap_err();
            assert_eq!(err.variable, missing);
        }
    }

    #[test]
    fn the_advertised_port_defaults_to_the_listen_port() {
        let config = with_pulicat(&[("MDS_KAFKA_LISTEN", "0.0.0.0:9093")]).unwrap();
        let broker = config.broker.unwrap().broker;
        assert_eq!(
            (broker.advertised_host.as_str(), broker.advertised_port),
            ("localhost", 9093)
        );
    }

    #[test]
    fn pulicat_alone_ignores_the_broker_variables() {
        let config = with_pulicat(&[("MANIFESTER_ROLES", "pulicat"), ("MDS_BROKER_ID", "x")]);
        let config = config.unwrap();
        assert!(config.broker.is_none());
        assert_eq!(config.tables.len(), 2);
    }

    fn tls_of(vars: &[(&str, &str)]) -> Result<Option<TlsFiles>, String> {
        let config = with_pulicat(vars).map_err(|e| e.variable)?;
        Ok(config.broker.unwrap().broker.tls)
    }

    const CERT: (&str, &str) = ("MDS_KAFKA_TLS_CERT", "cert.pem");
    const KEY: (&str, &str) = ("MDS_KAFKA_TLS_KEY", "key.pem");
    const PASSPHRASE: (&str, &str) = ("MDS_KAFKA_TLS_KEY_PASSPHRASE_FILE", "passphrase");

    fn files_of(key_passphrase: Option<&str>) -> TlsFiles {
        TlsFiles {
            cert: CERT.1.into(),
            key: KEY.1.into(),
            key_passphrase: key_passphrase.map(Into::into),
        }
    }

    #[test]
    fn the_broker_serves_tls_with_both_files_and_not_without_them() {
        assert_eq!(tls_of(&[]), Ok(None));
        assert_eq!(tls_of(&[CERT, KEY]), Ok(Some(files_of(None))));
    }

    #[test]
    fn one_tls_file_without_the_other_names_the_missing_variable() {
        assert_eq!(tls_of(&[CERT]), Err(KEY.0.to_owned()));
        assert_eq!(tls_of(&[KEY]), Err(CERT.0.to_owned()));
    }

    #[test]
    fn the_passphrase_file_is_carried_and_needs_a_key() {
        let carried = Ok(Some(files_of(Some(PASSPHRASE.1))));
        assert_eq!(tls_of(&[CERT, KEY, PASSPHRASE]), carried);
        assert_eq!(tls_of(&[PASSPHRASE]), Err(KEY.0.to_owned()));
        assert_eq!(tls_of(&[CERT, PASSPHRASE]), Err(KEY.0.to_owned()));
    }

    /// A reader of files that holds these.
    fn files(found: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        lookup(found)
    }

    #[test]
    fn requests_take_an_eighth_of_the_memory_the_process_may_use() {
        let v2 = "/sys/fs/cgroup/memory.max";
        let v1 = "/sys/fs/cgroup/memory/memory.limit_in_bytes";
        let meminfo = "/proc/meminfo";
        let machine = "MemTotal:       16384000 kB\nMemFree:         1000 kB\n";
        let cases = [
            (
                "cgroup v2",
                vec![(v2, "4294967296\n"), (meminfo, machine)],
                1 << 29,
            ),
            (
                "v2 without a limit",
                vec![(v2, "max\n"), (meminfo, machine)],
                2_097_152_000,
            ),
            (
                "v2 without a limit, then v1",
                vec![(v2, "max\n"), (v1, "2147483648\n"), (meminfo, machine)],
                1 << 28,
            ),
            (
                "v1 without a limit",
                vec![(v1, "9223372036854771712\n"), (meminfo, machine)],
                2_097_152_000,
            ),
            (
                "a limit above the machine",
                vec![(v2, "99999999999999\n"), (meminfo, machine)],
                2_097_152_000,
            ),
            ("the machine alone", vec![(meminfo, machine)], 2_097_152_000),
            ("nothing known", vec![(meminfo, "MemFree: 5 kB\n")], 1 << 27),
        ];
        for (what, found, expected) in cases {
            assert_eq!(
                memory_share(files(&found), REQUEST_SHARE),
                expected,
                "{what}"
            );
        }
    }

    #[test]
    fn the_request_memory_variable_wins() {
        let set = with_pulicat(&[("MDS_REQUEST_MEMORY_BYTES", "12345")]).unwrap();
        assert_eq!(set.broker.unwrap().broker.request_memory_bytes, 12345);
        let err = with_pulicat(&[("MDS_REQUEST_MEMORY_BYTES", "lots")]).unwrap_err();
        assert_eq!(err.variable, "MDS_REQUEST_MEMORY_BYTES");
    }

    #[test]
    fn the_initial_rebalance_delay_variable_wins_and_zero_is_allowed() {
        let set = with_pulicat(&[("MDS_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")]).unwrap();
        assert_eq!(
            set.broker.unwrap().broker.group.initial_rebalance_delay_ms,
            0
        );
        let set = with_pulicat(&[]).unwrap();
        let default = set.broker.unwrap().broker.group.initial_rebalance_delay_ms;
        assert_eq!(default, 3_000);
        let err = with_pulicat(&[("MDS_GROUP_INITIAL_REBALANCE_DELAY_MS", "soon")]).unwrap_err();
        assert_eq!(err.variable, "MDS_GROUP_INITIAL_REBALANCE_DELAY_MS");
    }

    #[test]
    fn the_times_of_the_background_jobs_are_read_in_milliseconds_and_have_defaults() {
        let times = |vars: &[(&str, &str)]| {
            let broker = with_pulicat(vars).unwrap().broker.unwrap().broker;
            [
                broker.group_retention_interval,
                broker.retention_interval,
                broker.gc_delay,
                broker.orphan_sweep_delay,
                broker.producer_history,
            ]
            .map(|time| time.as_millis())
        };
        assert_eq!(times(&[]), [600_000, 300_000, 600_000, 3_600_000, 300_000]);
        let set = [
            ("MDS_GROUP_RETENTION_INTERVAL_MS", "1"),
            ("MDS_RETENTION_INTERVAL_MS", "20000"),
            ("MDS_GC_DELAY_MS", "110000"),
            ("MDS_ORPHAN_SWEEP_DELAY_MS", "120000"),
            ("MDS_PRODUCER_HISTORY_MS", "110000"),
        ];
        assert_eq!(times(&set), [1, 20_000, 110_000, 120_000, 110_000]);
        for (name, _) in set {
            for value in ["0", "-1", "5s"] {
                let err = with_pulicat(&[(name, value)]).unwrap_err();
                assert_eq!(err.variable, name, "for {name}={value}: {err}");
            }
        }
    }

    #[test]
    fn a_delay_below_the_producer_history_is_refused() {
        let (gc, sweep) = ("MDS_GC_DELAY_MS", "MDS_ORPHAN_SWEEP_DELAY_MS");
        let long = [("MDS_PRODUCER_HISTORY_MS", "600001")];
        let longer = [(gc, "3600001"), ("MDS_PRODUCER_HISTORY_MS", "3600001")];
        for (vars, short) in [
            (&[(gc, "299999")][..], gc),
            (&long, gc),
            (&[(sweep, "299999")], sweep),
            (&longer, sweep),
        ] {
            let err = with_pulicat(vars).unwrap_err();
            assert_eq!(err.variable, short, "for {vars:?}: {err}");
        }
        for delay in [gc, sweep] {
            let equal = with_pulicat(&[(delay, "300000")]);
            assert!(equal.is_ok(), "{equal:?}");
        }
    }

    #[test]
    fn the_fetch_memory_variable_wins_and_by_default_is_an_eighth_of_the_memory() {
        let set = with_pulicat(&[("MDS_FETCH_MEMORY_BYTES", "4321")]).unwrap();
        assert_eq!(set.broker.unwrap().broker.fetch_memory_bytes, 4321);
        let err = with_pulicat(&[("MDS_FETCH_MEMORY_BYTES", "lots")]).unwrap_err();
        assert_eq!(err.variable, "MDS_FETCH_MEMORY_BYTES");
    }

    #[test]
    fn the_segment_cache_variable_wins_and_by_default_is_a_quarter_of_the_memory() {
        let set = with_pulicat(&[("MDS_SEGMENT_CACHE_BYTES", "777")]).unwrap();
        assert_eq!(set.broker.unwrap().broker.segment_cache_bytes, 777);
        let err = with_pulicat(&[("MDS_SEGMENT_CACHE_BYTES", "lots")]).unwrap_err();
        assert_eq!(err.variable, "MDS_SEGMENT_CACHE_BYTES");
        let machine = [("/proc/meminfo", "MemTotal: 2048000 kB\n")];
        let share = memory_share(files(&machine), SEGMENT_CACHE_SHARE);
        assert_eq!(share, 524_288_000);
    }

    #[test]
    fn errors_name_the_variable() {
        for (name, value) in [
            ("MANIFESTER_ROLES", "bogus"),
            ("MDS_BROKER_ID", "x"),
            ("MDS_BROKER_ID", "-1"),
            ("MDS_KAFKA_LISTEN", "nowhere"),
            ("MDS_KAFKA_ADVERTISED", "no-port"),
            ("MDS_NUM_PARTITIONS", "0"),
            ("MDS_AUTO_CREATE_TOPICS", "yes"),
            ("PULICAT_CLUSTER_LISTEN", "nowhere"),
        ] {
            let err = with_pulicat(&[(name, value)]).unwrap_err();
            assert_eq!(err.variable, name, "for {name}={value}: {err}");
        }
        let missing = Config::from_lookup(lookup(&[])).unwrap_err();
        assert_eq!(missing.variable, "PULICAT_CLUSTER_META_TABLE");
    }
}
