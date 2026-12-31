//! The 36 topic configs of Kafka 3.9.1: names, defaults and what the broker does with each, and
//! the overrides a topic stores.
use std::collections::BTreeMap;
use std::fmt;

/// What the broker does with a config.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigClass {
    /// The broker acts on it now.
    Applied,
    /// Stored and described now; it takes effect when compaction is built.
    AppliedWithCompaction,
    /// Stored and described, and nothing else.
    NoEffect,
}

/// The value type Kafka gives a config, numbered as DescribeConfigs numbers it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i8)]
pub enum ConfigKind {
    Boolean = 1,
    String = 2,
    Int = 3,
    Short = 4,
    Long = 5,
    Double = 6,
    /// A comma-separated list; the only kind that `Append` and `Subtract` apply to.
    List = 7,
    Class = 8,
    /// Described without its value.
    Password = 9,
}

impl ConfigKind {
    /// The kind Kafka names `name`, in capitals, as in `LONG`.
    pub(crate) fn named(name: &str) -> Option<Self> {
        let kinds = [
            Self::Boolean,
            Self::String,
            Self::Int,
            Self::Short,
            Self::Long,
            Self::Double,
            Self::List,
            Self::Class,
            Self::Password,
        ];
        kinds
            .into_iter()
            .find(|kind| format!("{kind:?}").to_uppercase() == name)
    }
}

/// One topic config.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConfigDef {
    pub name: &'static str,
    /// The text DescribeConfigs shows when the topic has no override. Empty for an empty list.
    pub default: &'static str,
    pub kind: ConfigKind,
    pub class: ConfigClass,
    /// The broker config whose default DescribeConfigs names as this config's synonym, when the
    /// topic has no override. Empty when Kafka 3.9.1 names none.
    pub synonym: &'static str,
}

use ConfigClass as C;
use ConfigKind as K;

const fn def(
    name: &'static str,
    default: &'static str,
    kind: ConfigKind,
    class: ConfigClass,
    synonym: &'static str,
) -> ConfigDef {
    ConfigDef {
        name,
        default,
        kind,
        class,
        synonym,
    }
}

/// Every topic config, sorted by name. Equal to Table 3 of `docs/kafka/compatibility.md`.
#[rustfmt::skip]
pub const TOPIC_CONFIGS: &[ConfigDef] = &[
    def("cleanup.policy", "delete", K::List, C::Applied, "log.cleanup.policy"),
    def("compression.gzip.level", "-1", K::Int, C::NoEffect, "compression.gzip.level"),
    def("compression.lz4.level", "9", K::Int, C::NoEffect, "compression.lz4.level"),
    def("compression.type", "producer", K::String, C::NoEffect, "compression.type"),
    def("compression.zstd.level", "3", K::Int, C::NoEffect, "compression.zstd.level"),
    def("delete.retention.ms", "86400000", K::Long, C::AppliedWithCompaction, "log.cleaner.delete.retention.ms"),
    def("file.delete.delay.ms", "60000", K::Long, C::NoEffect, "log.segment.delete.delay.ms"),
    def("flush.messages", "9223372036854775807", K::Long, C::NoEffect, "log.flush.interval.messages"),
    def("flush.ms", "9223372036854775807", K::Long, C::NoEffect, ""),
    def("follower.replication.throttled.replicas", "", K::List, C::NoEffect, ""),
    def("index.interval.bytes", "4096", K::Int, C::NoEffect, "log.index.interval.bytes"),
    def("leader.replication.throttled.replicas", "", K::List, C::NoEffect, ""),
    def("local.retention.bytes", "-2", K::Long, C::NoEffect, "log.local.retention.bytes"),
    def("local.retention.ms", "-2", K::Long, C::NoEffect, "log.local.retention.ms"),
    def("max.compaction.lag.ms", "9223372036854775807", K::Long, C::AppliedWithCompaction, "log.cleaner.max.compaction.lag.ms"),
    def("max.message.bytes", "1048588", K::Int, C::Applied, "message.max.bytes"),
    def("message.downconversion.enable", "true", K::Boolean, C::NoEffect, "log.message.downconversion.enable"),
    def("message.format.version", "3.0-IV1", K::String, C::NoEffect, "log.message.format.version"),
    def("message.timestamp.after.max.ms", "9223372036854775807", K::Long, C::Applied, "log.message.timestamp.after.max.ms"),
    def("message.timestamp.before.max.ms", "9223372036854775807", K::Long, C::Applied, "log.message.timestamp.before.max.ms"),
    def("message.timestamp.difference.max.ms", "9223372036854775807", K::Long, C::Applied, "log.message.timestamp.difference.max.ms"),
    def("message.timestamp.type", "CreateTime", K::String, C::Applied, "log.message.timestamp.type"),
    def("min.cleanable.dirty.ratio", "0.5", K::Double, C::AppliedWithCompaction, "log.cleaner.min.cleanable.ratio"),
    def("min.compaction.lag.ms", "0", K::Long, C::AppliedWithCompaction, "log.cleaner.min.compaction.lag.ms"),
    def("min.insync.replicas", "1", K::Int, C::NoEffect, "min.insync.replicas"),
    def("preallocate", "false", K::Boolean, C::NoEffect, "log.preallocate"),
    def("remote.log.copy.disable", "false", K::Boolean, C::NoEffect, ""),
    def("remote.log.delete.on.disable", "false", K::Boolean, C::NoEffect, ""),
    def("remote.storage.enable", "false", K::Boolean, C::NoEffect, ""),
    def("retention.bytes", "-1", K::Long, C::Applied, "log.retention.bytes"),
    def("retention.ms", "604800000", K::Long, C::Applied, ""),
    def("segment.bytes", "1073741824", K::Int, C::NoEffect, "log.segment.bytes"),
    def("segment.index.bytes", "10485760", K::Int, C::NoEffect, "log.index.size.max.bytes"),
    def("segment.jitter.ms", "0", K::Long, C::NoEffect, ""),
    def("segment.ms", "604800000", K::Long, C::NoEffect, ""),
    def("unclean.leader.election.enable", "false", K::Boolean, C::NoEffect, "unclean.leader.election.enable"),
];

/// The documentation of each topic config: name and text, tab-separated, sorted by name.
const DOCUMENTATION: &str = include_str!("topic_config_docs.tsv");

impl ConfigDef {
    /// Kafka 3.9.1's documentation of this config.
    pub fn documentation(&self) -> &'static str {
        let mut rows = DOCUMENTATION.lines();
        let text = rows.find_map(|row| row.strip_prefix(self.name)?.strip_prefix('\t'));
        text.unwrap_or_default()
    }
}

/// The config named `name`, if it is one of [`TOPIC_CONFIGS`].
pub fn config_def(name: &str) -> Option<&'static ConfigDef> {
    TOPIC_CONFIGS.iter().find(|config| config.name == name)
}

/// Why a config change is refused. Each of these answers INVALID_CONFIG, and its text is Kafka
/// 3.9.1's message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigError {
    /// The name is not one of [`TOPIC_CONFIGS`].
    UnknownName(String),
    /// The value does not parse as the config's kind, or is out of its range.
    InvalidValue {
        name: String,
        value: String,
        reason: String,
    },
    /// `Append` or `Subtract`, named `op` in capitals, on a config that is not a list or not known.
    NotAList { name: String, op: &'static str },
    /// The minimum compaction lag is above the maximum.
    LagConflict { min: i64, max: i64 },
    /// `remote.storage.enable` is true, and tiered storage is off.
    RemoteStorage,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownName(name) => write!(f, "Unknown topic config name: {name}"),
            Self::InvalidValue {
                name,
                value,
                reason,
            } => write!(
                f,
                "Invalid value {value} for configuration {name}: {reason}"
            ),
            Self::NotAList { name, op } => {
                write!(f, "Can't {op} to key {name} because its type is not LIST.")
            }
            Self::LagConflict { min, max } => write!(
                f,
                "conflict topic config setting min.compaction.lag.ms ({min}) > \
                 max.compaction.lag.ms ({max})"
            ),
            Self::RemoteStorage => f.write_str(
                "Tiered Storage functionality is disabled in the broker. Topic cannot be \
                 configured with remote log storage.",
            ),
        }
    }
}

impl std::error::Error for ConfigError {}

/// One change to one config, as IncrementalAlterConfigs names them. AlterConfigs is a `Set` of
/// every config it lists and a `Reset` of every other.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigChange {
    Set(String),
    /// Removes the override, so the default shows again.
    Reset,
    /// Adds the items to a list config, keeping the ones it has.
    Append(String),
    /// Removes the items from a list config.
    Subtract(String),
}

/// A config as DescribeConfigs shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescribedConfig {
    pub def: &'static ConfigDef,
    pub value: String,
    /// Whether the topic overrides the default.
    pub is_override: bool,
}

/// The configs a topic sets itself, by name. Every name is one of [`TOPIC_CONFIGS`] and every
/// value is valid for its kind.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConfigOverrides(BTreeMap<String, String>);

impl ConfigOverrides {
    /// Checks each `(name, value)` and keeps it. A value equal to the default is still an
    /// override.
    ///
    /// # Errors
    /// An unknown name, else the first invalid value, else the compaction lags.
    pub fn from_entries(
        entries: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, ConfigError> {
        let set = entries
            .into_iter()
            .map(|(name, value)| (name, ConfigChange::Set(value)));
        Self::default().with_changes(&set.collect::<Vec<_>>())
    }

    /// Checks the one rule that joins two configs: the minimum compaction lag is not above the
    /// maximum.
    fn checked(overrides: BTreeMap<String, String>) -> Result<Self, ConfigError> {
        let lag = |name: &str, default| {
            let set = overrides
                .get(name)
                .and_then(|value| value.trim().parse().ok());
            set.unwrap_or(default)
        };
        let (min, max) = (
            lag("min.compaction.lag.ms", 0),
            lag("max.compaction.lag.ms", i64::MAX),
        );
        if min > max {
            return Err(ConfigError::LagConflict { min, max });
        }
        Ok(Self(overrides))
    }

    /// Applies `changes` in order and returns the result; `self` is unchanged. `Append` and
    /// `Subtract` start from the default when there is no override; `Append` adds only the items
    /// not there and `Subtract` removes the first of each item there. Resetting a config that is
    /// not set, or not known, changes nothing.
    ///
    /// # Errors
    /// Checked as Kafka 3.9.1 checks, in this order: `Append` or `Subtract` on a config that is
    /// not a list, then an unknown name, then each value set, then the compaction lags. Nothing is
    /// applied.
    pub fn with_changes(
        &self,
        changes: &[(String, ConfigChange)],
    ) -> Result<ConfigOverrides, ConfigError> {
        let mut overrides = self.0.clone();
        let mut set = Vec::new();
        for (name, change) in changes {
            let value = match change {
                ConfigChange::Reset => {
                    overrides.remove(name);
                    continue;
                }
                ConfigChange::Set(value) => value.clone(),
                ConfigChange::Append(items) | ConfigChange::Subtract(items) => {
                    let append = matches!(change, ConfigChange::Append(_));
                    let Some(def) = config_def(name).filter(|def| def.kind == ConfigKind::List)
                    else {
                        let op = if append { "APPEND" } else { "SUBTRACT" };
                        let name = name.clone();
                        return Err(ConfigError::NotAList { name, op });
                    };
                    let current = overrides.get(name).map_or(def.default, String::as_str);
                    edited(current, items, append)
                }
            };
            overrides.insert(name.clone(), value);
            set.push(name);
        }
        let known = set
            .iter()
            .map(|name| config_def(name).ok_or_else(|| ConfigError::UnknownName((*name).clone())));
        for def in known.collect::<Result<Vec<_>, _>>()? {
            if let Some(value) = overrides.get(def.name) {
                check(def, value)?;
            }
        }
        Self::checked(overrides)
    }

    /// These overrides, unless they turn remote storage on, which a broker with tiered storage
    /// off refuses. Creates and alters check this; a stored topic is read without it.
    ///
    /// # Errors
    /// Remote storage on.
    pub fn without_remote_storage(self) -> Result<Self, ConfigError> {
        let on = self.get("remote.storage.enable");
        if on.is_some_and(|value| value.trim().eq_ignore_ascii_case("true")) {
            return Err(ConfigError::RemoteStorage);
        }
        Ok(self)
    }

    /// All 36 configs, sorted by name, with the default filled in where there is no override.
    pub fn described(&self) -> Vec<DescribedConfig> {
        let describe = |def: &'static ConfigDef| {
            let set = self.get(def.name);
            let value = set.unwrap_or(def.default).to_owned();
            DescribedConfig {
                def,
                value,
                is_override: set.is_some(),
            }
        };
        TOPIC_CONFIGS.iter().map(describe).collect()
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    /// The value that applies: the override, else the default, without the blanks around it.
    pub(crate) fn value(&self, name: &str) -> &str {
        let default = || config_def(name).map(|def| def.default);
        self.get(name).or_else(default).unwrap_or_default().trim()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
    }
}

/// The list `current` with each of `items` appended if it is not there, or with the first of
/// each removed. Empty items of `current` are dropped, as Kafka drops them.
fn edited(current: &str, items: &str, append: bool) -> String {
    let mut list: Vec<&str> = current.split(',').filter(|item| !item.is_empty()).collect();
    for item in items.split(',') {
        match list.iter().position(|kept| *kept == item) {
            None if append => list.push(item),
            Some(at) if !append => {
                list.remove(at);
            }
            _ => {}
        }
    }
    list.join(",")
}

/// The choices of the configs that have a fixed set of values.
const ONE_OF: &[(&str, &[&str])] = &[
    ("cleanup.policy", &["compact", "delete"]),
    (
        "compression.type",
        &["uncompressed", "zstd", "lz4", "snappy", "gzip", "producer"],
    ),
    ("message.timestamp.type", &["CreateTime", "LogAppendTime"]),
];

/// Checks `value` as Kafka 3.9.1 checks the config `def`: blanks around the value and around
/// list items are ignored, then the kind is parsed and the range or the choices checked.
fn check(def: &ConfigDef, value: &str) -> Result<(), ConfigError> {
    let text = value.trim();
    let parts: Vec<&str> = match def.kind {
        ConfigKind::List if text.is_empty() => Vec::new(),
        ConfigKind::List => text.split(',').map(str::trim).collect(),
        _ => vec![text],
    };
    let refusal = match def.kind {
        ConfigKind::Boolean
            if !["true", "false"]
                .iter()
                .any(|b| text.eq_ignore_ascii_case(b)) =>
        {
            Some((
                text.to_owned(),
                "Expected value to be either true or false".to_owned(),
            ))
        }
        ConfigKind::Int | ConfigKind::Long | ConfigKind::Double => number(def, text)
            .err()
            .map(|reason| (text.to_owned(), reason)),
        ConfigKind::String | ConfigKind::List => choice(def.name, &parts),
        ConfigKind::Boolean | ConfigKind::Short | ConfigKind::Class | ConfigKind::Password => None,
    };
    refusal.map_or(Ok(()), |(value, reason)| {
        let name = def.name.to_owned();
        Err(ConfigError::InvalidValue {
            name,
            value,
            reason,
        })
    })
}

/// Checks a number: that it parses as its kind, then its range.
fn number(def: &ConfigDef, text: &str) -> Result<(), String> {
    let not_a_number = || {
        format!(
            "Not a number of type {}",
            format!("{:?}", def.kind).to_uppercase()
        )
    };
    if def.kind == ConfigKind::Double {
        let ratio: f64 = text.parse().map_err(|_| not_a_number())?;
        return match ratio {
            r if r < 0.0 => Err("Value must be at least 0".to_owned()),
            r if r > 1.0 => Err("Value must be no more than 1".to_owned()),
            _ => Ok(()),
        };
    }
    let n: i64 = match def.kind {
        ConfigKind::Int => text.parse::<i32>().map(i64::from).ok(),
        _ => text.parse().ok(),
    }
    .ok_or_else(not_a_number)?;
    let (min, max) = match def.name {
        "compression.gzip.level" if n == -1 => return Ok(()),
        "compression.gzip.level" if !(1..=9).contains(&n) => {
            return Err("Value must be between 1 and 9 or equal to -1".to_owned());
        }
        "retention.bytes" | "compression.gzip.level" => (i64::MIN, i64::MAX),
        "segment.bytes" => (14, i64::MAX),
        "segment.index.bytes" => (4, i64::MAX),
        "segment.ms" | "flush.messages" | "max.compaction.lag.ms" | "min.insync.replicas" => {
            (1, i64::MAX)
        }
        "retention.ms" => (-1, i64::MAX),
        "local.retention.ms" | "local.retention.bytes" => (-2, i64::MAX),
        "compression.lz4.level" => (1, 17),
        "compression.zstd.level" => (-131_072, 22),
        _ => (0, i64::MAX),
    };
    match n {
        n if n < min => Err(format!("Value must be at least {min}")),
        n if n > max => Err(format!("Value must be no more than {max}")),
        _ => Ok(()),
    }
}

/// Checks a string or a list config whose values Kafka restricts; the refused text and why.
fn choice(name: &str, parts: &[&str]) -> Option<(String, String)> {
    if name.ends_with(".throttled.replicas") {
        let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
        let replica = |p: &&str| {
            p.is_empty()
                || p.split_once(':')
                    .is_some_and(|(a, b)| digits(a) && digits(b))
        };
        let valid = parts == ["*"] || parts.iter().all(replica);
        let format = "[partitionId]:[brokerId],[partitionId]:[brokerId],...";
        let why = format!(
            "{name} must be the literal '*' or a list of replicas in the following format: {format}"
        );
        return (!valid).then(|| (format!("[{}]", parts.join(", ")), why));
    }
    if name == "message.format.version" {
        let why = format!("Version {} is not a valid version", parts[0]);
        return (!is_version(parts[0])).then(|| (parts[0].to_owned(), why));
    }
    let (_, allowed) = ONE_OF.iter().find(|(config, _)| *config == name)?;
    let refused = parts.iter().find(|part| !allowed.contains(part))?;
    Some((
        (*refused).to_owned(),
        format!("String must be one of: {}", allowed.join(", ")),
    ))
}

/// Whether `text` names a message format version as Kafka 3.9.1 reads one: a release, `0.x.y` or
/// `x.y`, with parts past those ignored, or a release with `-IVn` where n is below the count of
/// that release's versions.
fn is_version(text: &str) -> bool {
    #[rustfmt::skip]
    const RELEASES: &[(&str, u8)] = &[
        ("0.8.0", 0), ("0.8.1", 0), ("0.8.2", 0), ("0.9.0", 0), ("0.10.0", 2), ("0.10.1", 3),
        ("0.10.2", 1), ("0.11.0", 3), ("1.0", 1), ("1.1", 1), ("2.0", 2), ("2.1", 3), ("2.2", 2),
        ("2.3", 2), ("2.4", 2), ("2.5", 1), ("2.6", 1), ("2.7", 3), ("2.8", 2), ("3.0", 2),
        ("3.1", 1), ("3.2", 1), ("3.3", 4), ("3.4", 1), ("3.5", 3), ("3.6", 3), ("3.7", 5),
        ("3.8", 1), ("3.9", 1),
    ];
    let parts: Vec<&str> = text.split('.').collect();
    let kept = if text.starts_with("0.") { 3 } else { 2 };
    let key = parts[..parts.len().min(kept)].join(".");
    let (release, iv) = key
        .split_once("-IV")
        .map_or((key.as_str(), None), |(r, n)| (r, Some(n)));
    let known = |n: &str, count| n.parse::<u8>().is_ok_and(|n| n < count);
    RELEASES
        .iter()
        .any(|&(name, count)| name == release && iv.is_none_or(|n| known(n, count)))
}
