//! Kafka 3.9.1's broker configs at their defaults, which a broker describes itself with. The rows
//! live in `broker_configs.tsv` beside this file.
use crate::configs::ConfigKind;

/// The data file: name, type, `read-only` or `dynamic`, and the default or `null`, tab-separated,
/// sorted by name. Lines that start with `#` are comments.
const ROWS: &str = include_str!("broker_configs.tsv");

/// One broker config.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BrokerConfigDef {
    pub name: &'static str,
    pub kind: ConfigKind,
    /// Kafka 3.9.1 cannot change it while the broker runs.
    pub read_only: bool,
    /// `None` when Kafka 3.9.1 has no default.
    pub default: Option<&'static str>,
}

/// Every broker config, sorted by name.
///
/// # Panics
/// When a row of the data file does not parse, which a test rules out.
pub fn broker_configs() -> impl Iterator<Item = BrokerConfigDef> {
    let rows = ROWS.lines().filter(|row| !row.starts_with('#'));
    rows.map(|row| {
        parsed(row).unwrap_or_else(|| panic!("a broker config row does not parse: {row}"))
    })
}

fn parsed(row: &'static str) -> Option<BrokerConfigDef> {
    let columns: Vec<&str> = row.split('\t').collect();
    let [name, kind, access, default] = columns[..] else {
        return None;
    };
    let read_only = match access {
        "read-only" => true,
        "dynamic" => false,
        _ => return None,
    };
    Some(BrokerConfigDef {
        name,
        kind: ConfigKind::named(kind)?,
        read_only,
        default: (default != "null").then_some(default),
    })
}
