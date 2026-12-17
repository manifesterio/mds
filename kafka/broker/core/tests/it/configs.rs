//! Config overrides as `CreateTopics` and the alter APIs take them, checked as Kafka 3.9.1 checks
//! them, and the broker configs a broker describes itself with: the values and messages below are
//! what a 3.9.1 broker answered.
use mds_kafka_broker_core::broker_configs::broker_configs;
use mds_kafka_broker_core::configs::{ConfigChange, ConfigKind, ConfigOverrides, TOPIC_CONFIGS};

fn entries(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

#[test]
fn values_kafka_accepts_are_kept_as_given() {
    let accepted = [
        ("retention.ms", "-1"),
        ("retention.ms", " 5 "),
        ("retention.bytes", "-5"),
        ("segment.bytes", "14"),
        ("segment.index.bytes", "4"),
        ("cleanup.policy", "compact,delete"),
        ("cleanup.policy", "compact, delete"),
        ("cleanup.policy", ""),
        ("compression.type", " gzip"),
        ("compression.gzip.level", "-1"),
        ("compression.zstd.level", "-131072"),
        ("min.cleanable.dirty.ratio", "1e-1"),
        ("message.timestamp.type", "LogAppendTime"),
        ("preallocate", "TRUE"),
        ("preallocate", " true "),
        ("message.format.version", "2.8"),
        ("message.format.version", "3.9-IV0"),
        ("message.format.version", "0.10.0-IV1"),
        ("message.format.version", "3.0.1"),
        ("message.format.version", "0.11.0.0"),
        ("leader.replication.throttled.replicas", "*"),
        ("leader.replication.throttled.replicas", "0:1,1:1"),
        ("follower.replication.throttled.replicas", ""),
        ("remote.storage.enable", "true"),
        ("unclean.leader.election.enable", "true"),
    ];
    for (name, value) in accepted {
        let overrides = ConfigOverrides::from_entries(entries(&[(name, value)]))
            .unwrap_or_else(|e| panic!("{name}={value:?} was refused: {e}"));
        assert_eq!(overrides.get(name), Some(value));
    }
}

/// Checks that each `(name, value, reason)` is refused with Kafka's message for an invalid value.
#[track_caller]
fn refused(rows: &[(&str, &str, &str)]) {
    for (name, value, reason) in rows {
        let outcome = ConfigOverrides::from_entries(entries(&[(name, value)]));
        let refusal = outcome.map(|_| ()).map_err(|e| e.to_string());
        let message = format!("Invalid value {value} for configuration {name}: {reason}");
        assert_eq!(refusal, Err(message), "{name}={value:?}");
    }
}

#[test]
fn an_unknown_name_is_refused() {
    let outcome = ConfigOverrides::from_entries(entries(&[("no.such.config", "1")]));
    let refusal = outcome.map(|_| ()).map_err(|e| e.to_string());
    assert_eq!(
        refusal,
        Err("Unknown topic config name: no.such.config".to_owned())
    );
}

#[test]
fn remote_storage_is_refused_for_a_change_but_a_stored_value_still_reads() {
    let tiering = "Tiered Storage functionality is disabled in the broker. Topic cannot be \
                   configured with remote log storage.";
    for value in ["true", "TRUE", " true "] {
        let stored = ConfigOverrides::from_entries(entries(&[("remote.storage.enable", value)]))
            .unwrap_or_else(|e| panic!("{value:?} does not read: {e}"));
        let refusal = stored.without_remote_storage().map_err(|e| e.to_string());
        assert_eq!(refusal, Err(tiering.to_owned()), "{value:?}");
    }
    let off = ConfigOverrides::from_entries(entries(&[
        ("remote.storage.enable", "false"),
        ("remote.log.copy.disable", "true"),
        ("remote.log.delete.on.disable", "true"),
        ("local.retention.ms", "1000"),
        ("local.retention.bytes", "1000"),
    ]))
    .unwrap();
    assert_eq!(off.clone().without_remote_storage(), Ok(off));
}

#[test]
fn numbers_are_refused_for_their_kind_and_range() {
    refused(&[
        ("retention.ms", "abc", "Not a number of type LONG"),
        ("retention.ms", "-2", "Value must be at least -1"),
        (
            "segment.ms",
            "9223372036854775808",
            "Not a number of type LONG",
        ),
        ("segment.bytes", "13", "Value must be at least 14"),
        (
            "max.message.bytes",
            "2147483648",
            "Not a number of type INT",
        ),
        ("min.insync.replicas", "0", "Value must be at least 1"),
        ("flush.messages", "0", "Value must be at least 1"),
        ("local.retention.bytes", "-3", "Value must be at least -2"),
        (
            "min.cleanable.dirty.ratio",
            "1.5",
            "Value must be no more than 1",
        ),
        (
            "min.cleanable.dirty.ratio",
            "abc",
            "Not a number of type DOUBLE",
        ),
        (
            "compression.lz4.level",
            "18",
            "Value must be no more than 17",
        ),
        (
            "compression.zstd.level",
            "-131073",
            "Value must be at least -131072",
        ),
    ]);
    let gzip = "Value must be between 1 and 9 or equal to -1";
    refused(&[("compression.gzip.level", "0", gzip)]);
}

#[test]
fn values_outside_their_choices_are_refused() {
    let policies = "String must be one of: compact, delete";
    let codecs = "String must be one of: uncompressed, zstd, lz4, snappy, gzip, producer";
    let times = "String must be one of: CreateTime, LogAppendTime";
    refused(&[
        ("cleanup.policy", "bogus", policies),
        ("cleanup.policy", "Compact", policies),
        ("compression.type", "ZSTD", codecs),
        ("message.timestamp.type", "logappendtime", times),
        (
            "preallocate",
            "yes",
            "Expected value to be either true or false",
        ),
    ]);
}

#[test]
fn versions_and_replica_lists_are_refused_in_kafkas_format() {
    refused(&[
        (
            "message.format.version",
            "4.0",
            "Version 4.0 is not a valid version",
        ),
        (
            "message.format.version",
            "3.7-IV9",
            "Version 3.7-IV9 is not a valid version",
        ),
    ]);
    let name = "follower.replication.throttled.replicas";
    let why = format!(
        "{name} must be the literal '*' or a list of replicas in the following format: \
         [partitionId]:[brokerId],[partitionId]:[brokerId],..."
    );
    for (value, shown) in [("a:1", "[a:1]"), ("*,0:1", "[*, 0:1]")] {
        let outcome = ConfigOverrides::from_entries(entries(&[(name, value)]));
        let refusal = outcome.map(|_| ()).map_err(|e| e.to_string());
        let message = format!("Invalid value {shown} for configuration {name}: {why}");
        assert_eq!(refusal, Err(message), "{value:?}");
    }
}

#[test]
fn a_name_given_twice_keeps_the_last_value() {
    let overrides =
        ConfigOverrides::from_entries(entries(&[("retention.ms", "10"), ("retention.ms", "20")]))
            .unwrap();
    assert_eq!(
        overrides.iter().collect::<Vec<_>>(),
        [("retention.ms", "20")]
    );
}

#[test]
fn a_minimum_compaction_lag_above_the_maximum_is_refused() {
    let outcome = ConfigOverrides::from_entries(entries(&[
        ("min.compaction.lag.ms", "10"),
        ("max.compaction.lag.ms", "5"),
    ]));
    let refusal = outcome.map(|_| ()).map_err(|e| e.to_string());
    let message = "conflict topic config setting min.compaction.lag.ms (10) > \
                   max.compaction.lag.ms (5)";
    assert_eq!(refusal, Err(message.to_owned()));
}

#[test]
fn described_lists_all_36_with_the_defaults_filled_in() {
    let overrides = ConfigOverrides::from_entries(entries(&[("retention.ms", "1234")])).unwrap();
    let described = overrides.described();
    let names: Vec<&str> = described.iter().map(|c| c.def.name).collect();
    let all: Vec<&str> = TOPIC_CONFIGS.iter().map(|c| c.name).collect();
    assert_eq!(names, all);
    for config in &described {
        let (value, is_override) = if config.def.name == "retention.ms" {
            ("1234", true)
        } else {
            (config.def.default, false)
        };
        assert_eq!(
            (config.value.as_str(), config.is_override),
            (value, is_override)
        );
    }
}

fn set(name: &str, value: &str) -> (String, ConfigChange) {
    (name.to_owned(), ConfigChange::Set(value.to_owned()))
}

fn reset(name: &str) -> (String, ConfigChange) {
    (name.to_owned(), ConfigChange::Reset)
}

fn append(name: &str, items: &str) -> (String, ConfigChange) {
    (name.to_owned(), ConfigChange::Append(items.to_owned()))
}

fn subtract(name: &str, items: &str) -> (String, ConfigChange) {
    (name.to_owned(), ConfigChange::Subtract(items.to_owned()))
}

/// `overrides` with `changes`, expecting them to be taken.
#[track_caller]
fn changed(overrides: &ConfigOverrides, changes: &[(String, ConfigChange)]) -> ConfigOverrides {
    overrides
        .with_changes(changes)
        .unwrap_or_else(|e| panic!("{changes:?} was refused: {e}"))
}

/// The message `changes` are refused with.
#[track_caller]
fn refusal(overrides: &ConfigOverrides, changes: &[(String, ConfigChange)]) -> String {
    match overrides.with_changes(changes) {
        Ok(taken) => panic!("{changes:?} was taken: {taken:?}"),
        Err(e) => e.to_string(),
    }
}

#[test]
fn changes_apply_in_order_and_leave_the_original_alone() {
    let original = ConfigOverrides::from_entries(entries(&[("segment.ms", "5")])).unwrap();
    let after = changed(
        &original,
        &[
            set("retention.ms", "1000"),
            reset("segment.ms"),
            set("segment.bytes", "2048"),
            set("segment.bytes", "4096"),
        ],
    );
    assert_eq!(
        after.iter().collect::<Vec<_>>(),
        [("retention.ms", "1000"), ("segment.bytes", "4096")]
    );
    assert_eq!(original.iter().collect::<Vec<_>>(), [("segment.ms", "5")]);
}

#[test]
fn resetting_a_config_that_is_not_set_or_not_known_changes_nothing() {
    let none = ConfigOverrides::default();
    assert_eq!(
        changed(&none, &[reset("segment.bytes"), reset("no.such.config")]),
        none
    );
}

#[test]
fn append_starts_from_the_default_and_adds_only_items_not_there() {
    let none = ConfigOverrides::default();
    let policy = "cleanup.policy";
    let replicas = "leader.replication.throttled.replicas";
    let rows = [
        (vec![append(policy, "compact")], "delete,compact"),
        (
            vec![append(policy, "compact"), append(policy, "delete")],
            "delete,compact",
        ),
        (vec![append(policy, "compact,delete")], "delete,compact"),
        (vec![append(replicas, "0:1")], "0:1"),
        (
            vec![append(replicas, "0:1"), append(replicas, "0:1,1:1")],
            "0:1,1:1",
        ),
        (vec![append(replicas, "3:1,3:1")], "3:1"),
    ];
    for (changes, expected) in rows {
        let name = &changes[0].0;
        assert_eq!(
            changed(&none, &changes).get(name),
            Some(expected),
            "{changes:?}"
        );
    }
    let empty = ConfigOverrides::from_entries(entries(&[(policy, "")])).unwrap();
    assert_eq!(changed(&empty, &[append(policy, "")]).get(policy), Some(""));
}

#[test]
fn subtract_removes_items_there_and_ignores_the_others() {
    let both = ConfigOverrides::from_entries(entries(&[("cleanup.policy", "delete,compact")]));
    let both = both.unwrap();
    let policy = "cleanup.policy";
    let follower = "follower.replication.throttled.replicas";
    let rows = [
        (&both, subtract(policy, "compact"), "delete"),
        (&both, subtract(policy, "compact,compact"), "delete"),
        (&both, subtract(policy, "delete,compact"), ""),
        (&both, subtract(policy, "nothing"), "delete,compact"),
        (&ConfigOverrides::default(), subtract(policy, "delete"), ""),
        (&ConfigOverrides::default(), subtract(follower, "0:1"), ""),
    ];
    for (overrides, change, expected) in rows {
        let name = change.0.clone();
        let after = changed(overrides, &[change]);
        assert_eq!(
            after.get(&name),
            Some(expected),
            "{name} from {overrides:?}"
        );
    }
}

#[test]
fn append_and_subtract_refuse_a_config_that_is_not_a_known_list() {
    let none = ConfigOverrides::default();
    let rows = [
        (
            append("retention.ms", "1"),
            "Can't APPEND to key retention.ms because its type is not LIST.",
        ),
        (
            subtract("retention.ms", "1"),
            "Can't SUBTRACT to key retention.ms because its type is not LIST.",
        ),
        (
            append("no.such", "1"),
            "Can't APPEND to key no.such because its type is not LIST.",
        ),
    ];
    for (change, message) in rows {
        assert_eq!(refusal(&none, &[change]), message);
    }
    let first = [set("retention.ms", "abc"), append("segment.ms", "1")];
    assert_eq!(
        refusal(&none, &first),
        "Can't APPEND to key segment.ms because its type is not LIST.",
        "found before any value is checked"
    );
}

#[test]
fn an_unknown_name_is_found_before_a_bad_value_and_nothing_is_applied() {
    let none = ConfigOverrides::default();
    let unknown = [set("retention.ms", "abc"), set("no.such.config", "1")];
    assert_eq!(
        refusal(&none, &unknown),
        "Unknown topic config name: no.such.config"
    );
    let bad = [set("segment.ms", "2000"), set("retention.ms", "abc")];
    assert_eq!(
        refusal(&none, &bad),
        "Invalid value abc for configuration retention.ms: Not a number of type LONG"
    );
    let appended = [append("cleanup.policy", "bogus")];
    assert_eq!(
        refusal(&none, &appended),
        "Invalid value bogus for configuration cleanup.policy: String must be one of: compact, delete"
    );
    let star = ConfigOverrides::from_entries(entries(&[(
        "leader.replication.throttled.replicas",
        "1:1, 2:1",
    )]));
    let name = "leader.replication.throttled.replicas";
    let message = format!(
        "Invalid value [1:1, 2:1, *] for configuration {name}: {name} must be the literal '*' or a \
         list of replicas in the following format: [partitionId]:[brokerId],[partitionId]:[brokerId],..."
    );
    assert_eq!(refusal(&star.unwrap(), &[append(name, "*")]), message);
}

#[test]
fn the_compaction_lags_are_checked_on_the_result() {
    let max = ConfigOverrides::from_entries(entries(&[("max.compaction.lag.ms", "5")])).unwrap();
    let message = "conflict topic config setting min.compaction.lag.ms (10) > \
                   max.compaction.lag.ms (5)";
    assert_eq!(
        refusal(&max, &[set("min.compaction.lag.ms", "10")]),
        message
    );
    let lowered = [
        set("min.compaction.lag.ms", "10"),
        set("max.compaction.lag.ms", "20"),
    ];
    assert_eq!(
        changed(&max, &lowered).get("min.compaction.lag.ms"),
        Some("10")
    );
    let both = [
        set("min.compaction.lag.ms", "10"),
        reset("max.compaction.lag.ms"),
    ];
    assert_eq!(changed(&max, &both).get("max.compaction.lag.ms"), None);
}

/// The rows of a data file beside the code that are not comments.
fn rows(file: &str) -> Vec<&str> {
    file.lines().filter(|row| !row.starts_with('#')).collect()
}

#[test]
fn every_broker_config_row_parses_and_the_rows_are_sorted() {
    let file = include_str!("../../src/broker_configs.tsv");
    let configs: Vec<_> = broker_configs().collect();
    assert_eq!(configs.len(), rows(file).len());
    assert_eq!(configs.len(), 314, "Kafka 3.9.1's broker configs");
    let names: Vec<&str> = configs.iter().map(|c| c.name).collect();
    assert!(names.windows(2).all(|w| w[0] < w[1]), "sorted, each once");
    let find = |name: &str| configs.iter().find(|c| c.name == name).copied();
    let retention = find("log.retention.hours").unwrap();
    assert_eq!(
        (retention.kind, retention.read_only, retention.default),
        (ConfigKind::Int, true, Some("168"))
    );
    assert_eq!(find("log.retention.ms").unwrap().default, None);
    assert_eq!(find("process.roles").unwrap().default, Some(""));
    let password = find("ssl.key.password").unwrap();
    assert_eq!(
        (password.kind, password.read_only),
        (ConfigKind::Password, false)
    );
    for (name, default) in [
        ("node.id", "-1"),
        ("num.partitions", "1"),
        ("offsets.topic.replication.factor", "3"),
    ] {
        assert_eq!(find(name).unwrap().default, Some(default), "{name}");
    }
}

#[test]
fn a_topic_default_names_a_broker_config_with_the_same_default() {
    let configs: Vec<_> = broker_configs().collect();
    for def in TOPIC_CONFIGS.iter().filter(|def| !def.synonym.is_empty()) {
        let broker = configs.iter().find(|c| c.name == def.synonym);
        let default = broker.and_then(|c| c.default);
        assert_eq!(
            default,
            Some(def.default),
            "{} names {}",
            def.name,
            def.synonym
        );
    }
}

#[test]
fn every_topic_config_has_kafkas_documentation() {
    let file = include_str!("../../src/topic_config_docs.tsv");
    let names: Vec<&str> = rows(file)
        .iter()
        .filter_map(|row| row.split_once('\t'))
        .map(|r| r.0)
        .collect();
    let all: Vec<&str> = TOPIC_CONFIGS.iter().map(|c| c.name).collect();
    assert_eq!(names, all, "one row per topic config, sorted");
    for def in TOPIC_CONFIGS {
        assert!(!def.documentation().is_empty(), "{}", def.name);
    }
    let lz4 = TOPIC_CONFIGS
        .iter()
        .find(|c| c.name == "compression.lz4.level")
        .unwrap();
    assert_eq!(
        lz4.documentation(),
        "The compression level to use if compression.type is set to <code>lz4</code>."
    );
}
