use std::collections::BTreeMap;

use mds_kafka_broker_core::advertised::{APIS, ApiSupport, V1, Versions};
use mds_kafka_broker_core::configs::{ConfigClass, TOPIC_CONFIGS};

use crate::common::{range, table_rows};

fn versions((min, max): (i16, i16)) -> Versions {
    Versions { min, max }
}

/// What the document's v1 cell means in code: a served API, which `from_code` shows as planned
/// whether a broker serves it yet or not, and No is never.
#[track_caller]
fn v1_from_doc(cell: &str) -> V1 {
    match cell.strip_prefix("Serve ") {
        Some(r) => V1::Planned(versions(range(r))),
        None if cell == "No" => V1::Never,
        None => panic!("v1 cell must be `Serve 0–N` or `No`, got `{cell}`"),
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Row {
    name: String,
    kafka: Versions,
    v1: V1,
}

fn from_code(api: &ApiSupport) -> Row {
    Row {
        name: api.name.to_owned(),
        kafka: api.kafka,
        v1: match api.v1 {
            V1::Serve(range) => V1::Planned(range),
            other => other,
        },
    }
}

#[test]
fn table_1_equals_apis() {
    let mut expected = BTreeMap::new();
    for cells in table_rows("Table 1") {
        let [name, key, kafka, v1, _notes] = &cells[..] else {
            panic!("a Table 1 row has 5 cells, got {cells:?}");
        };
        let key: i16 = key.parse().unwrap_or_else(|e| panic!("key `{key}`: {e}"));
        let row = Row {
            name: name.clone(),
            kafka: versions(range(kafka)),
            v1: v1_from_doc(v1),
        };
        if let Some(first) = expected.insert(key, row) {
            panic!(
                "key {key} appears twice in Table 1 (first as {})",
                first.name
            );
        }
    }
    let actual: BTreeMap<i16, Row> = APIS.iter().map(|api| (api.key, from_code(api))).collect();

    let mut differing = Vec::new();
    for key in expected
        .keys()
        .chain(actual.keys())
        .collect::<std::collections::BTreeSet<_>>()
    {
        if expected.get(key) != actual.get(key) {
            differing.push(format!(
                "key {key}:\n    expected (document) {:?}\n    actual   (APIS)     {:?}",
                expected.get(key),
                actual.get(key)
            ));
        }
    }
    assert!(
        differing.is_empty(),
        "{} rows of Table 1 differ from APIS:\n  {}",
        differing.len(),
        differing.join("\n  ")
    );
}

#[test]
fn table_3_equals_topic_configs() {
    let cell = |text: &str| text.trim_matches('`').to_owned();
    let class = |text: &str| match text {
        "Applied" => ConfigClass::Applied,
        "Accepted, applied with compaction" => ConfigClass::AppliedWithCompaction,
        "Accepted, no effect" => ConfigClass::NoEffect,
        other => panic!("class cell must be one of the three classes, got `{other}`"),
    };
    let mut expected = Vec::new();
    for cells in table_rows("Table 3") {
        let [name, default, class_cell, _notes] = &cells[..] else {
            panic!("a Table 3 row has 4 cells, got {cells:?}");
        };
        let default = if default == "(empty)" {
            String::new()
        } else {
            cell(default)
        };
        expected.push((cell(name), default, class(class_cell)));
    }
    let actual: Vec<(String, String, ConfigClass)> = TOPIC_CONFIGS
        .iter()
        .map(|c| (c.name.to_owned(), c.default.to_owned(), c.class))
        .collect();
    assert_eq!(
        expected, actual,
        "TOPIC_CONFIGS differs from Table 3 of the document"
    );
    assert_eq!(36, actual.len(), "Table 3 lists 36 configs");
}
