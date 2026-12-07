use std::collections::BTreeMap;

use mds_kafka_broker_core::advertised::{APIS, ApiSupport, V1, Versions};

use crate::common::{range, table_rows};

fn versions((min, max): (i16, i16)) -> Versions {
    Versions { min, max }
}

/// What the document's v1 cell means in code: a served API is planned until a broker serves it,
/// and No is never.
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
        v1: api.v1,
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
