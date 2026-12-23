use std::collections::BTreeSet;

use mds_kafka_broker_core::advertised::{APIS, V1, Versions, advertised, served};

use crate::common::table_rows;

#[test]
fn advertised_yields_only_served_rows() {
    let expected: Vec<i16> = APIS
        .iter()
        .filter(|a| matches!(a.v1, V1::Serve(_)))
        .map(|a| a.key)
        .collect();
    let actual: Vec<i16> = advertised().map(|(key, _)| key).collect();
    assert_eq!(
        actual, expected,
        "keys from advertised() against the Serve rows of APIS"
    );
    assert_eq!(
        actual,
        [
            0, 1, 2, 3, 10, 11, 12, 13, 14, 15, 18, 19, 20, 22, 32, 33, 37, 44, 60
        ],
        "Produce, Fetch, ListOffsets, Metadata, FindCoordinator, JoinGroup, Heartbeat, LeaveGroup, \
         SyncGroup, DescribeGroups, ApiVersions, CreateTopics, DeleteTopics, InitProducerId, DescribeConfigs, AlterConfigs, CreatePartitions, \
         IncrementalAlterConfigs and DescribeCluster are served so far"
    );
}

#[test]
fn produce_is_served_from_version_3_and_advertised_from_version_0() {
    let produce = |ranges: Vec<(i16, Versions)>| ranges.into_iter().find(|(key, _)| *key == 0);
    let range = |min, max| Some((0, Versions { min, max }));
    assert_eq!(produce(served().collect()), range(3, 11), "served");
    assert_eq!(produce(advertised().collect()), range(0, 11), "advertised");
    let others = |ranges: Vec<(i16, Versions)>| -> Vec<(i16, Versions)> {
        ranges.into_iter().filter(|(key, _)| *key != 0).collect()
    };
    assert_eq!(
        others(served().collect()),
        others(advertised().collect()),
        "every other API is advertised as served"
    );
}

#[test]
fn keys_are_unique_and_sorted() {
    let keys: Vec<i16> = APIS.iter().map(|a| a.key).collect();
    let mut sorted = keys.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(
        keys, sorted,
        "keys of APIS against the sorted, de-duplicated keys"
    );
}

#[test]
fn no_unadvertised_key_is_in_apis() {
    let table_2: BTreeSet<i16> = table_rows("Table 2")
        .iter()
        .map(|cells| {
            cells[1]
                .parse()
                .unwrap_or_else(|e| panic!("key `{}`: {e}", cells[1]))
        })
        .collect();
    assert_eq!(table_2.len(), 27, "Table 2 lists 27 keys");
    let clash: Vec<i16> = APIS
        .iter()
        .map(|a| a.key)
        .filter(|k| table_2.contains(k))
        .collect();
    assert!(clash.is_empty(), "keys in both APIS and Table 2: {clash:?}");
}
