use std::collections::BTreeSet;

use mds_kafka_broker_core::advertised::{APIS, V1, Versions, advertised, handled, served};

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
            0, 1, 2, 3, 8, 9, 10, 11, 12, 13, 14, 15, 16, 18, 19, 20, 21, 22, 32, 33, 37, 42, 44,
            47, 60
        ],
        "Produce, Fetch, ListOffsets, Metadata, OffsetCommit, OffsetFetch, FindCoordinator, \
         JoinGroup, Heartbeat, LeaveGroup, SyncGroup, DescribeGroups, ListGroups, ApiVersions, \
         CreateTopics, DeleteTopics, DeleteRecords, InitProducerId, DescribeConfigs, AlterConfigs, \
         CreatePartitions, DeleteGroups, IncrementalAlterConfigs, OffsetDelete and DescribeCluster"
    );
}

#[test]
fn produce_is_served_from_version_3_and_advertised_from_version_0() {
    let produce = |ranges: Vec<(i16, Versions)>| ranges.into_iter().find(|(key, _)| *key == 0);
    let range = |min, max| Some((0, Versions { min, max }));
    assert_eq!(produce(served().collect()), range(3, 11), "served");
    assert_eq!(produce(handled().collect()), range(3, 11), "handled");
    assert_eq!(produce(advertised().collect()), range(0, 11), "advertised");
}

#[test]
fn offset_commit_and_fetch_are_served_from_version_1_and_handled_and_advertised_from_version_0() {
    for key in [8, 9] {
        let of = |ranges: Vec<(i16, Versions)>| ranges.into_iter().find(|(k, _)| *k == key);
        let range = |min| Some((key, Versions { min, max: 9 }));
        assert_eq!(of(served().collect()), range(1), "served {key}");
        assert_eq!(of(handled().collect()), range(0), "handled {key}");
        assert_eq!(of(advertised().collect()), range(0), "advertised {key}");
    }
}

#[test]
fn every_other_api_is_handled_and_advertised_as_served() {
    let others = |ranges: Vec<(i16, Versions)>| -> Vec<(i16, Versions)> {
        let special = [0, 8, 9];
        ranges
            .into_iter()
            .filter(|(key, _)| !special.contains(key))
            .collect()
    };
    assert_eq!(others(served().collect()), others(advertised().collect()));
    assert_eq!(others(served().collect()), others(handled().collect()));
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
