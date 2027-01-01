//! The file record: read back as written, and its size in a cluster that has run for 30 days.
use mds_kafka_broker_core::ids::{FileName, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_storage::files::Slice;
use mds_kafka_broker_storage::values::{EntryValue, FileRecordValue};
use prost::Message as _;

/// A file of 288 partitions of 29 KiB each, after 30 days: run 5,000, file 5,000,000.
fn file_of_288() -> (FileName, Vec<Slice>) {
    let slice = |n: u32| Slice {
        at: TopicPartition {
            topic: TopicNum(9_000 + u64::from(n / 3)),
            partition: n % 3 * 100,
        },
        start: u64::from(n) * 29 * 1024,
        len: 29 * 1024,
        records: 300,
    };
    let file = FileName {
        run: RunId(5_000),
        seq: 5_000_000,
    };
    (file, (0..288).map(slice).collect())
}

#[test]
fn a_file_record_round_trips() {
    let (file, slices) = file_of_288();
    let value = FileRecordValue::from_slices(file, 1_764_979_261_000, &slices);
    let read = FileRecordValue::decode(value.encode_to_vec().as_slice()).unwrap();
    assert_eq!(read.created_ms, 1_764_979_261_000);
    assert_eq!(read.into_slices(), (file, slices));
}

#[test]
fn a_file_record_of_288_partitions_stays_small() {
    let (file, slices) = file_of_288();
    let record_len = FileRecordValue::from_slices(file, 1_764_979_261_000, &slices).encoded_len();
    assert!(
        record_len <= 6_000,
        "a file record of 288 partitions is {record_len} bytes"
    );
}

#[test]
fn an_entry_round_trips() {
    let value = EntryValue {
        object: "split/17/3/00000000000000001250".to_owned(),
        start: u64::MAX,
        len: 4_096,
        records: u32::MAX,
        max_timestamp_ms: -1,
        ..Default::default()
    };
    let read = EntryValue::decode(value.encode_to_vec().as_slice()).unwrap();
    assert_eq!(read, value);
}
