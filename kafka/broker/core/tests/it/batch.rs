//! The topic configs a produce obeys, read from a topic's overrides over Kafka 3.9.1's defaults,
//! and the checks of a produced batch that need no stored state.
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, ProduceConfigs, Sequenced, Timestamps};
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::ids::ProducerId;
use mds_kafka_protocol::ErrorCode;
use mds_kafka_protocol::record::{Record, deflated, inflated};

#[track_caller]
fn configs(pairs: &[(&str, &str)]) -> ProduceConfigs {
    let entries = pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()));
    ProduceConfigs::of(&ConfigOverrides::from_entries(entries).unwrap())
}

fn create(before_max_ms: Option<u64>, after_max_ms: Option<u64>) -> Timestamps {
    Timestamps::Create {
        before_max_ms,
        after_max_ms,
    }
}

#[test]
fn a_topic_without_overrides_has_the_defaults_and_no_timestamp_bounds() {
    let expected = ProduceConfigs {
        max_message_bytes: 1_048_588,
        timestamps: create(None, None),
    };
    assert_eq!(configs(&[]), expected);
}

#[test]
fn the_largest_batch_is_the_override() {
    assert_eq!(
        configs(&[("max.message.bytes", " 2000 ")]).max_message_bytes,
        2000
    );
}

#[test]
fn before_and_after_win_over_the_difference_unless_they_are_their_default() {
    let max = "9223372036854775807";
    let cases = [
        (
            vec![("message.timestamp.difference.max.ms", "1000")],
            create(Some(1000), Some(1000)),
        ),
        (
            vec![
                ("message.timestamp.difference.max.ms", "1000"),
                ("message.timestamp.before.max.ms", "500"),
            ],
            create(Some(500), Some(1000)),
        ),
        (
            vec![
                ("message.timestamp.difference.max.ms", "1000"),
                ("message.timestamp.after.max.ms", "0"),
            ],
            create(Some(1000), Some(0)),
        ),
        (
            vec![
                ("message.timestamp.difference.max.ms", "1000"),
                ("message.timestamp.before.max.ms", max),
            ],
            create(Some(1000), Some(1000)),
        ),
        (
            vec![("message.timestamp.after.max.ms", "7")],
            create(None, Some(7)),
        ),
        (
            vec![("message.timestamp.before.max.ms", "7")],
            create(Some(7), None),
        ),
    ];
    for (pairs, expected) in cases {
        assert_eq!(configs(&pairs).timestamps, expected, "{pairs:?}");
    }
}

#[test]
fn a_log_append_time_topic_has_no_bounds() {
    let pairs = [
        ("message.timestamp.type", "LogAppendTime"),
        ("message.timestamp.difference.max.ms", "1000"),
        ("message.timestamp.before.max.ms", "5"),
    ];
    assert_eq!(configs(&pairs).timestamps, Timestamps::LogAppend);
    let create_time = [("message.timestamp.type", "CreateTime")];
    assert_eq!(configs(&create_time).timestamps, create(None, None));
}

/// A batch of `count` records of 10 bytes, from `producer` at `epoch` and `sequence`.
fn sent(count: i32, (producer, epoch, sequence): (i64, i16, i32)) -> deflated::Batch {
    let mut builder = inflated::Batch::builder()
        .producer_id(producer)
        .producer_epoch(epoch)
        .base_sequence(sequence)
        .base_timestamp(1_000)
        .max_timestamp(1_500)
        .last_offset_delta(count - 1);
    for offset in 0..count {
        builder = builder.record(
            Record::builder()
                .offset_delta(offset)
                .value(Some(Bytes::from(vec![b'x'; 10]))),
        );
    }
    deflated::Batch::try_from(builder.build().unwrap()).unwrap()
}

/// `batch` with `change` made to its header, and its CRC computed again.
fn changed(mut batch: deflated::Batch, change: impl Fn(&mut deflated::Batch)) -> deflated::Batch {
    change(&mut batch);
    batch.crc = batch.computed_crc();
    batch
}

/// The records of a partition: these batches.
fn frame(batches: &[&deflated::Batch]) -> deflated::Frame {
    let batches = batches.iter().map(|&b| b.clone()).collect();
    deflated::Frame { batches }
}

/// The code `records` are answered with at `version`, with a limit of `max` bytes.
fn refused(records: Option<deflated::Frame>, version: i16, max: usize) -> Option<ErrorCode> {
    CheckedBatch::check(records, version, &limited(max)).err()
}

fn limited(max_message_bytes: usize) -> ProduceConfigs {
    ProduceConfigs {
        max_message_bytes,
        timestamps: create(None, None),
    }
}

const PLAIN: (i64, i16, i32) = (-1, -1, -1);

#[test]
fn a_good_batch_is_kept_as_sent_with_its_count_and_producer_fields() {
    let plain = sent(3, PLAIN);
    let checked = CheckedBatch::check(Some(frame(&[&plain])), 11, &configs(&[])).unwrap();
    let expected = CheckedBatch {
        bytes: Bytes::from(plain.clone()),
        records: 3,
        max_timestamp_ms: 1_500,
        sequenced: None,
        log_append_ms: None,
    };
    assert_eq!(checked, expected);

    let idempotent = sent(3, (7, 2, i32::MAX - 1));
    let checked = CheckedBatch::check(Some(frame(&[&idempotent])), 3, &configs(&[])).unwrap();
    let wrapped = Sequenced {
        producer: ProducerId(7),
        epoch: 2,
        first_seq: i32::MAX - 1,
        last_seq: 0,
    };
    assert_eq!(
        checked.sequenced,
        Some(wrapped),
        "the last sequence wraps to 0"
    );
    assert_eq!(checked.bytes, Bytes::from(idempotent));
}

#[test]
fn a_partition_holds_exactly_one_batch_of_magic_2_and_a_known_compression() {
    let good = sent(2, PLAIN);
    let max = usize::try_from(good.batch_length).unwrap() + 12;
    let zstd = changed(good.clone(), |b| b.attributes |= 4);
    let cases = [
        ("no records", None, 11, ErrorCode::InvalidRecord),
        ("no batch", Some(frame(&[])), 11, ErrorCode::InvalidRecord),
        (
            "two batches",
            Some(frame(&[&good, &good])),
            11,
            ErrorCode::InvalidRecord,
        ),
        (
            "magic 1",
            Some(frame(&[&changed(good.clone(), |b| b.magic = 1)])),
            11,
            ErrorCode::InvalidRecord,
        ),
        (
            "zstd below version 7",
            Some(frame(&[&zstd])),
            6,
            ErrorCode::UnsupportedCompressionType,
        ),
        (
            "zstd below version 7, before the second batch",
            Some(frame(&[&zstd, &good])),
            6,
            ErrorCode::UnsupportedCompressionType,
        ),
        (
            "an unknown compression",
            Some(frame(&[&changed(good.clone(), |b| b.attributes |= 5)])),
            11,
            ErrorCode::UnknownServerError,
        ),
    ];
    for (what, records, version, expected) in cases {
        assert_eq!(refused(records, version, max), Some(expected), "{what}");
    }
}

#[test]
fn a_batch_is_checked_for_its_size_then_its_crc_then_its_header() {
    let good = sent(2, PLAIN);
    let max = usize::try_from(good.batch_length).unwrap() + 12;
    let mut corrupt = good.clone();
    corrupt.crc ^= 1;
    let no_offsets = changed(good.clone(), |b| {
        b.last_offset_delta = -1;
        b.record_count = 0;
    });
    let cases = [
        (
            "past max.message.bytes",
            &good,
            max - 1,
            ErrorCode::MessageTooLarge,
        ),
        (
            "too large and corrupt",
            &corrupt,
            max - 1,
            ErrorCode::MessageTooLarge,
        ),
        ("a bad CRC", &corrupt, max, ErrorCode::CorruptMessage),
        (
            "a count that is not the offsets'",
            &changed(good.clone(), |b| b.record_count = 3),
            max,
            ErrorCode::InvalidRecord,
        ),
        ("no offsets", &no_offsets, max, ErrorCode::InvalidRecord),
        (
            "a control batch",
            &changed(good.clone(), |b| b.attributes |= 32),
            max,
            ErrorCode::InvalidRecord,
        ),
        (
            "a producer with a negative sequence",
            &sent(2, (7, 0, -1)),
            max,
            ErrorCode::InvalidRecord,
        ),
        (
            "a producer with a negative epoch",
            &sent(2, (7, -1, 0)),
            max,
            ErrorCode::InvalidRecord,
        ),
    ];
    for (what, batch, max, expected) in cases {
        assert_eq!(
            refused(Some(frame(&[batch])), 11, max),
            Some(expected),
            "{what}"
        );
    }
}

#[test]
fn a_batch_of_exactly_max_message_bytes_and_zstd_from_version_7_are_taken() {
    let good = sent(2, PLAIN);
    let size = usize::try_from(good.batch_length).unwrap() + 12;
    let zstd = changed(good.clone(), |b| b.attributes |= 4);
    for (what, batch, version) in [("the limit", &good, 3), ("zstd at version 7", &zstd, 7)] {
        let checked = CheckedBatch::check(Some(frame(&[batch])), version, &limited(size));
        assert!(checked.is_ok(), "{what}: {checked:?}");
    }
}
