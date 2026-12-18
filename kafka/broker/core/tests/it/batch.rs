//! The topic configs a produce obeys, read from a topic's overrides over Kafka 3.9.1's defaults,
//! and the checks of a produced batch that need no stored state.
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, ProduceConfigs, Refused, Sequenced, Timestamps};
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::ids::ProducerId;
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{BatchAttribute, Compression, ErrorCode, TimestampType};

/// The broker's clock when a batch is checked.
const NOW: i64 = 1_000_000;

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
    let checked = CheckedBatch::check(records, version, &limited(max), NOW);
    checked.err().map(|refused| refused.code)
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
    let checked = CheckedBatch::check(Some(frame(&[&plain])), 11, &configs(&[]), NOW).unwrap();
    let expected = CheckedBatch {
        bytes: Bytes::from(plain.clone()),
        records: 3,
        max_timestamp_ms: 1_500,
        sequenced: None,
        log_append_ms: None,
    };
    assert_eq!(checked, expected);

    let idempotent = sent(3, (7, 2, i32::MAX - 1));
    let checked = CheckedBatch::check(Some(frame(&[&idempotent])), 3, &configs(&[]), NOW).unwrap();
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
        let checked = CheckedBatch::check(Some(frame(&[batch])), version, &limited(size), NOW);
        assert!(checked.is_ok(), "{what}: {checked:?}");
    }
}

/// A batch of records at these timestamps, compressed with `compression`, from a producer that is
/// not idempotent. The first record is at the batch's base timestamp.
fn stamped(timestamps: &[i64], compression: &Compression) -> deflated::Batch {
    let base = timestamps[0];
    let attributes = BatchAttribute::default().compression(compression.clone());
    let mut builder = inflated::Batch::builder()
        .attributes(attributes.into())
        .base_timestamp(base)
        .max_timestamp(timestamps.iter().copied().max().unwrap())
        .last_offset_delta(i32::try_from(timestamps.len()).unwrap() - 1);
    for (offset, timestamp) in (0..).zip(timestamps) {
        let record = Record::builder()
            .offset_delta(offset)
            .timestamp_delta(timestamp - base)
            .value(Some(Bytes::from_static(b"value")));
        builder = builder.record(record);
    }
    deflated::Batch::try_from(builder.build().unwrap()).unwrap()
}

/// The topic configs of a case.
type Pairs<'a> = &'a [(&'a str, &'a str)];

/// What a batch with records at `timestamps` is answered with under `pairs`: the record errors'
/// indexes, or nothing when it is taken.
#[track_caller]
fn record_errors(
    pairs: &[(&str, &str)],
    timestamps: &[i64],
    compression: &Compression,
) -> Vec<i32> {
    let batch = stamped(timestamps, compression);
    match CheckedBatch::check(Some(frame(&[&batch])), 11, &configs(pairs), NOW) {
        Ok(_) => Vec::new(),
        Err(Refused { code, records }) => {
            assert_eq!(
                code,
                ErrorCode::InvalidTimestamp,
                "{pairs:?} {timestamps:?}"
            );
            records.into_iter().map(|(index, _)| index).collect()
        }
    }
}

#[test]
fn a_create_time_bound_refuses_the_batch_and_names_every_record_outside_it() {
    let before = [("message.timestamp.before.max.ms", "1000")];
    let after = [("message.timestamp.after.max.ms", "1000")];
    let difference = [("message.timestamp.difference.max.ms", "1000")];
    let both = [
        ("message.timestamp.difference.max.ms", "5"),
        ("message.timestamp.before.max.ms", "1000"),
        ("message.timestamp.after.max.ms", "1000"),
    ];
    let edges = [NOW - 1000, NOW, NOW + 1000];
    let cases: [(&str, Pairs, Vec<i64>, Vec<i32>); 9] = [
        ("no bound", &[], vec![0, NOW, i64::MAX / 2], vec![]),
        (
            "before",
            &before,
            vec![NOW, NOW - 1001, NOW + 5000, NOW - 2000],
            vec![1, 3],
        ),
        ("before, at the bound", &before, edges.to_vec(), vec![]),
        ("after", &after, vec![NOW, NOW + 1001, NOW - 5000], vec![1]),
        ("after, at the bound", &after, edges.to_vec(), vec![]),
        (
            "the older difference, both sides",
            &difference,
            vec![NOW - 1001, NOW, NOW + 1001],
            vec![0, 2],
        ),
        (
            "before and after win over the difference",
            &both,
            edges.to_vec(),
            vec![],
        ),
        (
            "no timestamp is never out of bounds",
            &before,
            vec![-1, NOW],
            vec![],
        ),
        (
            "the type CreateTime, said",
            &[("message.timestamp.type", "CreateTime"), before[0]],
            vec![NOW - 1001],
            vec![0],
        ),
    ];
    for compression in &[Compression::None, Compression::Gzip, Compression::Lz4] {
        for (what, pairs, timestamps, expected) in &cases {
            let found = record_errors(pairs, timestamps, compression);
            assert_eq!(&found, expected, "{what}, {compression:?}");
        }
    }
}

#[test]
fn a_record_error_says_what_kafka_says() {
    let pairs = [
        ("message.timestamp.before.max.ms", "1000"),
        ("message.timestamp.after.max.ms", "10"),
    ];
    let batch = stamped(&[NOW, NOW - 1001], &Compression::None);
    let refused =
        CheckedBatch::check(Some(frame(&[&batch])), 8, &configs(&pairs), NOW).unwrap_err();
    let message = "Timestamp 998999 of message with offset 1 is out of range. \
        The timestamp should be within [999000, 1000010]";
    assert_eq!(refused.records, vec![(1, message.to_owned())]);
    let partition = "One or more records have been rejected due to invalid timestamp";
    assert_eq!(refused.message().as_deref(), Some(partition));
    let plain = Refused::from(ErrorCode::CorruptMessage);
    assert_eq!(plain.message(), None, "only record errors have a message");
}

/// `batch` with its record data replaced by bytes that are no records, and its CRC computed again.
fn unreadable(batch: &deflated::Batch) -> deflated::Batch {
    changed(batch.clone(), |b| {
        b.record_data = Bytes::from(vec![0xff; b.record_data.len()]);
    })
}

#[test]
fn records_are_read_only_for_a_bound() {
    let batch = unreadable(&stamped(&[NOW, NOW], &Compression::None));
    let unbounded = CheckedBatch::check(Some(frame(&[&batch])), 11, &configs(&[]), NOW);
    assert!(unbounded.is_ok(), "no bound, nothing read: {unbounded:?}");
    let log_append = [("message.timestamp.type", "LogAppendTime")];
    let stamped = CheckedBatch::check(Some(frame(&[&batch])), 11, &configs(&log_append), NOW);
    assert!(stamped.is_ok(), "LogAppendTime reads nothing: {stamped:?}");
    let bounded = [("message.timestamp.after.max.ms", "1000")];
    let read = CheckedBatch::check(Some(frame(&[&batch])), 11, &configs(&bounded), NOW);
    assert_eq!(
        read.map(|_| ()).map_err(|refused| refused.code),
        Err(ErrorCode::InvalidRecord),
        "a bound reads the records"
    );
}

#[test]
fn log_append_time_stamps_the_header_with_the_brokers_clock() {
    let pairs = [
        ("message.timestamp.type", "LogAppendTime"),
        ("message.timestamp.before.max.ms", "1"),
    ];
    for compression in &[Compression::None, Compression::Gzip] {
        let sent = stamped(&[5, 7], compression);
        let checked =
            CheckedBatch::check(Some(frame(&[&sent])), 11, &configs(&pairs), NOW).unwrap();
        let stored = deflated::Batch::try_from(checked.bytes.clone()).unwrap();
        assert_eq!(
            stored.computed_crc(),
            stored.crc,
            "the CRC is computed again"
        );
        let attributes = BatchAttribute::try_from(stored.attributes).unwrap();
        assert_eq!(attributes.timestamp, TimestampType::LogAppendTime);
        assert_eq!(&attributes.compression, compression);
        assert_eq!(
            (stored.base_timestamp, stored.max_timestamp),
            (5, NOW),
            "the base is kept, as Kafka keeps it"
        );
        assert_eq!(
            stored.record_data, sent.record_data,
            "the records are as sent"
        );
        assert_eq!(
            (checked.max_timestamp_ms, checked.log_append_ms),
            (NOW, Some(NOW))
        );
    }
    let create = CheckedBatch::check(
        Some(frame(&[&stamped(&[5, 7], &Compression::None)])),
        11,
        &configs(&[]),
        NOW,
    );
    assert_eq!(create.unwrap().log_append_ms, None);
}
