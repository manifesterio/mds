//! The topic configs a produce obeys, read from a topic's overrides over Kafka 3.9.1's defaults.
use mds_kafka_broker_core::batch::{ProduceConfigs, Timestamps};
use mds_kafka_broker_core::configs::ConfigOverrides;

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
