//! Where compaction puts a partition's data: the retention class of a topic's configs, the rate
//! class by the bytes seen, the lane by the jump hash of the partition, and the window of a commit.
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::ids::{TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::{Knobs, Lane, RateClass, RetentionClass, Window};
use std::collections::BTreeSet;

#[test]
fn a_topic_has_the_class_of_its_cleanup_policy_and_retention_limits() {
    use RetentionClass::{A, B, C, K, N};
    let rows: [(&[(&str, &str)], RetentionClass); 10] = [
        (&[("retention.ms", "86400000")], A),
        (&[], B),
        (&[("retention.ms", "86400001")], B),
        (&[("retention.ms", "604800001")], C),
        (
            &[("retention.ms", "-1"), ("retention.bytes", "1073741824")],
            C,
        ),
        (&[("retention.ms", "-1")], N),
        (&[("cleanup.policy", "compact")], K),
        (&[("cleanup.policy", "compact,delete")], B),
        (&[("cleanup.policy", "compact"), ("retention.ms", "5")], K),
        // Neither deleted nor compacted: nothing expires it.
        (&[("cleanup.policy", "")], N),
    ];
    for (configs, expected) in rows {
        let entries = configs
            .iter()
            .map(|&(name, value)| (name.to_owned(), value.to_owned()));
        let overrides = ConfigOverrides::from_entries(entries).unwrap();
        assert_eq!(RetentionClass::of(&overrides), expected, "{configs:?}");
    }
}

#[test]
fn a_new_partition_is_fast_from_1_mib_in_its_first_slice() {
    let knobs = Knobs::default();
    let first = |bytes| RateClass::of_first_slice(bytes, &knobs);
    assert_eq!(first(1_048_576), RateClass::Fast);
    assert_eq!(first(1_048_575), RateClass::Slow);
}

#[test]
fn a_partition_turns_fast_at_75_mib_a_window_and_slow_only_under_half_of_it() {
    use RateClass::{Fast, Slow};
    let knobs = Knobs::default();
    let rows = [
        (Slow, 78_643_200, Fast),
        (Slow, 78_643_199, Slow),
        (Fast, 39_321_600, Fast),
        (Fast, 39_321_599, Slow),
    ];
    for (was, bytes, expected) in rows {
        assert_eq!(was.after_window(bytes, &knobs), expected, "{was:?} {bytes}");
    }
}

#[test]
fn every_lane_is_read_back_from_its_name() {
    use RetentionClass::{A, B, C, K, N};
    for class in [A, B, C, N, K] {
        for rate in [RateClass::Fast, RateClass::Slow] {
            for number in [0, 9, 15, u8::MAX] {
                let lane = Lane {
                    class,
                    rate,
                    number,
                };
                assert_eq!(lane.to_string().parse(), Ok(lane));
            }
        }
    }
}

#[test]
fn a_name_that_no_lane_has_is_refused() {
    let names = [
        "", "b", "bf", "9", "xf9", "bx9", "bf256", "bf09", "bf+9", "bf-1", "bf9 ", "Bf9", "bf9/1",
        "é",
    ];
    for name in names {
        assert!(name.parse::<Lane>().is_err(), "{name:?} was read");
    }
}

fn partitions() -> impl Iterator<Item = TopicPartition> {
    (0..288).map(|partition| TopicPartition {
        topic: TopicNum(17),
        partition,
    })
}

/// The number of the fast lane of each of 288 partitions, among `count` lanes.
fn numbers(count: u8) -> Vec<u8> {
    let knobs = Knobs {
        fast_lanes: count,
        ..Knobs::default()
    };
    let number = |at| Lane::of(RetentionClass::B, RateClass::Fast, at, &knobs).number;
    partitions().map(number).collect()
}

#[test]
fn a_lane_has_the_classes_asked_and_a_number_below_the_lanes_of_its_rate() {
    let knobs = Knobs::default();
    for at in partitions() {
        for (rate, count) in [(RateClass::Fast, 16), (RateClass::Slow, 8)] {
            let lane = Lane::of(RetentionClass::C, rate, at, &knobs);
            assert_eq!((lane.class, lane.rate), (RetentionClass::C, rate));
            assert!(lane.number < count, "{at:?} is in {lane}");
            assert_eq!(Lane::of(RetentionClass::C, rate, at, &knobs), lane);
        }
    }
}

#[test]
fn the_partitions_of_a_topic_spread_over_all_16_fast_lanes() {
    let used: BTreeSet<u8> = numbers(16).into_iter().collect();
    assert_eq!(used, (0..16).collect());
}

#[test]
fn one_more_lane_moves_only_the_partitions_that_go_into_it() {
    let (before, after) = (numbers(8), numbers(9));
    let moved: Vec<u8> = before
        .iter()
        .zip(&after)
        .filter(|(before, after)| before != after)
        .map(|(_, &after)| after)
        .collect();
    assert!(moved.iter().all(|&to| to == 8), "moved to {moved:?}");
    assert!((1..96).contains(&moved.len()), "{} moved", moved.len());
}

#[test]
fn a_window_is_5_minutes_of_commit_time_and_never_goes_back() {
    let knobs = Knobs::default();
    let window = Window::of(1_764_979_261_000, Window(0), &knobs);
    assert_eq!(window, Window(5_883_264));
    // The clock of the broker that committed the next file is behind.
    assert_eq!(Window::of(1_764_979_199_000, window, &knobs), window);
    assert_eq!(window.end_ms(&knobs), 1_764_979_500_000);
    let next = Window::of(1_764_979_500_000, window, &knobs);
    assert_eq!(next, Window(5_883_265));
}
