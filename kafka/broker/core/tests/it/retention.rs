//! What retention lets go of a partition: the limits a topic has, and where its log starts after a
//! pass, as Kafka 3.9.1 reads `retention.ms`, `retention.bytes` and `cleanup.policy`. And which file
//! records no partition needs any more.
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::ids::IngestSeq;
use mds_kafka_broker_core::retention::{LogRow, LogSlice, Retention, trim_point};

const NOW: u64 = 1_000_000;

/// The configs a topic sets, by name.
type Configs = &'static [(&'static str, &'static str)];

/// A step, `retention.ms`, `retention.bytes`, the start before and the start after.
type Row = (&'static str, Option<u64>, Option<u64>, u64, u64);

#[test]
fn a_topic_has_its_own_limits_over_kafkas_defaults_and_minus_1_is_no_limit() {
    let limits = |ms, bytes| Some(Retention { ms, bytes });
    let week = Some(604_800_000);
    let rows: [(Configs, Option<Retention>); 8] = [
        (&[], limits(week, None)),
        (&[("retention.ms", "-1")], limits(None, None)),
        (
            &[("retention.ms", "0"), ("retention.bytes", "0")],
            limits(Some(0), Some(0)),
        ),
        (
            &[("retention.ms", " 5 "), ("retention.bytes", "-5")],
            limits(Some(5), None),
        ),
        (&[("cleanup.policy", "compact, delete")], limits(week, None)),
        (&[("cleanup.policy", "compact")], None),
        (
            &[("cleanup.policy", "compact"), ("retention.ms", "5")],
            None,
        ),
        (&[("cleanup.policy", "")], None),
    ];
    for (configs, expected) in rows {
        let entries = configs
            .iter()
            .map(|&(name, value)| (name.to_owned(), value.to_owned()));
        let overrides = ConfigOverrides::from_entries(entries).unwrap();
        assert_eq!(Retention::of(&overrides), expected, "{configs:?}");
    }
}

/// Slices of 10 records and 100 bytes each, committed at these times: they end at 10, 20 and so on.
fn log(created_ms: &[u64]) -> Vec<LogSlice> {
    let slices = (1..).zip(created_ms).map(|(n, &created_ms)| LogSlice {
        seq: IngestSeq(n),
        end: 10 * n,
        bytes: 100,
        created_ms,
    });
    slices.collect()
}

/// Checks where a log of these slices starts after a pass, for each of `rows`.
#[track_caller]
fn starts(slices: &[LogSlice], rows: &[Row]) {
    for &(step, ms, bytes, start, expected) in rows {
        let after = Retention { ms, bytes }.new_start(slices, start, NOW);
        assert_eq!(after, expected, "{step}");
    }
}

#[test]
fn the_oldest_slices_past_retention_ms_go_up_to_the_first_that_is_not() {
    let four = log(&[NOW - 400, NOW - 300, NOW - 200, NOW - 100]);
    starts(
        &four,
        &[
            ("no limit", None, None, 0, 0),
            ("none is older", Some(400), None, 0, 0),
            ("an age equal to the limit stays", Some(300), None, 0, 10),
            ("the first two are older", Some(299), None, 0, 20),
            ("all are older: the end", Some(0), None, 0, 40),
        ],
    );
    let mixed = log(&[NOW - 400, NOW - 100, NOW - 400]);
    starts(
        &mixed,
        &[("an old one behind a new one stays", Some(300), None, 0, 10)],
    );
    let ahead = log(&[NOW + 50]);
    starts(
        &ahead,
        &[("committed by a clock that is ahead", Some(0), None, 0, 0)],
    );
}

#[test]
fn a_slice_without_a_time_is_older_than_any_limit() {
    let first_has_none = log(&[0, NOW]);
    starts(
        &first_has_none,
        &[
            ("the largest limit", Some(u64::MAX), None, 0, 10),
            ("no limit", None, None, 0, 0),
        ],
    );
}

#[test]
fn the_oldest_slices_go_while_the_bytes_left_stay_at_or_above_retention_bytes() {
    let four = log(&[NOW; 4]);
    starts(
        &four,
        &[
            ("as large as the limit", None, Some(400), 0, 0),
            ("less would be left than the limit", None, Some(301), 0, 0),
            ("the limit is left", None, Some(300), 0, 10),
            ("more than the limit is left", None, Some(201), 0, 10),
            ("nothing need be left: the end", None, Some(0), 0, 40),
        ],
    );
}

#[test]
fn retention_bytes_counts_what_retention_ms_left() {
    let four = log(&[NOW - 400, NOW - 300, NOW - 200, NOW - 100]);
    starts(
        &four,
        &[
            ("the size lets one more go", Some(299), Some(100), 0, 30),
            ("the size lets fewer go", Some(299), Some(300), 0, 20),
        ],
    );
}

#[test]
fn the_start_never_goes_back_and_records_before_it_do_not_count() {
    let four = log(&[NOW - 400, NOW - 300, NOW - 200, NOW - 100]);
    starts(
        &four,
        &[
            ("older ones are gone already", Some(300), None, 20, 20),
            (
                "two are left, as large as the limit",
                None,
                Some(200),
                20,
                20,
            ),
            ("two are left, and one may go", None, Some(100), 20, 30),
            ("a start inside a slice stays", Some(300), None, 25, 25),
            ("such a slice counts whole", None, Some(200), 25, 25),
            ("and goes whole", Some(199), None, 25, 30),
            ("an empty log", Some(0), Some(0), 40, 40),
        ],
    );
    starts(&[], &[("no slice", Some(0), Some(0), 7, 7)]);
}

/// The slices of a partition and where its log starts.
type Log<'a> = (&'a [LogSlice], u64);

/// A partition's slices, each the file record that lists it and the offset it ends at.
fn listed(slices: &[(u64, u64)]) -> Vec<LogSlice> {
    let slices = slices.iter().map(|&(seq, end)| LogSlice {
        seq: IngestSeq(seq),
        end,
        bytes: 100,
        created_ms: NOW,
    });
    slices.collect()
}

#[test]
fn the_trim_point_is_the_first_live_slice_of_any_partition() {
    let a = listed(&[(1, 10), (4, 20), (6, 30)]);
    let b = listed(&[(2, 5), (5, 9), (5, 12)]);
    let (a, b) = (&a[..], &b[..]);
    let rows: [(&str, &[Log], u64, u64); 13] = [
        ("nothing is dead", &[(a, 0), (b, 0)], 6, 1),
        ("the first live one is in 4", &[(a, 10), (b, 5)], 6, 4),
        ("the order does not matter", &[(b, 5), (a, 10)], 6, 4),
        ("a start inside a slice", &[(a, 19), (b, 12)], 6, 4),
        ("one of two slices in 5", &[(a, 20), (b, 9)], 6, 5),
        ("the last record", &[(a, 20), (b, 12)], 6, 6),
        ("every slice is dead", &[(a, 30), (b, 12)], 6, 7),
        ("a deleted topic is not listed", &[(b, 5)], 6, 5),
        ("an empty partition", &[(&[], 0), (&[], 7)], 6, 7),
        ("no partition at all", &[], 6, 7),
        ("nothing was committed", &[], 0, 1),
        ("a live one after the last to trim", &[(a, 20)], 4, 5),
        ("a live one just after it", &[(a, 20)], 5, 6),
    ];
    for (step, logs, as_of, expected) in rows {
        let point = trim_point(logs.iter().copied(), IngestSeq(as_of));
        assert_eq!(point, IngestSeq(expected), "{step}");
    }
}

const DAY: u64 = 86_400_000;

/// A time far enough from 0 that a window can have ended days before it.
const LATER: u64 = 100 * DAY;

/// Rows of 100 bytes, each the offset it ends at and how long ago its window ended, `None` for an
/// entry, whose window is not sealed.
fn rows(ends: &[(u64, Option<u64>)]) -> Vec<LogRow> {
    let rows = ends.iter().map(|&(end, ago)| LogRow {
        end,
        bytes: 100,
        closed_ms: ago.map(|ago| LATER - ago),
    });
    rows.collect()
}

/// Checks where a log of these rows starts after a pass at [`LATER`], for each of `steps`.
#[track_caller]
fn starts_over(rows: &[LogRow], steps: &[Row]) {
    for &(step, ms, bytes, start, expected) in steps {
        let after = Retention { ms, bytes }.start_over_rows(rows, start, LATER);
        assert_eq!(after, expected, "{step}");
    }
}

#[test]
fn a_window_that_ended_longer_ago_than_retention_ms_goes_and_the_first_that_did_not_stays() {
    let two = rows(&[(1_100, Some(8 * DAY)), (1_500, Some(6 * DAY))]);
    starts_over(
        &two,
        &[
            ("7 days", Some(7 * DAY), None, 1_000, 1_100),
            ("no limit", None, None, 1_000, 1_000),
            (
                "an age equal to the limit stays",
                Some(8 * DAY),
                None,
                1_000,
                1_000,
            ),
            ("a millisecond less", Some(8 * DAY - 1), None, 1_000, 1_100),
            ("both are older: the end", Some(0), None, 1_000, 1_500),
        ],
    );
    let mixed = rows(&[(10, Some(400)), (20, Some(100)), (30, Some(400))]);
    starts_over(
        &mixed,
        &[("an old one behind a new one stays", Some(300), None, 0, 10)],
    );
}

#[test]
fn an_entry_is_never_passed_and_no_sealed_window_after_it_is() {
    let entry_first = rows(&[(1_100, None), (1_500, Some(8 * DAY))]);
    starts_over(
        &entry_first,
        &[
            (
                "older than the retention",
                Some(7 * DAY),
                None,
                1_000,
                1_000,
            ),
            ("any age is", Some(0), None, 1_000, 1_000),
            ("nothing need be left", None, Some(0), 1_000, 1_000),
            ("both limits", Some(0), Some(0), 1_000, 1_000),
        ],
    );
    let entry_second = rows(&[(10, Some(400)), (20, None), (30, Some(400))]);
    starts_over(
        &entry_second,
        &[
            ("the window before it goes", Some(0), None, 0, 10),
            ("by its bytes too", None, Some(0), 0, 10),
            ("a start at the entry stays", Some(0), Some(0), 10, 10),
        ],
    );
}

#[test]
fn the_oldest_windows_go_while_the_bytes_left_stay_at_or_above_retention_bytes() {
    let four = rows(&[(10, Some(0)), (20, Some(0)), (30, Some(0)), (40, Some(0))]);
    starts_over(
        &four,
        &[
            ("as large as the limit", None, Some(400), 0, 0),
            ("less would be left than the limit", None, Some(301), 0, 0),
            ("the limit is left", None, Some(300), 0, 10),
            ("more than the limit is left", None, Some(201), 0, 10),
            ("nothing need be left: the end", None, Some(0), 0, 40),
        ],
    );
    let aged = rows(&[
        (10, Some(400)),
        (20, Some(300)),
        (30, Some(200)),
        (40, Some(100)),
    ]);
    starts_over(
        &aged,
        &[
            ("the size lets one more go", Some(299), Some(100), 0, 30),
            ("the size lets fewer go", Some(299), Some(300), 0, 20),
        ],
    );
}

#[test]
fn over_rows_the_start_never_goes_back_and_the_row_that_holds_it_is_passed_to_its_end() {
    let four = rows(&[
        (10, Some(400)),
        (20, Some(300)),
        (30, Some(200)),
        (40, Some(100)),
    ]);
    starts_over(
        &four,
        &[
            ("older ones are gone already", Some(300), None, 20, 20),
            (
                "two are left, as large as the limit",
                None,
                Some(200),
                20,
                20,
            ),
            ("two are left, and one may go", None, Some(100), 20, 30),
            ("a start inside a row stays", Some(300), None, 25, 25),
            ("such a row counts whole", None, Some(200), 25, 25),
            ("and goes whole", Some(199), None, 25, 30),
            ("an empty log", Some(0), Some(0), 40, 40),
            ("a start past every row", Some(0), Some(0), 50, 50),
        ],
    );
    starts_over(&[], &[("no row", Some(0), Some(0), 7, 7)]);
}

#[test]
fn a_window_that_ends_after_now_is_not_passed_and_nothing_after_it_is() {
    // The current window, which a file left in place counts in, ends up to a window ahead, and
    // a planner whose clock is ahead may have sealed a window that ends ahead of this clock.
    let ahead = [
        LogRow {
            end: 10,
            bytes: 100,
            closed_ms: Some(LATER - 400),
        },
        LogRow {
            end: 20,
            bytes: 100,
            closed_ms: Some(LATER + 300_000),
        },
        LogRow {
            end: 30,
            bytes: 100,
            closed_ms: Some(LATER - 400),
        },
    ];
    starts_over(
        &ahead,
        &[
            ("the one before it goes", Some(0), None, 0, 10),
            ("from it on nothing goes", Some(0), None, 10, 10),
            ("whatever the limit", Some(u64::MAX), None, 0, 0),
        ],
    );
}
