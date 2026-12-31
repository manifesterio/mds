//! Where an offset lies among the file records held in memory.
use mds_kafka_broker_core::ids::{FileName, IngestSeq, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_core::retention::LogSlice;
use mds_kafka_broker_storage::files::Slice;
use mds_kafka_broker_storage::log::{Bounds, FileRecord};
use mds_kafka_broker_storage::recent::{Lookup, Recent};

fn at(partition: u32) -> TopicPartition {
    TopicPartition {
        topic: TopicNum(17),
        partition,
    }
}

fn name(seq: u64) -> FileName {
    FileName { run: RunId(9), seq }
}

/// A slice of `at` that starts at byte `start` and holds `records` records of 10 bytes each.
fn slice(at: TopicPartition, start: u64, records: u32) -> Slice {
    Slice {
        at,
        start,
        len: u64::from(records) * 10,
        records,
    }
}

fn record(seq: u64, slices: &[Slice]) -> FileRecord {
    FileRecord {
        seq: IngestSeq(seq),
        file: name(seq),
        created_ms: 0,
        slices: slices.to_vec(),
    }
}

fn bounds(end: u64, as_of: u64) -> Bounds {
    Bounds {
        start: 0,
        end,
        as_of: IngestSeq(as_of),
    }
}

fn found(seq: u64, start: u64, base: u64, records: u32) -> Lookup {
    Lookup::Found {
        file: name(seq),
        range: start..start + u64::from(records) * 10,
        base,
        records,
    }
}

fn holding(after: u64, records: Vec<FileRecord>) -> Recent {
    let mut recent = Recent::starting_after(IngestSeq(after));
    for record in records {
        recent.push(record).unwrap();
    }
    recent
}

/// What `find` answers for each `(partition, offset, bounds)` of a row, against the same records.
struct Row {
    step: &'static str,
    after: u64,
    records: Vec<FileRecord>,
    finds: Vec<(TopicPartition, u64, Bounds, Lookup)>,
}

#[test]
fn offsets_are_found_by_counting_back_from_the_end_the_bounds_give() {
    let (a, b) = (at(0), at(1));
    let rows = [
        Row {
            step: "one record",
            after: 0,
            records: vec![record(1, &[slice(a, 0, 5)])],
            finds: vec![
                (a, 0, bounds(5, 1), found(1, 0, 0, 5)),
                (a, 4, bounds(5, 1), found(1, 0, 0, 5)),
            ],
        },
        Row {
            step: "the example: record 9001 holds 50 of a partition that ended at 1250",
            after: 9000,
            records: vec![record(9001, &[slice(a, 0, 50)])],
            finds: vec![
                (a, 1200, bounds(1250, 9001), found(9001, 0, 1200, 50)),
                (a, 1249, bounds(1250, 9001), found(9001, 0, 1200, 50)),
                (a, 1199, bounds(1250, 9001), Lookup::Before),
            ],
        },
        Row {
            step: "other partitions between",
            after: 0,
            records: vec![
                record(1, &[slice(a, 0, 3), slice(b, 30, 2)]),
                record(2, &[slice(b, 0, 4)]),
                record(3, &[slice(a, 0, 2)]),
            ],
            finds: vec![
                (a, 0, bounds(5, 3), found(1, 0, 0, 3)),
                (a, 2, bounds(5, 3), found(1, 0, 0, 3)),
                (a, 3, bounds(5, 3), found(3, 0, 3, 2)),
                (b, 1, bounds(6, 3), found(1, 30, 0, 2)),
                (b, 2, bounds(6, 3), found(2, 0, 2, 4)),
                (b, 5, bounds(6, 3), found(2, 0, 2, 4)),
            ],
        },
        Row {
            step: "a partition twice in one record runs on from one slice to the next",
            after: 0,
            records: vec![record(
                1,
                &[slice(a, 0, 3), slice(b, 30, 1), slice(a, 40, 2)],
            )],
            finds: vec![
                (a, 2, bounds(5, 1), found(1, 0, 0, 3)),
                (a, 3, bounds(5, 1), found(1, 40, 3, 2)),
                (a, 4, bounds(5, 1), found(1, 40, 3, 2)),
            ],
        },
        Row {
            step: "bounds read at an older record than the last held",
            after: 0,
            records: vec![
                record(1, &[slice(a, 0, 2)]),
                record(2, &[slice(a, 0, 2)]),
                record(3, &[slice(a, 0, 2)]),
            ],
            finds: vec![
                (a, 1, bounds(4, 2), found(1, 0, 0, 2)),
                (a, 3, bounds(4, 2), found(2, 0, 2, 2)),
                (a, 4, bounds(4, 2), Lookup::Before),
                (a, 5, bounds(4, 2), Lookup::Before),
                (a, 3, bounds(6, 3), found(2, 0, 2, 2)),
                (a, 5, bounds(6, 3), found(3, 0, 4, 2)),
            ],
        },
        Row {
            step: "an offset before every record held",
            after: 10,
            records: vec![record(11, &[slice(a, 0, 3)])],
            finds: vec![
                (a, 9, bounds(13, 11), Lookup::Before),
                (a, 10, bounds(13, 11), found(11, 0, 10, 3)),
                (b, 0, bounds(4, 11), Lookup::Before),
            ],
        },
        Row {
            step: "bounds read after records not held yet",
            after: 0,
            records: vec![record(1, &[slice(a, 0, 3)])],
            finds: vec![
                (a, 1, bounds(5, 2), Lookup::Behind),
                (a, 4, bounds(5, 2), Lookup::Behind),
            ],
        },
    ];
    for row in rows {
        let recent = holding(row.after, row.records);
        for (partition, offset, bounds, expected) in row.finds {
            let found = recent.find(partition, offset, bounds);
            assert_eq!(found, expected, "{}: {partition:?} at {offset}", row.step);
        }
    }
}

#[test]
fn a_record_is_added_only_when_it_is_the_next() {
    let mut recent = Recent::starting_after(IngestSeq(4));
    assert_eq!(recent.through(), IngestSeq(4));
    let skipped = record(6, &[slice(at(0), 0, 1)]);
    assert_eq!(recent.push(skipped.clone()), Err(skipped));
    let next = record(5, &[slice(at(0), 0, 1)]);
    assert_eq!(recent.push(next.clone()), Ok(()));
    assert_eq!(recent.through(), IngestSeq(5));
    assert_eq!(
        recent.push(next.clone()),
        Err(next),
        "the same record twice"
    );
    assert_eq!(recent.through(), IngestSeq(5));
    assert_eq!(recent.find(at(0), 0, bounds(1, 5)), found(5, 0, 0, 1));
}

/// The place, end, bytes and commit time of each slice of `at` up to the record of `bounds`.
fn slices(recent: &Recent, at: TopicPartition, bounds: Bounds) -> Vec<(u64, u64, u64, u64)> {
    let slices = recent.slices(at, bounds);
    let row = |s: &LogSlice| (s.seq.0, s.end, s.bytes, s.created_ms);
    slices.iter().map(row).collect()
}

#[test]
fn the_slices_of_a_partition_are_listed_oldest_first_with_the_offset_each_ends_at() {
    let (a, b) = (at(0), at(1));
    let committed = |seq, created_ms, slices: &[Slice]| FileRecord {
        created_ms,
        ..record(seq, slices)
    };
    let recent = holding(
        10,
        vec![
            committed(11, 0, &[slice(a, 0, 3), slice(b, 30, 2)]),
            committed(12, 500, &[slice(b, 0, 4)]),
            committed(13, 700, &[slice(a, 0, 2), slice(b, 20, 1), slice(a, 30, 5)]),
        ],
    );
    let all = [(11, 103, 30, 0), (13, 105, 20, 700), (13, 110, 50, 700)];
    assert_eq!(slices(&recent, a, bounds(110, 13)), all);
    let to_12 = [(11, 2, 20, 0), (12, 6, 40, 500)];
    assert_eq!(slices(&recent, b, bounds(6, 12)), to_12, "older bounds");
    assert_eq!(slices(&recent, at(2), bounds(0, 13)), [], "no record");
    assert_eq!(
        slices(&recent, a, bounds(112, 14)),
        [],
        "bounds read after a record not held yet: no end can be told"
    );
}

/// One slice of 2 records of partition 0 in each record from `first` to `last`.
fn records(first: u64, last: u64) -> Vec<FileRecord> {
    let slices = [slice(at(0), 0, 2)];
    (first..=last).map(|seq| record(seq, &slices)).collect()
}

/// The records of partition 0 held, up to the record `as_of`.
fn held(recent: &Recent, as_of: u64) -> Vec<u64> {
    let slices = recent.slices(at(0), bounds(100, as_of));
    slices.iter().map(|slice| slice.seq.0).collect()
}

#[test]
fn a_record_past_the_next_one_shows_that_those_before_it_were_trimmed() {
    let mut recent = Recent::starting_after(IngestSeq(0));
    let follow = |recent: &mut Recent, records: Vec<FileRecord>| {
        for record in records {
            recent.follow(record);
        }
    };
    follow(&mut recent, records(4, 6));
    assert_eq!(recent.through(), IngestSeq(6), "the first that exists is 4");
    assert_eq!(held(&recent, 6), [4, 5, 6]);
    follow(&mut recent, records(5, 7));
    assert_eq!(held(&recent, 7), [4, 5, 6, 7], "two were held already");
    follow(&mut recent, records(10, 11));
    assert_eq!(recent.through(), IngestSeq(11));
    assert_eq!(held(&recent, 11), [10, 11], "8 and 9 are gone");
    follow(&mut recent, records(8, 9));
    assert_eq!(held(&recent, 11), [10, 11], "read before they went");
    // The partition ends at 100 after the record 11: the two held are its last 4 offsets.
    for (offset, expected) in [
        (95, Lookup::Before),
        (96, found(10, 0, 96, 2)),
        (99, found(11, 0, 98, 2)),
    ] {
        let found = recent.find(at(0), offset, bounds(100, 11));
        assert_eq!(found, expected, "offset {offset}");
    }
    let old = recent.find(at(0), 91, bounds(92, 7));
    assert_eq!(old, Lookup::Before, "bounds read before the trim");
}

#[test]
fn dropping_what_was_trimmed_leaves_the_answers_for_the_rest() {
    let mut recent = holding(0, records(1, 5));
    recent.push(record(6, &[slice(at(1), 0, 3)])).unwrap();
    let offsets = || 94..100;
    let find = |recent: &Recent| {
        let find = |offset| recent.find(at(0), offset, bounds(100, 6));
        offsets().map(find).collect::<Vec<_>>()
    };
    let before = find(&recent);
    for first in [3, 3, 1] {
        recent.drop_before(IngestSeq(first));
        assert_eq!(held(&recent, 6), [3, 4, 5], "before {first}");
        assert_eq!(recent.through(), IngestSeq(6), "before {first}");
        assert_eq!(find(&recent), before, "before {first}");
    }
    let gone = recent.find(at(0), 93, bounds(100, 6));
    assert_eq!(gone, Lookup::Before);
    recent.drop_before(IngestSeq(6));
    assert_eq!(held(&recent, 6), [0; 0]);
    let other = recent.find(at(1), 9, bounds(10, 6));
    assert_eq!(other, found(6, 0, 7, 3), "another partition");
    recent.drop_before(IngestSeq(9));
    assert_eq!(recent.through(), IngestSeq(8), "7 and 8 are gone too");
    recent.push(records(9, 9).remove(0)).unwrap();
    assert_eq!(held(&recent, 9), [9], "the next record");
}
