//! Choosing the batches of a fetch answer from the bytes a partition's slice holds.
use bytes::Bytes;
use mds_kafka_broker_core::fetch::{Hit, Malformed, Picked, first_since, largest_above, pick};
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{BatchAttribute, Compression, TimestampType};

/// A batch of `count` records, as a producer sends it: its base offset is 0.
fn sent(count: i32) -> deflated::Batch {
    let mut builder = inflated::Batch::builder()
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

/// Batches of 3, 2 and 4 records stored one after the other, the first at offset 10: they hold the
/// offsets 10..13, 13..15 and 15..19.
struct Stored {
    bytes: Bytes,
    sent: Vec<deflated::Batch>,
    sizes: Vec<usize>,
}

fn stored() -> Stored {
    let sent: Vec<deflated::Batch> = [3, 2, 4].into_iter().map(sent).collect();
    let encoded: Vec<Bytes> = sent.iter().cloned().map(Bytes::from).collect();
    Stored {
        sizes: encoded.iter().map(Bytes::len).collect(),
        bytes: encoded.concat().into(),
        sent,
    }
}

const BASE: u64 = 10;

/// The base offsets of the batches picked.
fn bases(picked: &Picked) -> Vec<i64> {
    picked.batches.iter().map(|b| b.base_offset).collect()
}

#[test]
fn the_batch_that_holds_the_offset_and_those_after_it_are_picked() {
    let stored = stored();
    let all = usize::MAX;
    let rows = [
        (10, vec![10, 13, 15], 19),
        (11, vec![10, 13, 15], 19),
        (12, vec![10, 13, 15], 19),
        (13, vec![13, 15], 19),
        (14, vec![13, 15], 19),
        (15, vec![15], 19),
        (18, vec![15], 19),
        (19, vec![], 19),
    ];
    for (offset, expected, next_offset) in rows {
        let picked = pick(&stored.bytes, BASE, offset, all, false).unwrap();
        assert_eq!(
            bases(&picked),
            expected,
            "base offsets from offset {offset}"
        );
        assert_eq!(picked.next_offset, next_offset, "next offset from {offset}");
    }
}

#[test]
fn each_batch_carries_its_base_offset_and_is_otherwise_unchanged() {
    let stored = stored();
    let picked = pick(&stored.bytes, BASE, 10, usize::MAX, false).unwrap();
    assert_eq!(picked.batches.len(), 3);
    for (picked, (sent, base)) in picked
        .batches
        .iter()
        .zip(stored.sent.iter().zip([10, 13, 15]))
    {
        assert_eq!(picked.base_offset, base);
        let mut back = picked.clone();
        back.base_offset = 0;
        assert_eq!(&back, sent, "the batch with its base offset put back");
        assert_eq!(back.computed_crc(), sent.crc, "the CRC still holds");
    }
    assert_eq!(picked.bytes, stored.bytes.len());
}

#[test]
fn a_batch_that_would_pass_the_room_is_not_taken() {
    let stored = stored();
    let [first, second, _] = stored.sizes[..] else {
        panic!("three batches");
    };
    let rows = [
        (first + second, vec![10, 13], first + second, 15),
        (first + second - 1, vec![10], first, 13),
        (first, vec![10], first, 13),
        (first - 1, vec![], 0, 10),
        (0, vec![], 0, 10),
    ];
    for (room, expected, bytes, next_offset) in rows {
        let picked = pick(&stored.bytes, BASE, 10, room, false).unwrap();
        assert_eq!(bases(&picked), expected, "base offsets in {room} bytes");
        assert_eq!(
            (picked.bytes, picked.next_offset),
            (bytes, next_offset),
            "room {room}"
        );
    }
}

#[test]
fn the_first_batch_is_taken_whatever_its_size_when_at_least_one_is_asked() {
    let stored = stored();
    let picked = pick(&stored.bytes, BASE, 10, 1, true).unwrap();
    assert_eq!(bases(&picked), [10]);
    assert_eq!((picked.bytes, picked.next_offset), (stored.sizes[0], 13));
    let inside = pick(&stored.bytes, BASE, 14, 1, true).unwrap();
    assert_eq!(bases(&inside), [13], "the batch that holds the offset");
    let none = pick(&stored.bytes, BASE, 11, 1, false).unwrap();
    assert_eq!(bases(&none), Vec::<i64>::new());
    assert_eq!(
        none.next_offset, 11,
        "the offset asked, not the batch's base"
    );
}

#[test]
fn bytes_that_end_inside_a_batch_are_malformed() {
    let stored = stored();
    let cut = |len: usize| stored.bytes.slice(..len);
    let whole = stored.bytes.len();
    for len in [whole - 1, stored.sizes[0] + 5, stored.sizes[0] + 61, 5, 61] {
        let picked = pick(&cut(len), BASE, 10, usize::MAX, false);
        assert_eq!(picked, Err(Malformed), "cut to {len} bytes");
    }
    assert_eq!(
        pick(&cut(stored.sizes[0]), BASE, 10, usize::MAX, false).map(|p| p.batches.len()),
        Ok(1),
        "bytes that end at a batch's end"
    );
}

/// A batch with a record at each of `times`, with `attributes`, as a producer sends it.
fn timed(times: &[i64], attributes: BatchAttribute) -> deflated::Batch {
    let base = times[0];
    let max = times.iter().copied().max().unwrap();
    let mut builder = inflated::Batch::builder()
        .attributes(attributes.into())
        .base_timestamp(base)
        .max_timestamp(max)
        .last_offset_delta(i32::try_from(times.len()).unwrap() - 1);
    for (offset, time) in (0..).zip(times) {
        builder = builder.record(
            Record::builder()
                .offset_delta(offset)
                .timestamp_delta(time - base)
                .value(Some(Bytes::from(vec![b'x'; 10]))),
        );
    }
    deflated::Batch::try_from(builder.build().unwrap()).unwrap()
}

/// The batches stored from offset 10: of 3 records at 100, 300 and 200 (offsets 10 to 12), 2 at 50
/// and 60 compressed with gzip (13 and 14), 4 at 400, 10, 500 and 20 (15 to 18), and 2 that the
/// log append time of 700 stamped (19 and 20), whatever their records say.
fn by_time() -> Vec<deflated::Batch> {
    let plain = BatchAttribute::default;
    let stamped = plain().timestamp(TimestampType::LogAppendTime);
    let mut last = timed(&[0, 0], stamped);
    last.set_timestamps(TimestampType::LogAppendTime, 0, 700)
        .unwrap();
    vec![
        timed(&[100, 300, 200], plain()),
        timed(&[50, 60], plain().compression(Compression::Gzip)),
        timed(&[400, 10, 500, 20], plain()),
        last,
    ]
}

fn joined(batches: &[deflated::Batch]) -> Bytes {
    let encoded: Vec<Bytes> = batches.iter().cloned().map(Bytes::from).collect();
    encoded.concat().into()
}

fn hit(offset: u64, timestamp: i64) -> Hit {
    Hit { offset, timestamp }
}

#[test]
fn the_first_record_at_or_after_a_time_and_an_offset_is_found() {
    let stored = joined(&by_time());
    let rows = [
        (10, 0, Some(hit(10, 100))),
        (10, 100, Some(hit(10, 100))),
        (10, 101, Some(hit(11, 300))),
        (10, 250, Some(hit(11, 300))),
        (10, 301, Some(hit(15, 400))),
        (10, 450, Some(hit(17, 500))),
        (10, 501, Some(hit(19, 700))),
        (10, 700, Some(hit(19, 700))),
        (10, 701, None),
        (11, 0, Some(hit(11, 300))),
        (12, 0, Some(hit(12, 200))),
        (13, 0, Some(hit(13, 50))),
        (14, 55, Some(hit(14, 60))),
        (16, 0, Some(hit(16, 10))),
        (20, 0, Some(hit(20, 700))),
        (21, 0, None),
        (10, i64::MAX, None),
    ];
    for (from, time, expected) in rows {
        let found = first_since(&stored, BASE, from, time).unwrap();
        assert_eq!(found, expected, "from offset {from}, at time {time}");
    }
}

#[test]
fn a_batch_whose_header_has_no_such_time_is_not_opened() {
    let batches = by_time();
    let mut broken = batches[1].clone();
    broken.record_data = Bytes::from(vec![0xAB; broken.record_data.len()]);
    let stored = joined(&[batches[0].clone(), broken, batches[2].clone()]);
    assert_eq!(
        first_since(&stored, BASE, 10, 301).unwrap(),
        Some(hit(15, 400)),
        "the header of the broken batch says 60 at most"
    );
    assert_eq!(
        first_since(&stored, BASE, 10, 40),
        Ok(Some(hit(10, 100))),
        "found before the broken batch is reached"
    );
    assert_eq!(
        first_since(&stored, BASE, 13, 40),
        Err(Malformed),
        "the broken batch has to be opened"
    );
}

#[test]
fn stored_bytes_that_are_not_whole_batches_are_malformed() {
    let stored = joined(&by_time());
    let cut = stored.slice(..stored.len() - 5);
    assert_eq!(first_since(&cut, BASE, 10, 701), Err(Malformed));
    assert_eq!(largest_above(&cut, BASE, 10, -1), Err(Malformed));
}

#[test]
fn the_largest_timestamp_is_found_at_its_first_offset() {
    let batches = by_time();
    let all = joined(&batches);
    let tied = joined(&[batches[0].clone(), batches[0].clone()]);
    let rows = [
        (&all, 10, -1, Some(hit(19, 700))),
        (&all, 10, 699, Some(hit(19, 700))),
        (&all, 10, 700, None),
        (&all, 20, -1, Some(hit(20, 700))),
        (&all, 21, -1, None),
        (&joined(&batches[..3]), 10, -1, Some(hit(17, 500))),
        (&joined(&batches[..3]), 12, -1, Some(hit(17, 500))),
        (&joined(&batches[..1]), 12, -1, Some(hit(12, 200))),
        (&joined(&batches[..1]), 10, 300, None),
        (&tied, 10, -1, Some(hit(11, 300))),
        (&tied, 12, -1, Some(hit(14, 300))),
    ];
    for (stored, from, floor, expected) in rows {
        let found = largest_above(stored, BASE, from, floor).unwrap();
        assert_eq!(found, expected, "from offset {from}, above {floor}");
    }
}
