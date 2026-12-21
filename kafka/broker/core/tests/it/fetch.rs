//! Choosing the batches of a fetch answer from the bytes a partition's slice holds.
use bytes::Bytes;
use mds_kafka_broker_core::fetch::{Malformed, Picked, pick};
use mds_kafka_protocol::record::{Record, deflated, inflated};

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
