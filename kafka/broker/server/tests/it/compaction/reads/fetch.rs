//! Fetch through a connection once the data is compacted: what a consumer reads through entries,
//! window records and files left in place, the GETs and the bytes that it costs, and what a
//! fetch answers when a row or its object cannot be read.
use crate::common::{Conn, Serving, recorder};
use crate::compaction::reads::rows::{settle, trim};
use crate::compaction::workers::split::entries;
use crate::compaction::{WINDOW, each_file, plan_when_due};
use crate::fetch::{
    Limits, ROOM, ROOMY, all_fast, as_sent, bases, batches, bounds_reads, code, codes,
    compaction_of, fetch, files_put, gained, gets_after, left_in_place, object_name, of_t,
    partitions, produce, put_object, reader_beside, stored_at, through, timed, with_a_row,
    with_rows_by_hand, with_topic,
};
use crate::produce::records_of;
use crate::ranges::counted;
use crate::topics::create_ok;
use bytes::Bytes;
use mds_kafka_broker_core::lanes::Knobs;
use mds_kafka_broker_storage::values::{EntryValue, RowLevel, encode_counter};
use mds_kafka_protocol::fetch_response::PartitionData;
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{BatchAttribute, ErrorCode, FetchResponse};
use std::time::Duration;
use tokio::time::sleep;

/// The bytes of the batches of a partition of an answer.
fn bytes_sent(partition: &PartitionData) -> u64 {
    let sizes = batches(partition).iter().map(|batch| as_sent(batch).len());
    sizes.sum::<usize>() as u64
}

#[tokio::test(start_paused = true)]
async fn after_the_split_a_fetch_reads_its_entrys_range_once_and_counts_the_bytes_it_sends() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, mut conn, id) = with_topic().await;
    let mut sent = Vec::new();
    for count in [2, 3, 4] {
        sent.push(produce(&mut conn, "t", 0, count).await.1);
    }
    let (setup, compactor, mut planner) = compaction_of(&serving, Knobs::default());
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    // One range holds the three batches, with the offsets 0, 2 and 5 written into them.
    let rows = entries(&setup, of_t(0));
    let [(9, row)] = &rows[..] else {
        panic!("expected one entry, got {rows:?}");
    };
    assert_eq!((row.base, row.records), (Some(0), 9));
    let range = (row.object.clone(), row.start..row.start + row.len);

    let (_second, mut reader) = through(&serving, 1).await;
    let (reads, before) = (serving.bucket.reads().len(), counted(&metrics));
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [2, 5], "the batch that holds 3, and the next");
    assert_eq!(as_sent(&batches(found)[0]), sent[1]);
    assert_eq!(as_sent(&batches(found)[1]), sent[2]);
    assert_eq!(found.high_watermark, 9);
    assert_eq!(
        gets_after(&serving, reads),
        [range],
        "one GET, of the range"
    );
    let bytes = (sent[1].len() + sent[2].len()) as u64;
    assert_eq!(bytes_sent(found), bytes);
    let entry = [(0, 0), (1, bytes), (0, 0), (0, 0), (0, 0)];
    assert_eq!(gained(&metrics, before), entry);

    // A second fetch of that range makes no GET, and its bytes are counted.
    let before = counted(&metrics);
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 8, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [5]);
    assert_eq!(gets_after(&serving, reads).len(), 1);
    let kept = [(0, 0), (0, sent[2].len() as u64), (0, 0), (0, 0), (0, 0)];
    assert_eq!(gained(&metrics, before), kept);
}

#[tokio::test(start_paused = true)]
async fn after_the_seal_a_fetch_reads_the_index_object_and_a_range_and_keeps_both() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, mut conn, id) = with_topic().await;
    let mut sent = Vec::new();
    for count in [2, 3, 4] {
        sent.push(produce(&mut conn, "t", 0, count).await.1);
    }
    // Each file is a split into the fast lane, and the window is sealed once it has closed.
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    let ranges = entries(&setup, of_t(0));
    assert_eq!(ranges.len(), 3);
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let rows = entries(&setup, of_t(0));
    let [(9, row)] = &rows[..] else {
        panic!("expected one window record, got {rows:?}");
    };
    assert!(row.object.starts_with("ix/"), "{row:?}");
    let last = &ranges[2].1;

    let (_second, mut reader) = through(&serving, 1).await;
    let (reads, before) = (serving.bucket.reads().len(), counted(&metrics));
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 6, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [5]);
    assert_eq!(as_sent(&batches(found)[0]), sent[2]);
    let two = [
        (row.object.clone(), 0..u64::MAX),
        (last.object.clone(), last.start..last.start + last.len),
    ];
    assert_eq!(gets_after(&serving, reads), two);
    let window = [(0, 0), (0, 0), (2, sent[2].len() as u64), (0, 0), (0, 0)];
    assert_eq!(gained(&metrics, before), window);

    // Both are kept: the next fetch of that range makes no GET.
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 8, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [5]);
    assert_eq!(gets_after(&serving, reads).len(), 2);
    assert_eq!(
        gained(&metrics, before)[2].0,
        2,
        "GETs through the window record"
    );
}

#[tokio::test(start_paused = true)]
async fn a_file_left_in_place_is_fetched_with_its_offsets_written_in_and_fails_alone_when_gone() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    let (_, first) = produce(&mut conn, "t", 0, 2).await;
    let (_, second) = produce(&mut conn, "t", 0, 3).await;
    let (_, other) = produce(&mut conn, "t", 1, 4).await;
    // The second file is gone while it is split, so its slice stays where it lies.
    let name = files_put(&serving).remove(1);
    let stored = serving.bucket.object(&name).await.unwrap();
    let (setup, compactor, mut planner) = compaction_of(&serving, Knobs::default());
    let below_cluster = name.split_once('/').unwrap().1;
    setup.files.delete_object(below_cluster).await.unwrap();
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let rows = entries(&setup, of_t(0));
    let [(2, _), (5, left)] = &rows[..] else {
        panic!("expected an entry and a file left in place, got {rows:?}");
    };
    assert_eq!((left.object.as_str(), left.base), (below_cluster, Some(2)));
    assert!(left.left_in_lane.is_some(), "{left:?}");

    // While the object cannot be read, its partition fails and the other is answered.
    let asked = [(0, 3, ROOM), (1, 0, ROOM)];
    let (_second, mut reader) = through(&serving, 1).await;
    let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
    let storage = code(ErrorCode::KafkaStorageError);
    assert_eq!(codes(&answer), [(0, storage), (1, 0)]);
    let found = partitions(&answer);
    assert!(batches(found[0]).is_empty());
    assert_eq!(as_sent(&batches(found[1])[0]), other);

    // Once it is back, its batch is sent with the offset it has in the log.
    put_object(&serving.bucket, &name, stored).await;
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [0, 2]);
    assert_eq!(as_sent(&batches(found)[0]), first);
    assert_eq!(as_sent(&batches(found)[1]), second);
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 4, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [2], "inside its batch");
}

#[tokio::test(start_paused = true)]
async fn a_fetch_over_the_wire_answers_the_same_in_all_four_states() {
    let (serving, mut conn, id) = with_topic().await;
    for count in [2, 3, 4, 2] {
        produce(&mut conn, "t", 0, count).await;
    }
    let mut answers = Vec::new();
    let mut node = 0;
    let mut answer = async |state: &str| {
        node += 1;
        let (_other, mut reader) = through(&serving, node).await;
        let answer = fetch(&mut reader, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
        assert_eq!(bases(partitions(&answer)[0]), [2, 5, 9], "{state}");
        answers.push((state.to_owned(), answer));
    };
    answer("before the split").await;
    // A slow lane: each file is split, the window is closed out, and then it is sealed.
    let (setup, compactor, mut planner) = compaction_of(&serving, each_file());
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let mut rows = vec![entries(&setup, of_t(0))];
    answer("after the split").await;
    sleep(WINDOW).await;
    compactor.plan(&mut planner).await.unwrap();
    compactor.work().await.unwrap();
    rows.push(entries(&setup, of_t(0)));
    answer("after the closeout").await;
    settle(&setup, &compactor, &mut planner).await;
    rows.push(entries(&setup, of_t(0)));
    answer("after the seal").await;

    let shapes: Vec<(usize, bool)> = rows
        .iter()
        .map(|rows| (rows.len(), rows[0].1.object.starts_with("ix/")))
        .collect();
    assert_eq!(shapes, [(4, false), (1, false), (1, true)]);
    let (_, first) = &answers[0];
    for (state, answer) in &answers[1..] {
        assert_eq!(answer, first, "{state}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_fetch_runs_on_from_a_window_record_through_an_entry_into_data_not_yet_split() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, mut conn, id) = with_topic().await;
    let mut sent = Vec::new();
    for count in [2, 3] {
        sent.push(produce(&mut conn, "t", 0, count).await.1);
    }
    // The first window, sealed; a file of the next window, split; and a file not yet split.
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    sent.push(produce(&mut conn, "t", 0, 4).await.1);
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    sent.push(produce(&mut conn, "t", 0, 5).await.1);
    let rows = entries(&setup, of_t(0));
    let [(5, sealed), (9, entry)] = &rows[..] else {
        panic!("expected a window record and an entry, got {rows:?}");
    };
    assert!(sealed.object.starts_with("ix/") && entry.object.starts_with("ln/"));

    let (_second, mut reader) = through(&serving, 1).await;
    let (reads, before) = (serving.bucket.reads().len(), counted(&metrics));
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 1, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [0, 2, 5, 9], "in one answer");
    for (batch, sent) in batches(found).iter().zip(&sent) {
        assert_eq!(&as_sent(batch), sent);
    }
    assert_eq!(found.high_watermark, 14);
    // The index object and two ranges; the range of the entry; the level-0 file, whole.
    let size = |n: usize| sent[n].len() as u64;
    let each = [
        (1, size(3)),
        (1, size(2)),
        (3, size(0) + size(1)),
        (0, 0),
        (0, 0),
    ];
    assert_eq!(gained(&metrics, before), each);
    assert_eq!(gets_after(&serving, reads).len(), 5);
}

#[tokio::test(start_paused = true)]
async fn a_fetch_at_a_log_start_inside_a_range_returns_the_batch_that_holds_it() {
    let (serving, mut conn, id) = with_topic().await;
    for count in [2, 3, 4] {
        produce(&mut conn, "t", 0, count).await;
    }
    let (setup, compactor, mut planner) = compaction_of(&serving, Knobs::default());
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    assert_eq!(entries(&setup, of_t(0)).len(), 1, "one range");
    serving.fake.put(b"d/1/0/s", &encode_counter(3));

    let (_second, mut reader) = through(&serving, 1).await;
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [2, 5], "not the batch before it");
    assert_eq!(found.log_start_offset, Some(3));
    let below = fetch(&mut reader, 17, ("t", id), &[(0, 2, ROOM)], ROOMY).await;
    assert_eq!(codes(&below), [(0, code(ErrorCode::OffsetOutOfRange))]);
}

#[tokio::test(start_paused = true)]
async fn an_offset_whose_rows_were_deleted_is_out_of_range_once_the_start_has_moved() {
    let (serving, mut conn, id) = with_topic().await;
    for count in [2, 3, 4] {
        produce(&mut conn, "t", 0, count).await;
    }
    let (setup, compactor, mut planner) = compaction_of(&serving, each_file());
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let ends: Vec<u64> = entries(&setup, of_t(0)).iter().map(|row| row.0).collect();
    assert_eq!(ends, [2, 5, 9]);

    let (_second, mut reader) = through(&serving, 1).await;
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [0, 2, 5]);
    // The start moves and the rows below it go, while this broker still holds the old start.
    serving.fake.put(b"d/1/0/s", &encode_counter(5));
    for end in [2, 5] {
        serving.fake.delete(format!("d/1/0/l/{end:020}").as_bytes());
    }
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, code(ErrorCode::OffsetOutOfRange))]);
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 5, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [5]);
    assert_eq!(partitions(&answer)[0].log_start_offset, Some(5));
}

#[tokio::test(start_paused = true)]
async fn an_object_of_a_window_record_that_cannot_be_read_fails_its_partition_only() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    produce(&mut conn, "t", 0, 3).await;
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    let range = entries(&setup, of_t(0)).remove(0).1.object;
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let index = entries(&setup, of_t(0)).remove(0).1.object;
    assert!(index.starts_with("ix/") && range.starts_with("ln/"));
    // The other partition is in a file not yet split.
    produce(&mut conn, "t", 1, 2).await;

    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let storage = code(ErrorCode::KafkaStorageError);
    for (node, object) in [(1, &index), (2, &range)] {
        let name = object_name(&serving.bucket, object);
        let (_other, mut reader) = through(&serving, node).await;
        let reads = serving.bucket.reads().len();
        serving.bucket.unreadable_object(&name, true);
        let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
        assert_eq!(codes(&answer), [(0, storage), (1, 0)], "without {object}");
        let found = partitions(&answer);
        assert!(batches(found[0]).is_empty());
        assert_eq!(bases(found[1]), [0]);
        // The GET that failed is made again by the next fetch.
        serving.bucket.unreadable_object(&name, false);
        let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
        assert_eq!(codes(&answer), [(0, 0), (1, 0)], "with {object}");
        assert_eq!(bases(partitions(&answer)[0]), [0]);
        let gets = gets_after(&serving, reads);
        let of_object = gets.iter().filter(|(name, _)| name == object);
        assert_eq!(of_object.count(), 2, "{gets:?}");
    }

    // A range that S3 does not give costs the fetch one GET timeout, and its partition only.
    let (_other, mut reader) = through(&serving, 3).await;
    let kept = fetch(&mut reader, 17, ("t", id), &[(1, 0, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&kept)[0]), [0], "partition 1 is kept");
    serving.bucket.slow_reads(Duration::from_secs(600));
    let (answer, took) = timed(fetch(&mut reader, 17, ("t", id), &asked, ROOMY)).await;
    assert_eq!(codes(&answer), [(0, storage), (1, 0)]);
    assert_eq!(bases(partitions(&answer)[1]), [0]);
    assert!(took >= Duration::from_secs(5), "answered after {took:?}");
    assert!(took < Duration::from_secs(6), "answered after {took:?}");
}

#[tokio::test(start_paused = true)]
async fn a_file_left_in_place_whose_bytes_do_not_hold_its_rows_records_fails_its_partition() {
    let left = |object: &str| EntryValue {
        object: object.to_owned(),
        records: 30,
        base: Some(0),
        left_in_lane: Some("bf0".to_owned()),
        ..EntryValue::default()
    };
    let storage = code(ErrorCode::KafkaStorageError);
    // The row says 30 records. The bytes hold 40, or 20; a fetch is at the row's start, at its
    // last batch, or, where the bytes hold too few, past what they hold.
    let cases: [(&str, &[i32], i64, i32); 5] = [
        ("more, from the start", &[10, 10, 20], 0, ROOM),
        ("more, from the last batch", &[10, 10, 20], 25, ROOM),
        ("fewer, from the start", &[10, 10], 0, ROOM),
        ("fewer, past what they hold", &[10, 10], 25, ROOM),
        (
            "fewer, past what they hold, with little room",
            &[10, 10],
            20,
            1,
        ),
    ];
    for (step, held, offset, room) in cases {
        let (serving, mut conn, id) = with_rows_by_hand().await;
        let stored: Vec<Bytes> = held.iter().map(|&count| stored_at(0, count)).collect();
        with_a_row(&serving, left("wal/9/9"), 30, &stored).await;
        let asked = [(0, offset, room), (1, 0, ROOM)];
        let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
        assert_eq!(codes(&answer), [(0, storage), (1, 0)], "{step}");
        let found = partitions(&answer);
        assert!(batches(found[0]).is_empty(), "{step}: no batch is sent");
        assert_eq!(bases(found[1]), [0], "{step}: the other partition");
    }
    // The bytes that hold what the row says are sent, with their offsets written in.
    let (serving, mut conn, id) = with_rows_by_hand().await;
    let stored = [10, 10, 10].map(|count| stored_at(0, count));
    with_a_row(&serving, left("wal/9/9"), 30, &stored).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 15, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [10, 20]);
    // Bytes that are not whole batches fail their partition the same way.
    let (serving, mut conn, id) = with_rows_by_hand().await;
    let cut = stored_at(0, 30).slice(..70);
    with_a_row(&serving, left("wal/9/9"), 30, &[cut]).await;
    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
    assert_eq!(codes(&answer), [(0, storage), (1, 0)], "not whole batches");
}

#[tokio::test(start_paused = true)]
async fn a_row_of_a_lane_file_whose_first_batch_stores_another_offset_is_a_stored_fault() {
    let range = |base: u64| EntryValue {
        object: "ln/bf0/0/9/0".to_owned(),
        records: 30,
        base: Some(base),
        ..EntryValue::default()
    };
    // The batches of a lane file carry their offsets: 0, 10 and 20.
    let stored = [0, 10, 20].map(|base| stored_at(base, 10));
    let (serving, mut conn, id) = with_rows_by_hand().await;
    with_a_row(&serving, range(0), 30, &stored).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 15, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [10, 20]);

    // The same bytes under a row that says they start at 5: they are other batches.
    let (serving, mut conn, id) = with_rows_by_hand().await;
    serving.fake.put(b"d/1/0/l", &encode_counter(35));
    with_a_row(&serving, range(5), 35, &stored).await;
    let asked = [(0, 15, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
    let fault = code(ErrorCode::UnknownServerError);
    assert_eq!(codes(&answer), [(0, fault), (1, 0)]);
    let found = partitions(&answer);
    assert!(batches(found[0]).is_empty(), "no batch is sent");
    assert_eq!(bases(found[1]), [0]);
}

#[tokio::test(start_paused = true)]
async fn a_fetch_answers_no_batch_past_the_end_it_names() {
    let (serving, mut conn, id) = with_topic().await;
    let (_, first) = produce(&mut conn, "t", 0, 3).await;
    // A row for the offsets 0 to 2, and no file record: as after a split.
    let row = |records: u32| EntryValue {
        object: format!("split/{records}"),
        records,
        ..EntryValue::default()
    };
    with_a_row(&serving, row(3), 3, std::slice::from_ref(&first)).await;
    serving.fake.delete(format!("i/{:020}", 1).as_bytes());
    let (_second, mut reader) = through(&serving, 1).await;
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    let found = partitions(&answer)[0];
    assert_eq!((bases(found), found.high_watermark), (vec![0], 3));
    assert_eq!(as_sent(&batches(found)[0]), first);

    // Two more records are committed, and a row that holds them with the first three takes the
    // place of the first row, at once: the second broker still holds the end it read.
    serving.fake.put(b"d/1/0/l", &encode_counter(5));
    serving.fake.put(b"i", &encode_counter(2));
    let second = Bytes::from(records_of(2, b"value").batches.remove(0));
    with_a_row(&serving, row(5), 5, &[first.clone(), second]).await;
    serving.fake.delete(format!("d/1/0/l/{:020}", 3).as_bytes());
    let polls = bounds_reads(&serving);
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 1, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [0, 3]);
    let last = batches(found).last().unwrap();
    let end = last.base_offset + i64::from(last.record_count);
    assert!(
        found.high_watermark >= end,
        "a batch that ends at {end} under a high watermark of {}",
        found.high_watermark
    );
    assert_eq!(found.high_watermark, 5);
    assert_eq!(
        bounds_reads(&serving) - polls,
        1,
        "the bounds are read again"
    );
}

#[tokio::test(start_paused = true)]
async fn the_bytes_counted_are_those_sent_after_the_cut_and_once_when_a_fetch_gathers_twice() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 3).await[0];
    let mut sent = Vec::new();
    for partition in 0..3 {
        sent.push(produce(&mut conn, "t", partition, 2).await.1);
    }
    let size = sent[0].len();
    // Every partition is read, and the answer has room for the first batch and one more.
    let limits = Limits {
        max_bytes: i32::try_from(2 * size + size / 2).unwrap(),
        ..ROOMY
    };
    let asked = [(0, 0, ROOM), (1, 0, ROOM), (2, 0, ROOM)];
    let before = counted(&metrics);
    let answer = fetch(&mut conn, 17, ("t", id), &asked, limits).await;
    let found = partitions(&answer);
    let counts: Vec<usize> = found.iter().map(|p| batches(p).len()).collect();
    assert_eq!(counts, [1, 1, 0]);
    let unsplit = [(0, 2 * size as u64), (0, 0), (0, 0), (0, 0), (0, 0)];
    assert_eq!(gained(&metrics, before), unsplit, "two batches are sent");

    // A fetch that waits for more than is there reads the partition again when more arrives.
    let waiting = Limits {
        max_wait_ms: 10_000,
        min_bytes: i32::try_from(2 * size).unwrap(),
        max_bytes: 1 << 20,
    };
    let before = counted(&metrics);
    let mut other = serving.connect().await;
    let fetched = tokio::spawn(async move {
        let answer = fetch(&mut other, 17, ("t", id), &[(0, 0, ROOM)], waiting).await;
        bases(partitions(&answer)[0])
    });
    sleep(Duration::from_millis(500)).await;
    assert_eq!(gained(&metrics, before), [(0, 0); 5], "nothing is sent yet");
    produce(&mut conn, "t", 0, 2).await;
    assert_eq!(fetched.await.unwrap(), [0, 2]);
    assert_eq!(gained(&metrics, before), unsplit, "each batch once");
}

/// The code of each partition of an answer, and the base offsets of its batches.
fn sent(answer: &FetchResponse) -> Vec<(i16, Vec<i64>)> {
    let found = partitions(answer);
    found.iter().map(|p| (p.error_code, bases(p))).collect()
}

#[tokio::test(start_paused = true)]
async fn a_fetch_sends_what_it_read_before_a_file_left_in_place_that_is_gone() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    produce(&mut conn, "t", 0, 2).await;
    produce(&mut conn, "t", 0, 3).await;
    produce(&mut conn, "t", 1, 4).await;
    // The second file is gone while it is split, and stays gone: its offsets, 2 to 4, cannot be
    // read.
    let name = files_put(&serving).remove(1);
    let (setup, compactor, mut planner) = compaction_of(&serving, Knobs::default());
    let below_cluster = name.split_once('/').unwrap().1;
    setup.files.delete_object(below_cluster).await.unwrap();
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let ends: Vec<u64> = entries(&setup, of_t(0)).iter().map(|row| row.0).collect();
    assert_eq!(ends, [2, 5]);

    let (_second, mut reader) = through(&serving, 1).await;
    // From 0: the batch before the file is sent, with no error.
    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![0]), (0, vec![0])]);
    assert_eq!(partitions(&answer)[0].high_watermark, 5);
    // From 2, where the file begins: its error, and the other partition as before.
    let asked = [(0, 2, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
    let storage = code(ErrorCode::KafkaStorageError);
    assert_eq!(sent(&answer), [(storage, vec![]), (0, vec![0])]);
}

#[tokio::test(start_paused = true)]
async fn a_fetch_sends_what_it_read_before_a_row_that_leads_to_other_batches() {
    let range = |number: u32, base: u64, records: u32| EntryValue {
        object: format!("ln/bf0/0/9/{number}"),
        records,
        base: Some(base),
        ..EntryValue::default()
    };
    let (serving, mut conn, id) = with_rows_by_hand().await;
    // The first range holds the offsets 0 to 9. The row of the second says 10 to 29, and the
    // first batch of its bytes stores the offset 0.
    with_a_row(&serving, range(0, 0, 10), 10, &[stored_at(0, 10)]).await;
    let other = [0, 10].map(|base| stored_at(base, 10));
    with_a_row(&serving, range(1, 10, 20), 30, &other).await;

    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![0]), (0, vec![0])]);
    let asked = [(0, 10, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
    let fault = code(ErrorCode::UnknownServerError);
    assert_eq!(sent(&answer), [(fault, vec![]), (0, vec![0])]);
}

#[tokio::test(start_paused = true)]
async fn a_fetch_sends_what_it_read_before_a_level_0_file_that_cannot_be_read() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    produce(&mut conn, "t", 0, 2).await;
    produce(&mut conn, "t", 0, 3).await;
    produce(&mut conn, "t", 1, 4).await;
    let files = files_put(&serving);
    assert_eq!(files.len(), 3, "one file each: {files:?}");
    // A broker that wrote none of the files reads each from the bucket, and the second, which
    // holds the offsets 2 to 4, cannot be read.
    serving.bucket.unreadable_object(&files[1], true);
    let (_second, mut reader) = reader_beside(&serving).await;

    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![0]), (0, vec![0])]);
    let asked = [(0, 2, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
    let storage = code(ErrorCode::KafkaStorageError);
    assert_eq!(sent(&answer), [(storage, vec![]), (0, vec![0])]);
}

#[tokio::test(start_paused = true)]
async fn a_file_left_in_place_of_another_number_of_records_sends_no_batch_with_room_for_one() {
    let storage = code(ErrorCode::KafkaStorageError);
    // The row says 30 records, and its bytes hold 40, or 20. Each fetch has room for one batch.
    for held in [&[10, 10, 20][..], &[10, 10]] {
        let (serving, mut conn, id) = with_rows_by_hand().await;
        let stored: Vec<Bytes> = held.iter().map(|&count| stored_at(0, count)).collect();
        with_a_row(&serving, left_in_place("wal/9/9"), 30, &stored).await;
        for offset in [0, 10, 20] {
            let asked = [(0, offset, 1), (1, 0, ROOM)];
            let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
            let expected = [(storage, vec![]), (0, vec![0])];
            assert_eq!(sent(&answer), expected, "{held:?} from {offset}");
        }
    }
}

/// What a fetch of partition 0 of `t` from `offset` answers when its row ends past the end held
/// and the log start has moved to 120 meanwhile: its code, the base offsets of its batches, and
/// the start and the end it names.
async fn fetched_after_the_start_moved(offset: i64) -> (i16, Vec<i64>, (Option<i64>, i64)) {
    let row = |object: &str, records: u32| EntryValue {
        object: object.to_owned(),
        records,
        ..EntryValue::default()
    };
    let batch = stored_at(0, 50);
    let (serving, mut conn, id) = with_rows_by_hand().await;
    // Two rows for the offsets 0 to 99. The broker reads them, and so holds the bounds 0 and 100.
    serving.fake.put(b"d/1/0/l", &encode_counter(100));
    let one = std::slice::from_ref(&batch);
    with_a_row(&serving, row("split/a", 50), 50, one).await;
    with_a_row(&serving, row("split/b", 50), 100, one).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    let found = partitions(&answer)[0];
    assert_eq!((bases(found), found.high_watermark), (vec![0, 50], 100));

    // Through another broker 50 records more are committed, a row for the offsets 50 to 149
    // takes the place of the second, and the log start moves to 120.
    let longer = [batch.clone(), batch];
    with_a_row(&serving, row("split/c", 100), 150, &longer).await;
    serving.fake.put(b"d/1/0/l", &encode_counter(150));
    let second = format!("d/1/0/l/{:020}", 100);
    serving.fake.delete(second.as_bytes());
    serving.fake.put(b"d/1/0/s", &encode_counter(120));
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, offset, ROOM)], ROOMY).await;
    let found = partitions(&answer)[0];
    let names = (found.log_start_offset, found.high_watermark);
    (found.error_code, bases(found), names)
}

#[tokio::test(start_paused = true)]
async fn a_fetch_below_a_start_that_moved_before_the_bounds_are_read_again_is_out_of_range() {
    let out_of_range = code(ErrorCode::OffsetOutOfRange);
    let answered = fetched_after_the_start_moved(50).await;
    assert_eq!(answered, (out_of_range, vec![], (Some(-1), -1)));
}

#[tokio::test(start_paused = true)]
async fn a_fetch_that_read_a_batch_ends_at_a_start_that_moved_before_the_bounds_are_read_again() {
    // The batch read under the bounds held is sent, with the start and the end it was read under.
    let answered = fetched_after_the_start_moved(0).await;
    assert_eq!(answered, (0, vec![0], (Some(0), 100)));
}

/// What a fetch of partition 0 of `t` with room for one batch answers from each offset below
/// `end`: its code, and the base offset and the bytes of each batch.
async fn batch_of_each(conn: &mut Conn, id: [u8; 16], end: i64) -> Vec<(i16, Vec<(i64, Bytes)>)> {
    let mut found = Vec::new();
    for offset in 0..end {
        let answer = fetch(conn, 17, ("t", id), &[(0, offset, 1)], ROOMY).await;
        let partition = partitions(&answer)[0];
        let read = batches(partition).iter();
        let read = read.map(|batch| (batch.base_offset, as_sent(batch)));
        found.push((partition.error_code, read.collect()));
    }
    found
}

/// Produces a batch of each of `counts` records to partition 0 of `t`. Returns what
/// [`batch_of_each`] answers for them when each offset is read as it was sent.
async fn produced(conn: &mut Conn, counts: &[i32]) -> Vec<(i16, Vec<(i64, Bytes)>)> {
    let mut expected = Vec::new();
    for &count in counts {
        let (base, batch) = produce(conn, "t", 0, count).await;
        expected.extend((0..count).map(|_| (0, vec![(base, batch.clone())])));
    }
    expected
}

/// The first offset that `found` answers otherwise than `expected`.
#[track_caller]
fn first_other<T: PartialEq>(found: &[T], expected: &[T]) -> Option<usize> {
    assert_eq!(found.len(), expected.len());
    found
        .iter()
        .zip(expected)
        .position(|(one, other)| one != other)
}

#[tokio::test(start_paused = true)]
async fn a_fetch_of_any_offset_answers_the_same_batch_after_each_submit_of_a_swap() {
    // In a slow lane the closeout swaps the entries, and in a fast lane the seal does.
    for knobs in [each_file(), all_fast()] {
        let (serving, mut conn, id) = with_topic().await;
        let expected = produced(&mut conn, &[3; 120]).await;
        let (setup, compactor, mut planner) = compaction_of(&serving, knobs);
        settle(&setup, &compactor, &mut planner).await;
        trim(&setup);
        sleep(WINDOW).await;
        compactor.plan(&mut planner).await.unwrap();
        let job = setup.jobs().await.remove(0);
        let (_other, mut reader) = through(&serving, 1).await;

        // Each Submit is applied a second after it is sent, and every offset is fetched when the
        // rows have changed.
        serving.fake.slow_commits(Duration::from_secs(1));
        let mut seen: Vec<usize> = Vec::new();
        let looking = async {
            loop {
                let rows = entries(&setup, of_t(0)).len();
                if seen.last() != Some(&rows) {
                    let found = batch_of_each(&mut reader, id, 360).await;
                    let other = first_other(&found, &expected);
                    assert_eq!(other, None, "answered otherwise with {rows} rows");
                    seen.push(rows);
                }
                sleep(Duration::from_millis(400)).await;
            }
        };
        tokio::select! {
            ended = compactor.work() => ended.unwrap(),
            () = looking => unreachable!("it looks for ever"),
        }
        serving.fake.slow_commits(Duration::ZERO);
        // Before the swap; after its first Submit, which leaves the 22 oldest entries beside
        // the new row; and after its second.
        assert_eq!(seen, [120, 23, 1], "{:?}", job.work);
    }
}

#[tokio::test(start_paused = true)]
async fn a_fetch_reads_two_runs_of_one_block_and_the_file_left_in_place_between_them() {
    let (serving, mut conn, id) = with_topic().await;
    let mut expected = produced(&mut conn, &[10, 5, 10]).await;
    // The second file is gone while it is split: its 5 offsets stay where they lie.
    let name = files_put(&serving).remove(1);
    let stored = serving.bucket.object(&name).await.unwrap();
    let (setup, compactor, mut planner) = compaction_of(&serving, Knobs::default());
    let below_cluster = name.split_once('/').unwrap().1;
    setup.files.delete_object(below_cluster).await.unwrap();
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    expected.extend(produced(&mut conn, &[10]).await);
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    put_object(&serving.bucket, &name, stored).await;
    let rows = entries(&setup, of_t(0));
    let [(10, first), (15, between), (35, second)] = &rows[..] else {
        panic!("expected two window records about an entry, got {rows:?}");
    };
    let window = i32::from(RowLevel::Window);
    assert_eq!((first.level, first.base), (window, Some(0)));
    assert_eq!((second.level, second.base), (window, Some(15)));
    let block = |row: &EntryValue| (row.object.clone(), row.start, row.len);
    assert_eq!(block(first), block(second), "one block for both runs");
    assert_eq!(between.object, below_cluster);
    assert!(between.left_in_lane.is_some(), "{between:?}");

    let (_other, mut reader) = through(&serving, 1).await;
    let found = batch_of_each(&mut reader, id, 35).await;
    assert_eq!(first_other(&found, &expected), None);
    // And in one answer: a run, the file left in place, and the other run.
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![0, 10, 15, 25])]);
}

#[tokio::test(start_paused = true)]
async fn the_first_stored_offset_of_a_joined_range_and_of_each_range_of_a_window_record_passes() {
    // What the rows are, by the lane: how many, and the kind of object of the first.
    let (range, joined, sealed) = ((4, "ln"), (1, "ln"), (1, "ix"));
    let lanes = [
        ("slow", each_file(), vec![range, joined, sealed]),
        ("fast", all_fast(), vec![range, sealed]),
    ];
    for (lane, knobs, shapes) in lanes {
        let (serving, mut conn, id) = with_topic().await;
        let expected = produced(&mut conn, &[2, 3, 4, 2]).await;
        let (setup, compactor, mut planner) = compaction_of(&serving, knobs);
        settle(&setup, &compactor, &mut planner).await;
        trim(&setup);
        sleep(WINDOW).await;
        // After the split, and then after each job on the closed window: every offset is
        // fetched, those at the start of a range and those inside one.
        let mut seen = Vec::new();
        for node in 1.. {
            let rows = entries(&setup, of_t(0));
            seen.push((rows.len(), rows[0].1.object[..2].to_owned()));
            let (_other, mut reader) = through(&serving, node).await;
            let found = batch_of_each(&mut reader, id, 11).await;
            assert_eq!(first_other(&found, &expected), None, "{lane}: {seen:?}");
            compactor.plan(&mut planner).await.unwrap();
            if setup.jobs().await.is_empty() {
                break;
            }
            compactor.work().await.unwrap();
        }
        let seen: Vec<(usize, &str)> = seen.iter().map(|(rows, kind)| (*rows, &kind[..])).collect();
        assert_eq!(seen, shapes, "{lane}");
    }
}

/// The bytes of a control batch of one record, with `base` stored as its base offset.
fn marker_at(base: i64) -> Bytes {
    let control = BatchAttribute::default().control(true);
    let record = Record::builder()
        .offset_delta(0)
        .value(Some(Bytes::from_static(b"marker")));
    let batch = inflated::Batch::builder()
        .attributes(control.into())
        .last_offset_delta(0)
        .record(record);
    let mut batch = deflated::Batch::try_from(batch.build().unwrap()).unwrap();
    batch.base_offset = base;
    Bytes::from(batch)
}

#[tokio::test(start_paused = true)]
async fn a_range_whose_first_batch_is_a_control_batch_is_fetched_from_its_start_and_inside() {
    let (serving, mut conn, id) = with_rows_by_hand().await;
    let range = EntryValue {
        object: "ln/bf0/0/9/0".to_owned(),
        records: 30,
        base: Some(0),
        ..EntryValue::default()
    };
    // The batches of a lane file carry their offsets: a marker at 0, and records from 1 and 11.
    let stored = [marker_at(0), stored_at(1, 10), stored_at(11, 19)];
    with_a_row(&serving, range, 30, &stored).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![0, 1, 11])]);
    assert!(batches(partitions(&answer)[0])[0].is_control());
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 15, ROOM)], ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![11])], "from inside the range");
}
