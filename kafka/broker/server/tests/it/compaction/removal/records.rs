//! The file records once their files are split: the plan deletes them up to the watermark, a
//! broker drops them at its pass, and a read goes through the rows, also when a replica does
//! not show a row yet, when a file is gone under a record still held, and when a GET fails
//! below a log start that has moved.
use crate::common::{Conn, Serving, recorder};
use crate::compaction::reads::rows::{settle, trim};
use crate::compaction::workers::split::{batches_from, entries, reader};
use crate::compaction::{Setup, at, batch, fast, plan_when_due};
use crate::fetch::{
    self, ROOM, ROOMY, all_fast, codes, compaction_of, gained, object_name, partitions, with_a_row,
    with_rows_by_hand,
};
use crate::list_offsets::one;
use crate::ranges::counted;
use bytes::Bytes;
use mds_kafka_broker_core::ids::TopicPartition;
use mds_kafka_broker_core::lanes::Knobs;
use mds_kafka_broker_server::compaction::{Compactor, Planner};
use mds_kafka_broker_server::ranges::Served;
use mds_kafka_broker_server::reader::{ReadError, Reader};
use mds_kafka_broker_storage::files::FileError;
use mds_kafka_broker_storage::keys::dead_file_at;
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::log::Bounds;
use mds_kafka_broker_storage::values::{EntryValue, encode_counter};
use mds_kafka_protocol::{ErrorCode, FetchResponse};
use std::time::Duration;
use tokio::time::sleep;

/// The numbers of the file records left.
fn records(setup: &Setup) -> Vec<u64> {
    let number = |key: &Vec<u8>| std::str::from_utf8(&key[2..]).unwrap().parse().unwrap();
    setup.fake.keys(b"i/").iter().map(number).collect()
}

/// The numbers of the level-0 files of the run that are queued to be deleted.
fn queued(setup: &Setup) -> Vec<u64> {
    let keys = setup.fake.keys(b"gc/42/");
    let seq = |key: &Vec<u8>| dead_file_at(key).unwrap().file.seq;
    keys.iter().map(seq).collect()
}

/// Three files of `orders`-0, 10 records each, split as one job that is done and not finished,
/// and a fourth file that no split has yet.
async fn three_split() -> (Setup, Compactor, Planner) {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    for _ in 0..3 {
        setup.commit(&[(at(orders, 0), 10, batch(10, 300))]).await;
    }
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    setup.commit(&[(at(orders, 0), 10, batch(10, 300))]).await;
    (setup, compactor, planner)
}

#[tokio::test(start_paused = true)]
async fn a_plan_deletes_the_file_records_up_to_the_watermark_right_after_its_finish() {
    let (setup, compactor, mut planner) = three_split().await;
    assert_eq!(records(&setup), [1, 2, 3, 4]);
    let before = setup.fake.submits().len();
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(records(&setup), [4], "the one that is not split stays");
    let submits = setup.submits_after(before);
    let moved = |ops: &Vec<String>| ops.iter().any(|op| op == "put pl/wm");
    let finish = submits.iter().position(moved).unwrap();
    let gone = [1, 2, 3].map(|seq| format!("delete i/{seq:020}"));
    assert_eq!(
        submits[finish + 1],
        gone,
        "in order, after the watermark moved"
    );
    // The finish queued the files, and the deletion of the records queues and deletes nothing.
    assert_eq!(queued(&setup), [1, 2, 3]);
    assert_eq!(setup.bucket.deletes().len(), 0);

    // The next plans find no record up to the watermark, and write nothing for that.
    let before = setup.fake.submits().len();
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.fake.submits().len(), before);
    assert_eq!(records(&setup), [4]);
}

#[tokio::test(start_paused = true)]
async fn a_new_planner_deletes_the_records_that_one_which_stopped_after_its_finish_left() {
    let (setup, compactor, mut planner) = three_split().await;
    setup.fake.delete(b"i/00000000000000000004");
    // The planner stops between the finish and the deletion of the records.
    setup.fake.lose_writes_of(Some(b"i/00000000000000000001"));
    let stopped = compactor.plan(&mut planner).await;
    let Err(StoreError::OutcomeUnknown) = stopped else {
        panic!("expected OutcomeUnknown, got {stopped:?}");
    };
    setup.fake.lose_writes_of(None);
    assert_eq!(setup.fake.value(b"pl/wm"), Some(encode_counter(3)));
    assert_eq!(records(&setup), [1, 2, 3]);

    // The cluster gets no more files, and another broker is the planner: it finishes nothing.
    let other = setup.compactor(1, Knobs::default());
    other.plan(&mut Planner::default()).await.unwrap();
    assert_eq!(records(&setup), Vec::<u64>::new());
    assert_eq!(queued(&setup), [1, 2, 3], "no file is queued again");
}

#[tokio::test(start_paused = true)]
async fn the_record_of_a_file_left_in_place_goes_and_its_file_is_not_queued() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    setup.commit(&[(partition, 10, batch(10, 300))]).await;
    setup.commit(&[(partition, 20, batch(20, 500))]).await;
    setup.fake.put(b"w/42/2", b"committed");
    let stored = setup.delete(2).await;
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    let rows = entries(&setup, partition);
    assert_eq!(rows[1].1.object, "wal/42/2");
    assert_eq!(records(&setup), Vec::<u64>::new());
    assert_eq!(queued(&setup), [1]);
    assert_eq!(setup.fake.value(b"w/42/2").unwrap(), b"committed");

    // Once a person has put the object back, its offsets are read through the row.
    fetch::put_object(&setup.bucket, "c1/wal/42/2", stored).await;
    let read = batches_from(&reader(&setup), partition, 0).await;
    assert_eq!(
        read.iter().map(|batch| batch.0).collect::<Vec<_>>(),
        [0, 10]
    );
}

#[tokio::test(start_paused = true)]
async fn a_broker_reads_the_files_of_the_records_it_holds_until_its_pass_and_then_the_rows() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, mut conn, id) = fetch::with_topic().await;
    let sent = fetch::produce(&mut conn, "t", 0, 3).await.1;
    let read = |answer: &FetchResponse| {
        assert_eq!(codes(answer), [(0, 0)]);
        let mut batch = fetch::batches(partitions(answer)[0])[0].clone();
        batch.base_offset = 0;
        Bytes::from(batch)
    };
    let topic = ("t", id);
    let answer = fetch::fetch(&mut conn, 17, topic, &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(read(&answer), sent);

    // The file is split, and the plan that finishes the split deletes its record.
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    assert_eq!(records(&setup), Vec::<u64>::new());
    let before = counted(&metrics);
    let answer = fetch::fetch(&mut conn, 17, topic, &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(read(&answer), sent);
    let none = [(0, 0); 5];
    assert_eq!(gained(&metrics, before).map(|(gets, _)| (gets, 0)), none);

    // A broker started now holds no record, and reads through the row.
    let (_other, mut beside) = fetch::through(&serving, 1).await;
    let answer = fetch::fetch(&mut beside, 17, topic, &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(read(&answer), sent);
    assert_eq!(gained(&metrics, before)[1].0, 1, "GETs through an entry");

    // The first broker drops the record at its pass, 5 minutes after it started.
    sleep(Duration::from_secs(301)).await;
    let before = counted(&metrics);
    let answer = fetch::fetch(&mut conn, 17, topic, &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(read(&answer), sent);
    assert_eq!(gained(&metrics, before)[1].0, 1, "GETs through an entry");
}

#[tokio::test(start_paused = true)]
async fn a_read_looks_the_row_up_at_the_newest_state_when_a_replica_does_not_show_it_yet() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    // The replica that a read takes as it is stays behind from here: no file, and no row.
    setup.fake.replica_behind(true);
    let compactor = setup.compactor(0, fast());
    let mut planner = Planner::default();
    let ten = [(partition, 10, batch(10, 300))];
    setup.split(&compactor, &mut planner, &ten).await;
    compactor.plan(&mut planner).await.unwrap();
    trim(&setup);
    let reader = reader(&setup);
    let bounds = reader.fresh(partition).await.unwrap();
    assert_eq!((bounds.start, bounds.end), (0, 10));
    let stretch = reader.read(partition, 3, bounds).await.unwrap();
    assert_eq!((stretch.base, stretch.records), (0, 10));
    assert_eq!(stretch.served, Served::Entry);
}

#[tokio::test(start_paused = true)]
async fn a_level_0_file_that_is_gone_under_a_record_still_held_is_read_through_its_row() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    for _ in 0..2 {
        setup.commit(&[(partition, 10, batch(10, 300))]).await;
    }
    // The broker follows both records, and keeps the second file only.
    let reader = reader(&setup);
    let bounds = reader.fresh(partition).await.unwrap();
    let second = reader.read(partition, 15, bounds).await.unwrap();
    assert_eq!((second.base, second.served), (10, Served::Unsplit));

    let compactor = setup.compactor(0, fast());
    let mut planner = Planner::default();
    settle(&setup, &compactor, &mut planner).await;
    assert_eq!(entries(&setup, partition).len(), 2);
    // Its run deletes the first file before this broker's pass drops the record.
    setup.delete(1).await;
    let first = reader.read(partition, 5, bounds).await.unwrap();
    assert_eq!((first.base, first.records), (0, 10));
    assert_eq!((first.served, first.numbered), (Served::Entry, true));

    // A file that is gone and that no row holds the offsets of fails the read, as before.
    setup.commit(&[(partition, 10, batch(10, 300))]).await;
    setup.delete(3).await;
    let bounds = reader.fresh(partition).await.unwrap();
    let lost = reader.read(partition, 25, bounds).await;
    let Err(ReadError::File(_)) = lost else {
        panic!("expected a file that cannot be read, got {lost:?}");
    };
}

fn row(object: &str, records: u32) -> EntryValue {
    EntryValue {
        object: object.to_owned(),
        records,
        ..EntryValue::default()
    }
}

/// A broker that holds the bounds 0 and 20 of partition 0 of `t`, whose rows are `split/a` for
/// the offsets 0 to 9 and `split/b` for 10 to 19, and has read neither object.
async fn two_rows_unread() -> (Serving, Conn, [u8; 16]) {
    let (serving, mut conn, id) = with_rows_by_hand().await;
    serving.fake.put(b"d/1/0/l", &encode_counter(20));
    let ten = [batch(10, 300)];
    with_a_row(&serving, row("split/a", 10), 10, &ten).await;
    with_a_row(&serving, row("split/b", 10), 20, &ten).await;
    let at_end = fetch::fetch(&mut conn, 17, ("t", id), &[(0, 20, ROOM)], ROOMY).await;
    assert_eq!(codes(&at_end), [(0, 0)]);
    assert_eq!(serving.bucket.reads().len(), 0);
    (serving, conn, id)
}

#[tokio::test(start_paused = true)]
async fn a_get_that_fails_below_a_start_that_has_moved_is_out_of_range_and_above_it_an_error() {
    let (serving, mut conn, id) = two_rows_unread().await;
    // The start moves into the second row, and the objects go, before the bounds are read again.
    serving.fake.put(b"d/1/0/s", &encode_counter(15));
    for object in ["split/a", "split/b"] {
        let name = object_name(&serving.bucket, object);
        serving.bucket.unreadable_object(&name, true);
    }
    let topic = ("t", id);
    let below = fetch::fetch(&mut conn, 17, topic, &[(0, 3, ROOM)], ROOMY).await;
    assert_eq!(codes(&below), [(0, i16::from(ErrorCode::OffsetOutOfRange))]);
    assert_eq!(serving.bucket.reads().len(), 1, "the GET that failed");
    // An offset that the log still holds: the object cannot be read, and the fetch says so.
    let above = fetch::fetch(&mut conn, 17, topic, &[(0, 17, ROOM)], ROOMY).await;
    assert_eq!(
        codes(&above),
        [(0, i16::from(ErrorCode::KafkaStorageError))]
    );
}

#[tokio::test(start_paused = true)]
async fn a_search_by_time_whose_get_fails_below_a_start_that_moved_goes_on_from_the_start() {
    let (serving, mut conn, _) = two_rows_unread().await;
    let name = object_name(&serving.bucket, "split/a");
    serving.bucket.unreadable_object(&name, true);
    // The search holds the rows it scanned. While its GET of the first is under way, which
    // fails after a second, the start moves past that row.
    let searching = tokio::spawn(async move { one(&mut conn, 9, (0, 5)).await });
    sleep(Duration::from_millis(500)).await;
    serving.fake.put(b"d/1/0/s", &encode_counter(10));
    serving.fake.delete(b"d/1/0/l/00000000000000000010");
    // The first record at or after the time 5 that is left: every record is of the time 7.
    assert_eq!(searching.await.unwrap(), (0, 10, 7));
}

/// Two files of `orders`-0, 10 records each, that are split and whose records the plan deleted,
/// and a broker that followed both records before and keeps the second file only. Returns its
/// reader with the bounds it read.
async fn two_files_split_under_records_held() -> (Setup, Reader, TopicPartition, Bounds) {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    for _ in 0..2 {
        setup.commit(&[(partition, 10, batch(10, 300))]).await;
    }
    let reader = reader(&setup);
    let bounds = reader.fresh(partition).await.unwrap();
    let second = reader.read(partition, 15, bounds).await.unwrap();
    assert_eq!((second.base, second.served), (10, Served::Unsplit));
    let compactor = setup.compactor(0, fast());
    settle(&setup, &compactor, &mut Planner::default()).await;
    assert_eq!(entries(&setup, partition).len(), 2);
    assert_eq!(records(&setup), Vec::<u64>::new());
    (setup, reader, partition, bounds)
}

/// How many times the first file was asked for.
fn gets_of_the_first(setup: &Setup) -> usize {
    let reads = setup.bucket.reads();
    let first = reads.iter().filter(|(name, _)| name == "c1/wal/42/1");
    first.count()
}

#[tokio::test(start_paused = true)]
async fn a_record_whose_file_is_gone_is_dropped_once_its_row_is_found() {
    let (setup, reader, partition, bounds) = two_files_split_under_records_held().await;
    setup.delete(1).await;
    let before = gets_of_the_first(&setup);
    let first = reader.read(partition, 5, bounds).await.unwrap();
    assert_eq!(first.served, Served::Entry);
    assert_eq!(gets_of_the_first(&setup) - before, 1, "it found no file");
    // The broker holds no record that was deleted now, as after its pass: the file is not
    // asked for again, and the second file, which it keeps, is read through its row too.
    for offset in [5, 7, 15] {
        let again = reader.read(partition, offset, bounds).await.unwrap();
        assert_eq!(again.served, Served::Entry, "offset {offset}");
    }
    assert_eq!(gets_of_the_first(&setup) - before, 1);
}

#[tokio::test(start_paused = true)]
async fn a_file_that_s3_fails_to_give_under_a_record_held_fails_the_read_and_looks_nothing_up() {
    let (setup, reader, partition, bounds) = two_files_split_under_records_held().await;
    // The file is still there, and its row too: the GET fails for another reason.
    setup.bucket.unreadable_object("c1/wal/42/1", true);
    let looked = |setup: &Setup| (setup.fake.scans(), setup.fake.transact_reads().len());
    let before = looked(&setup);
    let failed = reader.read(partition, 5, bounds).await;
    let Err(ReadError::File(FileError::Unavailable(_))) = failed else {
        panic!("expected a file that S3 did not give, got {failed:?}");
    };
    assert_eq!(looked(&setup), before, "no row and no bounds were read");
}

#[tokio::test(start_paused = true)]
async fn a_plan_looks_for_file_records_to_delete_only_when_the_watermark_is_past_its_last_look() {
    let (setup, compactor, mut planner) = three_split().await;
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(records(&setup), [4]);
    // A plan of a cluster that is idle reads the records after the watermark, one page, and
    // does not look for records to delete.
    let scans = |setup: &Setup| setup.fake.scans_of(b"i/");
    let before = scans(&setup);
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(scans(&setup) - before, 1);

    // A new planner looks in its first plan, and then no more.
    let mut new = Planner::default();
    compactor.plan(&mut new).await.unwrap();
    assert_eq!(scans(&setup) - before, 3);
    compactor.plan(&mut new).await.unwrap();
    assert_eq!(scans(&setup) - before, 4);
}
