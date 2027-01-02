//! Reads through the rows that a split, a closeout and a seal leave: entries, joined entries,
//! window records and the entries of files left in place, each with the GETs it costs.
use crate::common::recorder;
use crate::compaction::workers::split::{batches_from, entries, reader};
use crate::compaction::{Setup, WINDOW, at, batch, each_file, fast, plan_when_due};
use crate::ranges::counted;
use bytes::Bytes;
use futures::future::join;
use mds_kafka_broker_core::fetch::pick;
use mds_kafka_broker_core::ids::TopicPartition;
use mds_kafka_broker_core::lanes::Knobs;
use mds_kafka_broker_server::compaction::{Compactor, Planner};
use mds_kafka_broker_server::ranges::Served;
use mds_kafka_broker_server::reader::{ReadError, Reader, Stretch};
use mds_kafka_broker_storage::files::index_object;
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::values::{
    EntryValue, RangeValue, RangesValue, RowLevel, encode_counter,
};
use object_store::path::Path;
use object_store::{ObjectStore as _, PutMode};
use prost::Message as _;
use std::ops::Range;
use std::time::Duration;
use tokio::time::sleep;

/// As the trim does once the files are split, so that a read goes through the rows.
pub fn trim(setup: &Setup) {
    for key in setup.fake.keys(b"i/") {
        setup.fake.delete(&key);
    }
}

/// The reads of the bucket after its first `before`, without the cluster id.
pub fn gets_after(setup: &Setup, before: usize) -> Vec<(String, Range<u64>)> {
    let reads = setup.bucket.reads().split_off(before).into_iter();
    reads
        .map(|(name, range)| (name.trim_start_matches("c1/").to_owned(), range))
        .collect()
}

fn get(object: &str, range: Range<u64>) -> (String, Range<u64>) {
    (object.to_owned(), range)
}

/// Plans, and works on the job planned, until no job is left.
pub async fn settle(setup: &Setup, compactor: &Compactor, planner: &mut Planner) {
    loop {
        compactor.plan(planner).await.unwrap();
        if setup.jobs().await.is_empty() {
            return;
        }
        compactor.work().await.unwrap();
    }
}

/// The base offset and the bytes of the batches that a fetch at `offset` takes from `stretch`.
fn picked(stretch: &Stretch, offset: u64) -> Vec<(i64, Bytes)> {
    let picked = pick(&stretch.bytes, stretch.base, offset, usize::MAX, true).unwrap();
    let batches = picked.batches.into_iter();
    batches
        .map(|batch| (batch.base_offset, batch.record_data))
        .collect()
}

/// The stretch of `at` that holds `offset`, by the bounds at the newest state.
async fn stretch_at(reader: &Reader, at: TopicPartition, offset: u64) -> Stretch {
    let bounds = reader.fresh(at).await.unwrap();
    reader.read(at, offset, bounds).await.unwrap()
}

#[track_caller]
fn stored_fault(read: &Result<Stretch, ReadError>) {
    let Err(ReadError::Store(StoreError::Corrupt { .. })) = read else {
        panic!("expected a stored fault, got {read:?}");
    };
}

#[track_caller]
fn file_fault(read: &Result<Stretch, ReadError>) {
    let Err(ReadError::File(_)) = read else {
        panic!("expected a file that cannot be read, got {read:?}");
    };
}

/// `orders`-3 from offset 1200 in the fast lane `bf0`: `files` files, each five batches of 10
/// records and 4,096 bytes, each split by itself as jobs 1 to `files`. The file records are gone.
async fn orders_split(files: usize) -> (Setup, Compactor, Planner, TopicPartition) {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 4, &[]).await;
    let partition = at(orders, 3);
    setup.ends.insert(partition, 1_200);
    let compactor = setup.compactor(0, fast());
    let mut planner = Planner::default();
    for _ in 0..files {
        let batches = [(); 5].map(|()| (partition, 10, batch(10, 4_096)));
        setup.split(&compactor, &mut planner, &batches).await;
    }
    compactor.plan(&mut planner).await.unwrap();
    trim(&setup);
    (setup, compactor, planner, partition)
}

/// As [`orders_split`], with window 0 sealed: the index object is `ix/bf0/0/{files + 1}`.
async fn orders_sealed(files: usize) -> (Setup, TopicPartition) {
    let (setup, compactor, mut planner, partition) = orders_split(files).await;
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    (setup, partition)
}

#[tokio::test(start_paused = true)]
async fn after_the_split_an_offset_is_read_through_its_entry_with_one_get_of_the_range() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (setup, _, _, partition) = orders_split(1).await;
    let entry = EntryValue {
        object: "ln/bf0/0/1/0".to_owned(),
        len: 20_480,
        records: 50,
        max_timestamp_ms: 7,
        base: Some(1_200),
        ..EntryValue::default()
    };
    assert_eq!(entries(&setup, partition), [(1_250, entry)]);
    let stored = setup.bucket.object("c1/ln/bf0/0/1/0").await.unwrap();

    let reader = reader(&setup);
    let before = setup.bucket.reads().len();
    let stretch = stretch_at(&reader, partition, 1_215).await;
    assert_eq!(
        (stretch.base, stretch.records, stretch.served),
        (1_200, 50, Served::Entry)
    );
    assert_eq!(stretch.bytes, stored.slice(..20_480));
    // The batches carry the offsets that the split wrote into them.
    for (n, base) in [1_200_i64, 1_210, 1_220, 1_230, 1_240]
        .into_iter()
        .enumerate()
    {
        let header = &stretch.bytes[n * 4_096..n * 4_096 + 8];
        assert_eq!(header, base.to_be_bytes(), "batch {n}");
    }
    assert!(stretch.numbered);
    // The batch that holds 1215, and those after it.
    let bases: Vec<i64> = picked(&stretch, 1_215).iter().map(|b| b.0).collect();
    assert_eq!(bases, [1_210, 1_220, 1_230, 1_240]);
    assert_eq!(gets_after(&setup, before), [get("ln/bf0/0/1/0", 0..20_480)]);
    assert_eq!(counted(&metrics)[1].0, 1, "GETs through an entry");

    // A second read of that range is from memory.
    let again = stretch_at(&reader, partition, 1_240).await;
    assert_eq!(again.bytes, stretch.bytes);
    assert_eq!(gets_after(&setup, before).len(), 1);
    assert_eq!(counted(&metrics).map(|(gets, _)| gets), [0, 1, 0, 0, 0]);
}

#[tokio::test(start_paused = true)]
async fn after_the_seal_an_offset_is_read_through_its_window_record_with_two_gets_that_are_kept() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (setup, partition) = orders_sealed(2).await;
    let rows = entries(&setup, partition);
    let [(1_300, row)] = &rows[..] else {
        panic!("expected one window record, got {rows:?}");
    };
    assert_eq!(
        (row.object.as_str(), row.level, row.base, row.records),
        ("ix/bf0/0/3", i32::from(RowLevel::Window), Some(1_200), 0)
    );
    let first = setup.bucket.object("c1/ln/bf0/0/1/0").await.unwrap();
    let second = setup.bucket.object("c1/ln/bf0/0/2/0").await.unwrap();

    let reader = reader(&setup);
    let before = setup.bucket.reads().len();
    let stretch = stretch_at(&reader, partition, 1_215).await;
    assert_eq!(
        (stretch.base, stretch.records, stretch.served),
        (1_200, 50, Served::Window)
    );
    assert_eq!(stretch.bytes, first.slice(..20_480));
    assert!(stretch.numbered);
    // The index object, whole, and then the range of the lane file.
    let two = [
        get("ix/bf0/0/3", 0..u64::MAX),
        get("ln/bf0/0/1/0", 0..20_480),
    ];
    assert_eq!(gets_after(&setup, before), two);
    assert_eq!(counted(&metrics)[2].0, 2, "GETs through a window record");

    // Both are kept: a second read makes no GET, and the next range makes one.
    stretch_at(&reader, partition, 1_249).await;
    assert_eq!(gets_after(&setup, before).len(), 2);
    let next = stretch_at(&reader, partition, 1_250).await;
    assert_eq!((next.base, next.records), (1_250, 50));
    assert_eq!(next.bytes, second.slice(..20_480));
    assert_eq!(
        gets_after(&setup, before)[2..],
        [get("ln/bf0/0/2/0", 0..20_480)]
    );
    assert_eq!(counted(&metrics).map(|(gets, _)| gets), [0, 0, 3, 0, 0]);
}

#[tokio::test(start_paused = true)]
async fn two_partitions_of_one_lane_window_share_one_get_of_the_index_object() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 2, &[]).await;
    let compactor = setup.compactor(0, fast());
    let mut planner = Planner::default();
    let batches = [0, 1].map(|partition| {
        let len = 300 + usize::try_from(partition).unwrap();
        (at(orders, partition), 10, batch(10, len))
    });
    setup.split(&compactor, &mut planner, &batches).await;
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);

    let reader = reader(&setup);
    let before = setup.bucket.reads().len();
    setup.bucket.slow_reads(Duration::from_millis(100));
    let both = [0, 1].map(|partition| stretch_at(&reader, at(orders, partition), 5));
    let [one, other] = both;
    let (one, other) = join(one, other).await;
    assert_eq!((one.served, other.served), (Served::Window, Served::Window));
    assert_eq!((one.bytes.len(), other.bytes.len()), (300, 301));
    let gets = gets_after(&setup, before);
    let of_index = gets.iter().filter(|(name, _)| name.starts_with("ix/"));
    assert_eq!(of_index.count(), 1, "{gets:?}");
    assert_eq!(gets.len(), 3, "and a range each: {gets:?}");
}

/// The first offset, the last, `inside`, and 50 more below `end` that a fixed seed gives.
fn offsets(end: u64, inside: u64) -> Vec<u64> {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let random = std::iter::repeat_with(|| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % end
    });
    [0, end - 1, inside]
        .into_iter()
        .chain(random.take(50))
        .collect()
}

/// What a reader made now returns from each of `offsets` of `at`.
async fn read_from_each(
    setup: &Setup,
    at: TopicPartition,
    offsets: &[u64],
) -> Vec<Vec<(i64, Bytes)>> {
    let reader = reader(setup);
    let mut read = Vec::new();
    for &offset in offsets {
        read.push(batches_from(&reader, at, offset).await);
    }
    read
}

/// How many rows `at` has, and the level and the kind of object of the first.
fn shape(setup: &Setup, at: TopicPartition) -> (usize, i32, String) {
    let rows = entries(setup, at);
    let (_, first) = &rows[0];
    (rows.len(), first.level, first.object[..2].to_owned())
}

#[tokio::test(start_paused = true)]
async fn a_fetch_of_random_offsets_returns_the_same_batches_in_all_four_states() {
    let knobs = Knobs {
        split_files: 1,
        fast_slice_bytes: 2_000,
        fast_lanes: 1,
        slow_lanes: 1,
        ..Knobs::default()
    };
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 2, &[]).await;
    let (slow, fast) = (at(orders, 0), at(orders, 1));
    for n in 0..8 {
        let batches = [
            (slow, 3, batch(3, 200 + n)),
            (fast, 5, batch(5, 1_500 + n)),
            (slow, 4, batch(4, 260 + n)),
            (fast, 7, batch(7, 1_200 + n)),
        ];
        setup.commit(&batches).await;
    }
    // One offset inside a batch of each: the second record of a batch of 4, and of one of 7.
    let asked = [(slow, offsets(56, 4)), (fast, offsets(96, 18))];
    // Before the split: through the file records.
    let mut expected = Vec::new();
    for (partition, offsets) in &asked {
        let read = read_from_each(&setup, *partition, offsets).await;
        assert_eq!(read[0].len(), 16, "every batch from the first offset");
        assert_eq!(read[1].len(), 1, "the last batch from the last offset");
        expected.push(read);
    }

    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let range = i32::from(RowLevel::Range);
    let window = i32::from(RowLevel::Window);
    let split = (8, range, "ln".to_owned());
    let mut states = [vec![split.clone()], vec![split]];
    // After the split, and then after each job on the closed window: the closeout of the slow
    // lane, and the seal of each lane.
    let mut jobs = 0;
    loop {
        for (n, (partition, offsets)) in asked.iter().enumerate() {
            let state = shape(&setup, *partition);
            let read = read_from_each(&setup, *partition, offsets).await;
            for ((offset, read), expected) in offsets.iter().zip(read).zip(&expected[n]) {
                assert_eq!(&read, expected, "{partition:?} from {offset} as {state:?}");
            }
            if states[n].last() != Some(&state) {
                states[n].push(state);
            }
        }
        if jobs == 0 {
            sleep(WINDOW).await;
        }
        compactor.plan(&mut planner).await.unwrap();
        if setup.jobs().await.is_empty() {
            break;
        }
        compactor.work().await.unwrap();
        jobs += 1;
    }
    let joined = (1, range, "ln".to_owned());
    let sealed = (1, window, "ix".to_owned());
    assert_eq!(
        states[0][1..],
        [joined, sealed.clone()],
        "the slow partition"
    );
    assert_eq!(states[1][1..], [sealed], "the fast partition");
    assert_eq!(jobs, 3, "a closeout and two seals");
}

/// The batch that holds each offset below `end` of `at`, as a reader made now reads it.
async fn batch_of_each(setup: &Setup, at: TopicPartition, end: u64) -> Vec<(i64, Bytes)> {
    let reader = reader(setup);
    let bounds = reader.fresh(at).await.unwrap();
    let mut batches = Vec::new();
    for offset in 0..end {
        let stretch = reader.read(at, offset, bounds).await.unwrap();
        batches.push(picked(&stretch, offset).remove(0));
    }
    batches
}

#[tokio::test(start_paused = true)]
async fn a_read_of_any_offset_returns_the_same_batch_after_each_submit_of_a_swap() {
    // In a slow lane the closeout swaps the entries, and in a fast lane the seal does.
    for knobs in [each_file(), fast()] {
        let mut setup = Setup::start();
        let topic = setup.topic("audit", 1, &[]).await;
        let partition = at(topic, 0);
        let compactor = setup.compactor(0, knobs);
        let mut planner = Planner::default();
        for n in 0..120 {
            let batches = [(partition, 3, batch(3, 200 + n))];
            setup.split(&compactor, &mut planner, &batches).await;
        }
        compactor.plan(&mut planner).await.unwrap();
        trim(&setup);
        sleep(WINDOW).await;
        compactor.plan(&mut planner).await.unwrap();
        let job = setup.jobs().await.remove(0);
        let expected = batch_of_each(&setup, partition, 360).await;
        let bases: Vec<i64> = expected.iter().map(|batch| batch.0).collect();
        assert_eq!(bases[..7], [0, 0, 0, 3, 3, 3, 6]);

        // Each Submit is applied a second after it is sent, and every offset is read in between.
        setup.fake.slow_commits(Duration::from_secs(1));
        let mut seen: Vec<Vec<u64>> = Vec::new();
        let looking = async {
            loop {
                sleep(Duration::from_millis(400)).await;
                let rows = entries(&setup, partition);
                let keys: Vec<u64> = rows.iter().map(|&(end, _)| end).collect();
                let read = batch_of_each(&setup, partition, 360).await;
                assert!(read == expected, "with rows at {keys:?}");
                if seen.last() != Some(&keys) {
                    seen.push(keys);
                }
            }
        };
        tokio::select! {
            ended = compactor.work() => ended.unwrap(),
            () = looking => unreachable!("it looks for ever"),
        }
        setup.fake.slow_commits(Duration::ZERO);
        // Before the swap; after its first Submit, which leaves the 22 oldest entries beside
        // the new row; and after its second.
        let rows: Vec<usize> = seen.iter().map(Vec::len).collect();
        assert_eq!(rows, [120, 23, 1], "{:?}", job.work);
        assert_eq!(batch_of_each(&setup, partition, 360).await, expected);
    }
}

async fn put_object(setup: &Setup, name: &str, bytes: Bytes) {
    let (store, name) = (setup.bucket.store(), Path::from(name));
    let put = store.put_opts(&name, bytes.into(), PutMode::Create.into());
    put.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn each_run_is_read_through_its_own_window_record_and_the_file_between_through_its_entry() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    for (n, records) in [10_i32, 5, 10].into_iter().enumerate() {
        let batches = [(partition, records.unsigned_abs(), batch(records, 300 + n))];
        setup.commit(&batches).await;
    }
    // The second file is gone while it is split: its 5 offsets stay where they lie.
    let left = setup.delete(2).await;
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    setup.commit(&[(partition, 10, batch(10, 303))]).await;
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    let rows = entries(&setup, partition);
    let [(10, first), (15, between), (35, second)] = &rows[..] else {
        panic!("expected two window records about an entry, got {rows:?}");
    };
    let window = i32::from(RowLevel::Window);
    assert_eq!((first.level, first.base), (window, Some(0)));
    assert_eq!((second.level, second.base), (window, Some(15)));
    assert_eq!((first.start, first.len), (second.start, second.len));
    assert_eq!(between.object, "wal/42/2");
    let lane = between.left_in_lane.clone().unwrap();
    let index = first.object.clone();

    // With the file back, as the file records lead to the four files.
    put_object(&setup, "c1/wal/42/2", left.clone()).await;
    let sent = batches_from(&reader(&setup), partition, 0).await;
    let bases: Vec<i64> = sent.iter().map(|batch| batch.0).collect();
    assert_eq!(bases, [0, 10, 15, 25]);
    setup.files.delete_object("wal/42/2").await.unwrap();
    trim(&setup);

    let reader = reader(&setup);
    let before = setup.bucket.reads().len();
    let bounds = reader.fresh(partition).await.unwrap();
    // Each window record takes its own ranges of the block that they share.
    let one = reader.read(partition, 3, bounds).await.unwrap();
    assert_eq!((one.base, one.records, one.served), (0, 10, Served::Window));
    let other = reader.read(partition, 20, bounds).await.unwrap();
    assert_eq!(
        (other.base, other.records, other.served),
        (15, 20, Served::Window)
    );
    assert_eq!((one.bytes.len(), other.bytes.len()), (300, 605));
    let gets = gets_after(&setup, before);
    assert_eq!(gets[0], get(&index, 0..u64::MAX));
    assert!(gets[1..].iter().all(|(name, _)| name.starts_with("ln/")));
    assert_eq!(gets.len(), 3, "{gets:?}");

    // The file left in place cannot be read while it is gone, and is read again when asked.
    for _ in 0..2 {
        file_fault(&reader.read(partition, 12, bounds).await);
    }
    let slice = between.start..between.start + between.len;
    let of_file = [get("wal/42/2", slice.clone()), get("wal/42/2", slice)];
    assert_eq!(gets_after(&setup, before)[3..], of_file);
    put_object(&setup, "c1/wal/42/2", left).await;
    let there = reader.read(partition, 12, bounds).await.unwrap();
    assert_eq!(
        (there.base, there.records, there.served, there.numbered),
        (10, 5, Served::Entry, false)
    );
    assert_eq!(there.bytes[..8], [0; 8], "its bytes carry no offsets");
    assert_eq!(batches_from(&reader, partition, 0).await, sent);
    assert_eq!(gets_after(&setup, before).len(), 6, "all is kept by now");
    assert!(lane.starts_with("bs"), "a slow lane: {lane}");
}

#[tokio::test(start_paused = true)]
async fn an_offset_between_two_runs_is_read_from_its_file_record() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    for n in 0..3 {
        setup.commit(&[(partition, 10, batch(10, 300 + n))]).await;
        compactor.plan(&mut planner).await.unwrap();
    }
    // The splits of the first and the third file are done first: the second is a hole in the rows.
    let jobs = setup.jobs().await;
    compactor.split(jobs[2].clone()).await.unwrap();
    compactor.split(jobs[0].clone()).await.unwrap();
    let ends: Vec<u64> = entries(&setup, partition).iter().map(|row| row.0).collect();
    assert_eq!(ends, [10, 30]);
    let sent = batches_from(&reader(&setup), partition, 0).await;
    // The first file's record is gone, as after its split.
    setup.fake.delete(format!("i/{:020}", 1).as_bytes());

    let reader = reader(&setup);
    let before = setup.bucket.reads().len();
    let first = stretch_at(&reader, partition, 5).await;
    assert_eq!((first.base, first.served), (0, Served::Entry));
    let hole = stretch_at(&reader, partition, 15).await;
    assert_eq!(
        (hole.base, hole.records, hole.served, hole.numbered),
        (10, 10, Served::Unsplit, false)
    );
    assert_eq!(batches_from(&reader, partition, 0).await, sent);
    // The range of the first row alone: the file of the hole is kept whole since it was first
    // read, and the third file is read through its record for as long as the reader holds it.
    let gets = gets_after(&setup, before);
    assert!(gets.iter().all(|(name, _)| name.starts_with("ln/")));
    assert_eq!(gets.len(), 1, "{gets:?}");
}

#[tokio::test(start_paused = true)]
async fn an_index_object_or_a_lane_file_that_cannot_be_read_is_an_error_and_is_read_again() {
    let (setup, partition) = orders_sealed(1).await;
    let reader = reader(&setup);
    let bounds = reader.fresh(partition).await.unwrap();
    let before = setup.bucket.reads().len();
    for object in ["ix/bf0/0/2", "ln/bf0/0/1/0"] {
        let name = format!("c1/{object}");
        setup.bucket.unreadable_object(&name, true);
        for _ in 0..2 {
            file_fault(&reader.read(partition, 1_215, bounds).await);
        }
        setup.bucket.unreadable_object(&name, false);
    }
    let names: Vec<String> = gets_after(&setup, before)
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    // The index object is kept once it was read; the lane file failed twice after that.
    assert_eq!(
        names,
        [
            "ix/bf0/0/2",
            "ix/bf0/0/2",
            "ix/bf0/0/2",
            "ln/bf0/0/1/0",
            "ln/bf0/0/1/0"
        ]
    );
    let read = reader.read(partition, 1_215, bounds).await.unwrap();
    assert_eq!((read.base, read.records), (1_200, 50));
}

#[tokio::test(start_paused = true)]
async fn a_window_record_that_leads_to_no_range_is_a_stored_fault_and_reads_no_lane_file() {
    let (setup, partition) = orders_sealed(1).await;
    let topic = partition.topic.0;
    let rows = entries(&setup, partition);
    let sealed = rows[0].1.clone();
    assert_eq!((rows[0].0, sealed.object.as_str()), (1_250, "ix/bf0/0/2"));
    // An index object whose one range is in a lane file that its directory does not list.
    let stray = RangeValue {
        len: 300,
        base: 1_250,
        end: 1_260,
        records: 10,
        file: 3,
        ..RangeValue::default()
    };
    let block = RangesValue {
        ranges: vec![stray],
    };
    let (object, directory) = index_object(&[], &[(partition, block)]);
    setup.files.put_index("ix/bf0/0/9", object).await.unwrap();
    let place = &directory.partitions[0];

    // Each is a row for the offsets 1250 to 1259, which the log holds by its counter.
    let row = |change: &dyn Fn(&mut EntryValue)| {
        let mut row = EntryValue {
            base: Some(1_250),
            ..sealed.clone()
        };
        change(&mut row);
        row
    };
    // What each leads to, and whether that can only be a fault of what is stored.
    let faults = [
        ("a block with no range for the offset", true, row(&|_| {})),
        (
            "a block that lies outside the index object",
            true,
            row(&|row| row.start = 1 << 20),
        ),
        (
            "a block that is no block",
            false,
            row(&|row| (row.start, row.len) = (1, 2)),
        ),
        (
            "a lane file that the directory does not list",
            true,
            row(&|row| {
                "ix/bf0/0/9".clone_into(&mut row.object);
                (row.start, row.len) = (place.start, place.len);
            }),
        ),
        (
            "an object that is no index object",
            false,
            row(&|row| "ln/bf0/0/1/0".clone_into(&mut row.object)),
        ),
        (
            "the record of an hour",
            true,
            row(&|row| row.level = RowLevel::Hour.into()),
        ),
        (
            "the record of a day",
            true,
            row(&|row| row.level = RowLevel::Day.into()),
        ),
    ];
    setup
        .fake
        .put(format!("d/{topic}/3/l").as_bytes(), &encode_counter(1_260));
    let reader = reader(&setup);
    let bounds = reader.fresh(partition).await.unwrap();
    assert_eq!(bounds.end, 1_260);
    let before = setup.bucket.reads().len();
    for (step, stored, row) in faults {
        let key = format!("d/{topic}/3/l/{:020}", 1_260);
        setup.fake.put(key.as_bytes(), &row.encode_to_vec());
        let read = reader.read(partition, 1_255, bounds).await;
        if stored {
            stored_fault(&read);
        }
        assert!(read.is_err(), "{step}: expected a fault, got {read:?}");
        let gets = gets_after(&setup, before);
        let ranges = gets.iter().filter(|(_, range)| range.end != u64::MAX);
        assert_eq!(ranges.count(), 0, "{step}: no range is read: {gets:?}");
    }
    // The offsets of the sealed window are read as before.
    let read = reader.read(partition, 1_215, bounds).await.unwrap();
    assert_eq!((read.base, read.records), (1_200, 50));
}
