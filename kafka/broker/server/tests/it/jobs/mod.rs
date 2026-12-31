//! The background jobs of a run, every 5 minutes: which log starts retention moves, which file
//! records are trimmed then, which deleted topics are cleared 10 minutes after their delete, which
//! broker does each, how many starts move at once, and a step that fails.
pub mod backpressure;
pub mod collect;
pub mod sweep;
pub mod trimmed;
pub mod watermarks;

use crate::common::{Conn, EPOCH_MS, Fake, Serving, broker};
use crate::list_offsets::{LATEST, one};
use crate::produce::request;
use crate::topics::delete_records::delete_all;
use crate::topics::{self, create, creates, deletes_by_name, topic, with_configs};
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::ids::{FileName, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_storage::files::Slice;
use mds_kafka_broker_storage::keys::dead_file_at;
use mds_kafka_broker_storage::values::{
    FileRecordValue, TopicValue, decode_counter, encode_counter,
};
use prost::Message as _;
use pulicat_proto::v1::{Op, op};
use std::ops::RangeInclusive;
use std::time::Duration;
use tokio::time::{Instant, sleep_until};

/// A topic's name and the configs it is created with.
pub type Topic<'a> = (&'a str, &'a [(&'a str, Option<&'a str>)]);

/// Sleeps until `seconds` after `started`. The passes are at 300 s, 600 s and so on.
pub async fn at(started: Instant, seconds: u64) {
    sleep_until(started + Duration::from_secs(seconds)).await;
}

/// Creates topics of one partition, numbered from 1, with these configs.
pub async fn with_topics(conn: &mut Conn, topics: &[Topic<'_>]) {
    let topics = topics
        .iter()
        .map(|&(name, configs)| with_configs(topic(name, 1, 1), configs));
    let created = create(conn, 7, creates(topics.collect(), 30_000, false)).await;
    assert!(created.iter().all(|t| t.error_code == 0), "{created:?}");
}

/// Produces one batch of `count` records to each of `partitions` of `topic`.
pub async fn produce(conn: &mut Conn, topic: &str, partitions: &[i32], count: i32) {
    let answer = conn
        .call("app", 11, request(1, topic, partitions, count))
        .await;
    let stored = answer.responses.unwrap()[0].partition_responses.clone();
    let codes: Vec<i16> = stored.iter().flatten().map(|p| p.error_code).collect();
    assert_eq!(codes, vec![0; partitions.len()]);
}

/// Deletes the topic `name`.
pub async fn delete(conn: &mut Conn, name: &str) {
    let deleted = topics::delete(conn, 5, deletes_by_name(&[name], 30_000)).await;
    assert_eq!(deleted[0].2, 0, "{deleted:?}");
}

/// The keys left of the partitions of the topic numbered `num`, and whether its mark is left.
fn left(serving: &Serving, num: u64) -> (usize, bool) {
    let data = serving.fake.keys(format!("d/{num}/").as_bytes());
    let mark = serving.fake.value(format!("td/{num}").as_bytes());
    (data.len(), mark.is_some())
}

/// Where partition 0 of the topic numbered `num` starts; `None` while no start was written.
fn start(serving: &Serving, num: u64) -> Option<u64> {
    let value = serving.fake.value(format!("d/{num}/0/s").as_bytes())?;
    Some(decode_counter(&value).unwrap())
}

/// The numbers of the file records left.
pub fn records(serving: &Serving) -> Vec<u64> {
    let keys = serving.fake.keys(b"i/");
    let number = |key: &Vec<u8>| decode_counter(&key[2..]).unwrap();
    keys.iter().map(number).collect()
}

/// The files of the first run queued to be deleted, by number, each with the seconds after `EPOCH_MS`
/// at which it is due.
pub fn queued(serving: &Serving) -> Vec<(u64, u64)> {
    let keys = serving.fake.keys(b"gc/1/");
    let row = |key: &Vec<u8>| {
        let dead = dead_file_at(key).unwrap();
        (dead.file.seq, (dead.due_ms - EPOCH_MS) / 1000)
    };
    let mut rows: Vec<(u64, u64)> = keys.iter().map(row).collect();
    rows.sort_unstable();
    rows
}

/// Deletes the records of partition `index` of `topic` before `offset`.
pub async fn delete_before(conn: &mut Conn, topic: &str, index: i32, offset: i64) {
    let rows = delete_all(conn, 2, &[(topic, &[(index, offset)])]).await;
    assert_eq!(rows[0].2, 0, "{rows:?}");
}

/// How many starts each Submit that moved some moved.
fn moves(serving: &Serving) -> Vec<usize> {
    let is_start = |key: &[u8]| key.starts_with(b"d/") && key.ends_with(b"/s");
    let of_start = |op: &&Op| matches!(&op.op, Some(op::Op::Put(put)) if is_start(&put.key));
    let submits = serving.fake.submits();
    let counts = submits
        .iter()
        .map(|ops| ops.iter().filter(of_start).count());
    counts.filter(|&count| count > 0).collect()
}

pub const MINUTE: (&str, Option<&str>) = ("retention.ms", Some("60000"));

#[tokio::test(start_paused = true)]
async fn each_pass_moves_the_starts_past_what_the_configs_of_the_topic_let_go() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    let topics: [Topic<'_>; 5] = [
        ("by-time", &[MINUTE]),
        ("by-size", &[("retention.bytes", Some("1"))]),
        ("compacted", &[MINUTE, ("cleanup.policy", Some("compact"))]),
        ("a-week", &[]),
        ("for-ever", &[("retention.ms", Some("-1"))]),
    ];
    with_topics(&mut conn, &topics).await;
    let starts = || (1..=5).map(|num| start(&serving, num)).collect::<Vec<_>>();
    for (name, _) in topics {
        produce(&mut conn, name, &[0], 2).await;
    }
    at(started, 270).await;
    for (name, _) in topics {
        produce(&mut conn, name, &[0], 3).await;
    }
    at(started, 299).await;
    assert_eq!(starts(), [None; 5], "before the first pass");
    at(started, 301).await;
    let first = [Some(2), Some(2), None, None, None];
    assert_eq!(starts(), first, "the newest slice stays in both");
    at(started, 601).await;
    let second = [Some(5), Some(2), None, None, None];
    assert_eq!(starts(), second, "retention.ms empties a log");
    at(started, 901).await;
    assert_eq!(starts(), second);
    assert_eq!(moves(&serving), [2, 1], "a start that stays is not written");
}

#[tokio::test(start_paused = true)]
async fn only_the_planner_moves_starts_and_another_broker_goes_on_when_it_is_gone() {
    let both = LiveBrokers::new(vec![broker(0, None), broker(1, None)]);
    let planner = both.planner().unwrap().node_id.0;
    let first = Serving::on(&Fake::default(), 1 - planner, None).await;
    let started = Instant::now();
    let mut conn = first.connect().await;
    with_topics(&mut conn, &[("t", &[MINUTE])]).await;
    produce(&mut conn, "t", &[0], 2).await;
    at(started, 150).await;
    let second = first.beside(planner).await;
    at(started, 310).await;
    assert_eq!(start(&first, 1), None, "the pass of the other broker");
    at(started, 451).await;
    assert_eq!(start(&first, 1), Some(2), "the pass of the planner");
    produce(&mut conn, "t", &[0], 3).await;
    second.stop().await;
    at(started, 601).await;
    assert_eq!(start(&first, 1), Some(5), "the planner is gone");
}

#[tokio::test(start_paused = true)]
async fn at_most_50_starts_move_in_one_submit_beside_the_checks_of_their_topics() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    let names: Vec<String> = (0..120).map(|n| format!("t{n}")).collect();
    let topics: Vec<Topic<'_>> = names
        .iter()
        .map(|name| (name.as_str(), &[MINUTE][..]))
        .collect();
    with_topics(&mut conn, &topics).await;
    for name in &names {
        produce(&mut conn, name, &[0], 1).await;
    }
    at(started, 301).await;
    assert_eq!(moves(&serving), [50, 50, 20]);
    let still = (1..=120).filter(|&num| start(&serving, num) != Some(1));
    assert_eq!(still.count(), 0, "starts that did not move");
}

#[tokio::test(start_paused = true)]
async fn a_pass_that_fails_is_made_up_for_by_the_next() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("t", &[MINUTE])]).await;
    produce(&mut conn, "t", &[0], 2).await;
    at(started, 299).await;
    serving.fake.cut_off(true);
    at(started, 303).await;
    serving.fake.cut_off(false);
    at(started, 599).await;
    assert_eq!(start(&serving, 1), None, "the pass at 300 s failed");
    at(started, 601).await;
    assert_eq!(start(&serving, 1), Some(2));
}

#[tokio::test(start_paused = true)]
async fn a_deleted_topic_is_cleared_once_its_delete_is_older_than_the_gc_delay() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("t", &[MINUTE])]).await;
    produce(&mut conn, "t", &[0], 2).await;
    at(started, 310).await;
    assert_eq!(left(&serving, 1), (2, false), "an end and a start");
    delete(&mut conn, "t").await;
    with_topics(&mut conn, &[("t", &[])]).await;
    produce(&mut conn, "t", &[0], 3).await;
    at(started, 901).await;
    assert_eq!(left(&serving, 1), (2, true), "deleted 590 s ago");
    at(started, 1201).await;
    assert_eq!(left(&serving, 1), (0, false));
    assert_eq!(left(&serving, 2), (1, false), "the topic created again");
    assert_eq!(one(&mut conn, 9, (0, LATEST)).await, (0, 3, -1));
}

#[tokio::test(start_paused = true)]
async fn only_the_owner_of_a_deleted_topic_clears_it_and_another_goes_on_when_it_is_gone() {
    let both = LiveBrokers::new(vec![broker(0, None), broker(1, None)]);
    let owner_of = |num| both.topic_owner(TopicNum(num)).unwrap().node_id.0;
    let owner = owner_of(1);
    let next = (2..=100).find(|&num| owner_of(num) == owner).unwrap();
    let first = Serving::on(&Fake::default(), 1 - owner, None).await;
    let started = Instant::now();
    let mut conn = first.connect().await;
    for num in 1..=next {
        let name = format!("t{num}");
        with_topics(&mut conn, &[(&name, &[])]).await;
        produce(&mut conn, &name, &[0], 1).await;
    }
    at(started, 100).await;
    delete(&mut conn, "t1").await;
    at(started, 350).await;
    let second = first.beside(owner).await;
    at(started, 910).await;
    assert_eq!(left(&first, 1), (1, true), "the pass of the other broker");
    at(started, 951).await;
    assert_eq!(left(&first, 1), (0, false), "the pass of the owner");
    delete(&mut conn, &format!("t{next}")).await;
    second.stop().await;
    at(started, 1501).await;
    assert_eq!(left(&first, next), (1, true), "deleted 550 s ago");
    at(started, 1801).await;
    assert_eq!(left(&first, next), (0, false), "the owner is gone");
}

#[tokio::test(start_paused = true)]
async fn a_clear_that_fails_is_made_up_for_by_the_next_pass() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("t", &[])]).await;
    produce(&mut conn, "t", &[0], 1).await;
    delete(&mut conn, "t").await;
    at(started, 890).await;
    serving.fake.lose_writes_of(Some(b"d/1/0/l"));
    at(started, 1190).await;
    assert_eq!(left(&serving, 1), (1, true), "the pass at 900 s failed");
    serving.fake.lose_writes_of(None);
    at(started, 1201).await;
    assert_eq!(left(&serving, 1), (0, false));
}

#[tokio::test(start_paused = true)]
async fn a_step_that_fails_does_not_stop_the_next() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("gone", &[]), ("kept", &[MINUTE])]).await;
    produce(&mut conn, "gone", &[0], 1).await;
    delete(&mut conn, "gone").await;
    at(started, 800).await;
    produce(&mut conn, "kept", &[0], 2).await;
    serving.fake.lose_writes_of(Some(b"d/2/0/s"));
    at(started, 1190).await;
    assert_eq!(start(&serving, 2), None, "retention failed at 900 s");
    assert_eq!(left(&serving, 1), (0, false), "the clear at 900 s");
}

pub const FOR_EVER: (&str, Option<&str>) = ("retention.ms", Some("-1"));

/// The files of `numbers`, each due `at` seconds after `EPOCH_MS`.
fn due(numbers: RangeInclusive<u64>, at: u64) -> Vec<(u64, u64)> {
    numbers.map(|number| (number, at)).collect()
}

#[tokio::test(start_paused = true)]
async fn a_pass_trims_what_retention_and_delete_records_freed_and_nothing_else() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("short", &[MINUTE]), ("kept", &[FOR_EVER])]).await;
    // The records 1 to 5, in files of their own.
    for topic in ["short", "short", "kept", "short", "kept"] {
        produce(&mut conn, topic, &[0], 2).await;
    }
    at(started, 299).await;
    assert_eq!(records(&serving), [1, 2, 3, 4, 5], "before the first pass");
    at(started, 301).await;
    assert_eq!(start(&serving, 1), Some(6), "retention emptied the log");
    assert_eq!(records(&serving), [3, 4, 5], "4 is dead, but after 3");
    assert_eq!(queued(&serving), due(1..=2, 900), "10 minutes from now");
    delete_before(&mut conn, "kept", 0, 1).await;
    at(started, 601).await;
    assert_eq!(records(&serving), [3, 4, 5], "a start inside a slice");
    assert_eq!(queued(&serving), due(1..=2, 900), "each file once");
    delete_before(&mut conn, "kept", 0, 2).await;
    at(started, 901).await;
    assert_eq!(records(&serving), [5]);
    assert_eq!(queued(&serving), due(3..=4, 1500), "1 and 2 were due");
    delete_before(&mut conn, "kept", 0, -1).await;
    at(started, 1201).await;
    assert_eq!(records(&serving), [0; 0], "nothing is live");
    produce(&mut conn, "kept", &[0], 1).await;
    at(started, 1501).await;
    assert_eq!(records(&serving), [6], "the record after them");
}

#[tokio::test(start_paused = true)]
async fn a_file_with_one_live_slice_keeps_its_record_and_so_does_every_later_file() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    let topic = with_configs(topic("t", 2, 1), &[FOR_EVER]);
    let created = create(&mut conn, 7, creates(vec![topic], 30_000, false)).await;
    assert_eq!(created[0].error_code, 0, "{created:?}");
    for partitions in [&[0, 1][..], &[0], &[0, 1]] {
        produce(&mut conn, "t", partitions, 1).await;
    }
    delete_before(&mut conn, "t", 0, -1).await;
    at(started, 301).await;
    assert_eq!(records(&serving), [1, 2, 3], "partition 1 needs 1");
    delete_before(&mut conn, "t", 1, 1).await;
    at(started, 601).await;
    assert_eq!(records(&serving), [3], "partition 1 needs 3");
}

#[tokio::test(start_paused = true)]
async fn more_than_50_files_are_trimmed_in_one_pass() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("t", &[MINUTE])]).await;
    for _ in 0..120 {
        produce(&mut conn, "t", &[0], 1).await;
    }
    at(started, 301).await;
    assert_eq!(records(&serving), [0; 0]);
    assert_eq!(queued(&serving).len(), 120);
}

#[tokio::test(start_paused = true)]
async fn the_slices_of_deleted_topics_hold_no_record_back() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("gone", &[FOR_EVER]), ("kept", &[FOR_EVER])]).await;
    for topic in ["gone", "kept", "gone"] {
        produce(&mut conn, topic, &[0], 1).await;
    }
    delete(&mut conn, "gone").await;
    at(started, 301).await;
    assert_eq!(records(&serving), [2, 3]);
    delete(&mut conn, "kept").await;
    at(started, 601).await;
    assert_eq!(records(&serving), [0; 0], "no topic is left");
}

#[tokio::test(start_paused = true)]
async fn a_topic_that_is_only_compacted_keeps_its_records() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    let compact = [MINUTE, ("cleanup.policy", Some("compact"))];
    with_topics(&mut conn, &[("short", &[MINUTE]), ("compacted", &compact)]).await;
    for topic in ["short", "compacted", "short"] {
        produce(&mut conn, topic, &[0], 1).await;
    }
    at(started, 301).await;
    assert_eq!(records(&serving), [2, 3]);
}

/// The records left by a pass during which, `after` its start, another broker creates topic 9 and
/// commits the record 2, which holds records of it. Every answer of pulicat takes a second, so the
/// pass reads the last record at once, the topics after 1 s and the starts after 2 s.
async fn left_by_a_pass_beside_a_new_topic(after: Duration) -> Vec<u64> {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("t", &[MINUTE])]).await;
    produce(&mut conn, "t", &[0], 1).await;
    at(started, 299).await;
    let fake = &serving.fake;
    fake.lag(Duration::from_secs(1));
    sleep_until(started + Duration::from_secs(300) + after).await;
    let slice = Slice {
        at: TopicPartition {
            topic: TopicNum(9),
            partition: 0,
        },
        start: 0,
        len: 10,
        records: 1,
    };
    let file = FileName {
        run: RunId(8),
        seq: 1,
    };
    let record = FileRecordValue::from_slices(file, EPOCH_MS + 300_000, &[slice]);
    let topic = TopicValue::decode(fake.value(b"t/1").unwrap().as_slice()).unwrap();
    let topic = TopicValue {
        name: "late".to_owned(),
        topic_id: vec![9; 16],
        ..topic
    };
    fake.put(b"t/9", &topic.encode_to_vec());
    fake.put(b"i/00000000000000000002", &record.encode_to_vec());
    fake.put(b"i", &encode_counter(2));
    fake.put(b"d/9/0/l", &encode_counter(1));
    at(started, 330).await;
    records(&serving)
}

#[tokio::test(start_paused = true)]
async fn a_record_of_a_topic_created_during_a_pass_is_not_taken_for_dead() {
    for (step, after_ms) in [
        ("before the topics are listed", 500),
        ("after they are", 1_500),
    ] {
        let left = left_by_a_pass_beside_a_new_topic(Duration::from_millis(after_ms)).await;
        assert_eq!(left, [2], "{step}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_partition_whose_start_another_broker_moved_during_the_pass_keeps_its_records() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("t", &[MINUTE])]).await;
    for _ in 0..3 {
        produce(&mut conn, "t", &[0], 2).await;
    }
    at(started, 299).await;
    // Every answer takes a second: the pass reads the starts after 2 s, and moves this one to 6
    // some time later. A DeleteRecords on another broker moves it to 2 between the two.
    serving.fake.lag(Duration::from_secs(1));
    sleep_until(started + Duration::from_millis(302_500)).await;
    serving.fake.put(b"d/1/0/s", &encode_counter(2));
    at(started, 330).await;
    assert_eq!(start(&serving, 1), Some(2), "the move of the pass is lost");
    assert_eq!(records(&serving), [1, 2, 3], "2 and 3 are live");
    serving.fake.lag(Duration::ZERO);
    at(started, 602).await;
    assert_eq!(start(&serving, 1), Some(6));
    assert_eq!(records(&serving), [0; 0], "the next pass");
}

#[tokio::test(start_paused = true)]
async fn a_trim_that_fails_is_made_up_for_by_the_next_pass_and_no_file_is_queued_twice() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("t", &[MINUTE])]).await;
    for _ in 0..60 {
        produce(&mut conn, "t", &[0], 1).await;
    }
    // The first Submit of the pass lands, and the one with the last record does not.
    serving.fake.lose_writes_of(Some(b"i/00000000000000000060"));
    at(started, 310).await;
    assert_eq!(records(&serving), (51..=60).collect::<Vec<_>>());
    serving.fake.lose_writes_of(None);
    at(started, 601).await;
    assert_eq!(records(&serving), [0; 0]);
    let all = [due(1..=50, 900), due(51..=60, 1200)].concat();
    assert_eq!(queued(&serving), all);
}

#[tokio::test(start_paused = true)]
async fn only_the_planner_trims_and_what_another_broker_freed_goes_too() {
    let both = LiveBrokers::new(vec![broker(0, None), broker(1, None)]);
    let planner = both.planner().unwrap().node_id.0;
    let first = Serving::on(&Fake::default(), 1 - planner, None).await;
    let started = Instant::now();
    let mut conn = first.connect().await;
    with_topics(&mut conn, &[("t", &[FOR_EVER])]).await;
    produce(&mut conn, "t", &[0], 2).await;
    produce(&mut conn, "t", &[0], 2).await;
    at(started, 150).await;
    let _second = first.beside(planner).await;
    delete_before(&mut conn, "t", 0, 2).await;
    at(started, 310).await;
    assert_eq!(records(&first), [1, 2], "the pass of the other broker");
    at(started, 451).await;
    assert_eq!(records(&first), [2], "the pass of the planner");
}
