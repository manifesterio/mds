//! The background jobs of a run, every 5 minutes: which log starts retention moves, which deleted
//! topics are cleared 10 minutes after their delete, which broker does each, how many starts move at
//! once, and a step that fails.
use crate::common::{Conn, Fake, Serving, broker};
use crate::list_offsets::{LATEST, one};
use crate::produce::request;
use crate::topics::{self, create, creates, deletes_by_name, topic, with_configs};
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::ids::TopicNum;
use mds_kafka_broker_storage::values::decode_counter;
use pulicat_proto::v1::{Op, op};
use std::time::Duration;
use tokio::time::{Instant, sleep_until};

/// A topic's name and the configs it is created with.
type Topic<'a> = (&'a str, &'a [(&'a str, Option<&'a str>)]);

/// Sleeps until `seconds` after `started`. The passes are at 300 s, 600 s and so on.
async fn at(started: Instant, seconds: u64) {
    sleep_until(started + Duration::from_secs(seconds)).await;
}

/// Creates topics of one partition, numbered from 1, with these configs.
async fn with_topics(conn: &mut Conn, topics: &[Topic<'_>]) {
    let topics = topics
        .iter()
        .map(|&(name, configs)| with_configs(topic(name, 1, 1), configs));
    let created = create(conn, 7, creates(topics.collect(), 30_000, false)).await;
    assert!(created.iter().all(|t| t.error_code == 0), "{created:?}");
}

/// Produces one batch of `count` records to each of `partitions` of `topic`.
async fn produce(conn: &mut Conn, topic: &str, partitions: &[i32], count: i32) {
    let answer = conn
        .call("app", 11, request(1, topic, partitions, count))
        .await;
    let stored = answer.responses.unwrap()[0].partition_responses.clone();
    let codes: Vec<i16> = stored.iter().flatten().map(|p| p.error_code).collect();
    assert_eq!(codes, vec![0; partitions.len()]);
}

/// Deletes the topic `name`.
async fn delete(conn: &mut Conn, name: &str) {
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

const MINUTE: (&str, Option<&str>) = ("retention.ms", Some("60000"));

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
