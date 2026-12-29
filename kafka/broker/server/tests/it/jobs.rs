//! The background jobs of a run, every 5 minutes: which log starts retention moves, which broker
//! moves them, how many at once, and a pass that fails.
use crate::common::{Conn, Fake, Serving, broker};
use crate::produce::request;
use crate::topics::{create, creates, topic, with_configs};
use mds_kafka_broker_core::cluster::LiveBrokers;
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
async fn at_most_100_starts_move_in_one_submit() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    let topics = vec![with_configs(topic("t", 120, 1), &[MINUTE])];
    let created = create(&mut conn, 7, creates(topics, 30_000, false)).await;
    assert_eq!(created[0].error_code, 0);
    let all: Vec<i32> = (0..120).collect();
    produce(&mut conn, "t", &all, 1).await;
    at(started, 301).await;
    assert_eq!(moves(&serving), [100, 20]);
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
