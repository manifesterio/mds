//! The retention pass: which offsets it deletes in each state of a group, when a group that is
//! left with nothing is deleted too, a group that is only loaded by the pass, groups dropped from
//! memory at rest, and the clearing of the keys of deleted groups.
use crate::common::{Conn, Serving, Step};
use crate::groups::offsets::{
    MINUTE, commit_at, commit_request, fetch, has_group, heartbeating, member, member_commit,
    serving_with_topics, simple_commit, stored, subscribed_join,
};
use crate::groups::{code, describe, failed_over, heartbeat, leave, sync};
use crate::topics::{create_ok, delete, deletes_by_name};
use mds_kafka_protocol::ErrorCode;
use std::time::Duration;
use tokio::time::{Instant, sleep, sleep_until};

/// Sleeps until `minutes` (half minutes included) after `started`.
async fn at(started: Instant, seconds: u64) {
    sleep_until(started + Duration::from_secs(seconds)).await;
}

/// A broker that deletes offsets after 10 minutes and looks for them every minute, and a
/// connection to it with the topics.
async fn retaining() -> (Serving, Conn, Instant) {
    let serving = Serving::retaining(10 * MINUTE, MINUTE).await;
    let (serving, conn) = serving_with_topics(serving).await;
    (serving, conn, Instant::now())
}

#[tokio::test(start_paused = true)]
async fn the_offsets_of_an_empty_group_go_together_after_it_turned_empty_and_the_group_with_them() {
    let (serving, mut conn, started) = retaining().await;
    let joined = member(&mut conn, "g", &["orders"]).await;
    assert_eq!(
        member_commit(&mut conn, "g", &joined, "orders", &[(0, 1)]).await,
        [0]
    );
    at(started, 60).await;
    assert_eq!(leave(&mut conn, "g", &joined.member_id).await.error_code, 0);
    at(started, 180).await;
    assert_eq!(
        simple_commit(&mut conn, "g", "orders", &[(1, 2)]).await,
        [0]
    );
    at(started, 600).await;
    assert_eq!(
        stored(&serving, 1).len(),
        2,
        "10 minutes after the group turned empty have not passed"
    );
    at(started, 750).await;
    assert!(
        stored(&serving, 1).is_empty(),
        "both went at once, though one is 9 minutes old"
    );
    assert!(
        !has_group(&serving, "g"),
        "an empty group with no offsets is deleted in the same pass"
    );
    assert_eq!(describe(&mut conn, "g").await.group_state, "Dead");
}

#[tokio::test(start_paused = true)]
async fn the_offsets_of_a_simple_consumer_go_each_ten_minutes_after_its_own_commit() {
    let (serving, mut conn, started) = retaining().await;
    assert_eq!(
        simple_commit(&mut conn, "s", "orders", &[(0, 1)]).await,
        [0]
    );
    at(started, 300).await;
    assert_eq!(
        simple_commit(&mut conn, "s", "orders", &[(1, 2)]).await,
        [0]
    );
    at(started, 540).await;
    assert_eq!(stored(&serving, 1).len(), 2);
    at(started, 690).await;
    assert_eq!(stored(&serving, 1), [(1, 1)]);
    assert!(has_group(&serving, "s"), "it still has an offset");
    at(started, 810).await;
    assert_eq!(stored(&serving, 1), [(1, 1)]);
    at(started, 1_000).await;
    assert!(stored(&serving, 1).is_empty());
    assert!(
        !has_group(&serving, "s"),
        "and none is left: the group is deleted in the same pass"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stable_group_loses_the_offsets_of_topics_nobody_subscribes_to_and_keeps_the_others() {
    let (serving, mut conn, started) = retaining().await;
    let joined = member(&mut conn, "g", &["orders"]).await;
    for topic in ["orders", "other"] {
        assert_eq!(
            member_commit(&mut conn, "g", &joined, topic, &[(0, 3)]).await,
            [0]
        );
    }
    heartbeating(&mut conn, "g", &joined, started, 570).await;
    assert_eq!(stored(&serving, 1).len(), 2);
    heartbeating(&mut conn, "g", &joined, started, 690).await;
    assert_eq!(
        stored(&serving, 1),
        [(1, 0)],
        "the subscribed topic's offset stays"
    );
    heartbeating(&mut conn, "g", &joined, started, 800).await;
    assert_eq!(stored(&serving, 1), [(1, 0)]);
    assert_eq!(describe(&mut conn, "g").await.group_state, "Stable");
}

#[tokio::test(start_paused = true)]
async fn nothing_is_deleted_while_the_group_rebalances() {
    let (serving, mut conn, started) = retaining().await;
    let mut long = subscribed_join("p", "", &["orders"]);
    long.rebalance_timeout_ms = Some(1_200_000);
    let first = conn.call("app", 9, long).await;
    let mut long = subscribed_join("p", &first.member_id, &["orders"]);
    long.rebalance_timeout_ms = Some(1_200_000);
    let joined = conn.call("app", 9, long).await;
    assert_eq!(
        sync(&mut conn, "p", &joined, &[(&joined.member_id, b"mine")])
            .await
            .error_code,
        0
    );
    assert_eq!(
        member_commit(&mut conn, "p", &joined, "other", &[(0, 3)]).await,
        [0]
    );
    heartbeating(&mut conn, "p", &joined, started, 60).await;
    let mut second = serving.connect().await;
    let joining = tokio::spawn(async move {
        let mut asked = subscribed_join("p", "", &["orders"]);
        asked.rebalance_timeout_ms = Some(1_200_000);
        let first = second.call("app", 9, asked).await;
        let mut asked = subscribed_join("p", &first.member_id, &["orders"]);
        asked.rebalance_timeout_ms = Some(1_200_000);
        second.call("app", 9, asked).await
    });
    sleep(Duration::from_secs(1)).await;
    let beat = heartbeat(&mut conn, "p", joined.generation_id, &joined.member_id).await;
    assert_eq!(beat, code(ErrorCode::RebalanceInProgress));
    heartbeating(&mut conn, "p", &joined, started, 750).await;
    assert_eq!(
        stored(&serving, 1),
        [(2, 0)],
        "the group is still rebalancing after 12 minutes"
    );
    drop(joining);
}

#[tokio::test(start_paused = true)]
async fn an_offset_with_its_own_expiry_goes_then_and_the_others_keep_the_clock_of_their_rule() {
    let (serving, mut conn, started) = retaining().await;
    let mut short = commit_request("s", -1, "", "orders", &[(0, 1)]);
    short.retention_time_ms = Some(120_000);
    assert_eq!(commit_at(&mut conn, 2, short).await, [0]);
    assert_eq!(
        simple_commit(&mut conn, "s", "orders", &[(1, 2)]).await,
        [0]
    );
    at(started, 90).await;
    assert_eq!(stored(&serving, 1).len(), 2);
    at(started, 210).await;
    assert_eq!(stored(&serving, 1), [(1, 1)]);
}

#[tokio::test(start_paused = true)]
async fn the_offsets_of_a_deleted_topic_go_in_every_state_and_are_not_fetched_before() {
    let (serving, mut conn, started) = retaining().await;
    create_ok(&mut conn, &["gone"], 1).await;
    assert_eq!(simple_commit(&mut conn, "s", "gone", &[(0, 1)]).await, [0]);
    assert_eq!(
        simple_commit(&mut conn, "s", "orders", &[(0, 2)]).await,
        [0]
    );
    let joined = member(&mut conn, "m", &["gone", "orders"]).await;
    assert_eq!(
        member_commit(&mut conn, "m", &joined, "gone", &[(0, 3)]).await,
        [0]
    );
    assert_eq!(
        member_commit(&mut conn, "m", &joined, "orders", &[(0, 4)]).await,
        [0]
    );
    at(started, 30).await;
    let answer = delete(&mut conn, 5, deletes_by_name(&["gone"], 30_000)).await;
    assert_eq!(answer[0].2, 0, "{answer:?}");
    let all = fetch(&mut conn, 9, "s", None).await;
    assert_eq!(
        all.simple(),
        [(0, 2, 0)],
        "the deleted topic's offset is not fetched"
    );
    assert_eq!(stored(&serving, 1).len(), 2);
    heartbeating(&mut conn, "m", &joined, started, 150).await;
    assert_eq!(stored(&serving, 1), [(1, 0)]);
    assert_eq!(stored(&serving, 2), [(1, 0)]);
}

#[tokio::test(start_paused = true)]
async fn a_group_that_turned_empty_without_offsets_is_deleted_by_the_next_pass() {
    let (serving, mut conn, started) = retaining().await;
    let joined = member(&mut conn, "g", &["orders"]).await;
    assert_eq!(leave(&mut conn, "g", &joined.member_id).await.error_code, 0);
    at(started, 30).await;
    assert!(has_group(&serving, "g"));
    at(started, 90).await;
    assert!(!has_group(&serving, "g"));
}

#[tokio::test(start_paused = true)]
async fn a_stable_group_whose_members_are_gone_is_loaded_by_the_pass_and_ends_deleted() {
    let (second, group, _joined) = failed_over().await;
    assert!(has_group(&second, &group));
    sleep(Duration::from_mins(15)).await;
    assert!(
        has_group(&second, &group),
        "loaded at the first pass, empty after its session"
    );
    sleep(Duration::from_mins(6)).await;
    assert!(
        !has_group(&second, &group),
        "no offsets: deleted by the second pass"
    );
    assert_eq!(second.groups.keys(b"gm/"), Vec::<Vec<u8>>::new());
}

#[tokio::test(start_paused = true)]
async fn a_group_at_rest_is_dropped_from_memory_and_loaded_again_by_its_next_request() {
    let (serving, mut conn) = serving_with_topics(Serving::start().await).await;
    assert_eq!(
        simple_commit(&mut conn, "g", "orders", &[(0, 1)]).await,
        [0]
    );
    let held = serving.groups.version(b"ge/1");
    let read = fetch(&mut conn, 9, "g", None).await;
    assert_eq!(read.simple(), [(0, 1, 0)]);
    assert_eq!(
        serving.groups.version(b"ge/1"),
        held,
        "a held group is not loaded again"
    );
    sleep(Duration::from_secs(630)).await;
    assert_eq!(
        serving.groups.version(b"ge/1"),
        held,
        "the pass drops it and loads nothing"
    );
    let read = fetch(&mut conn, 9, "g", None).await;
    assert_eq!(read.simple(), [(0, 1, 0)]);
    assert_ne!(
        serving.groups.version(b"ge/1"),
        held,
        "its next request loaded it again"
    );
}

#[tokio::test(start_paused = true)]
async fn a_group_whose_empty_write_failed_stays_empty_after_the_passes_that_follow() {
    let (serving, mut conn, _) = retaining().await;
    let joined = member(&mut conn, "g", &["orders"]).await;
    let committed = member_commit(&mut conn, "g", &joined, "orders", &[(0, 7)]).await;
    assert_eq!(committed, [0]);
    // Pulicat cannot be reached while the last member leaves, so the group's write fails.
    serving.groups.cut_off(true);
    assert_eq!(leave(&mut conn, "g", &joined.member_id).await.error_code, 0);
    sleep(Duration::from_secs(20)).await;
    serving.groups.cut_off(false);
    assert_eq!(describe(&mut conn, "g").await.group_state, "Empty");

    sleep(2 * MINUTE).await;
    let described = describe(&mut conn, "g").await;
    let members = described.members.unwrap_or_default().len();
    assert_eq!((described.group_state.as_str(), members), ("Empty", 0));
    assert_eq!(
        member_commit(&mut conn, "g", &joined, "orders", &[(0, 9)]).await,
        [code(ErrorCode::UnknownMemberId)],
        "a commit of the member that left"
    );
}

#[tokio::test(start_paused = true)]
async fn a_group_whose_first_commit_failed_is_forgotten() {
    let (serving, mut conn, _) = retaining().await;
    // The group's name is looked up and not found; then its number cannot be read.
    serving.groups.script([Step::Pass, Step::Hang]);
    let refused = simple_commit(&mut conn, "g", "orders", &[(0, 1)]).await;
    assert_ne!(refused, [0], "the commit failed");
    assert!(!has_group(&serving, "g"), "nothing is stored");
    sleep(5 * MINUTE).await;
    assert_eq!(describe(&mut conn, "g").await.group_state, "Dead");
}
