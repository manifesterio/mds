//! The level-0 files a finish queued are deleted by the background jobs of the run that wrote
//! them, once the delay has passed.
use crate::common::Serving;
use crate::compaction::{SPLIT_DELAY, Setup, plan_when_due};
use crate::jobs::{produce, with_topics};
use mds_kafka_broker_core::lanes::Knobs;
use mds_kafka_broker_server::compaction::Planner;
use mds_kafka_broker_storage::values::ClusterValue;
use prost::Message as _;
use std::time::Duration;
use tokio::time::{Instant, sleep_until};

#[tokio::test(start_paused = true)]
async fn the_files_of_a_finished_split_are_deleted_after_the_gc_delay_and_not_before() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("orders", &[])]).await;
    produce(&mut conn, "orders", &[0], 2).await;
    produce(&mut conn, "orders", &[0], 2).await;
    let cluster = serving.fake.value(b"cluster").unwrap();
    let cluster = ClusterValue::decode(cluster.as_slice()).unwrap().cluster_id;
    let setup = Setup::on(serving.fake.clone(), serving.bucket.clone(), &cluster);
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.fake.keys(b"gc/").len(), 2);

    // The pass at 600 s comes before the files are due.
    sleep_until(started + SPLIT_DELAY + Duration::from_secs(890)).await;
    assert_eq!(serving.bucket.deletes().len(), 0);
    sleep_until(started + Duration::from_secs(901)).await;
    let mut deleted: Vec<String> = serving.bucket.deletes().into_iter().map(|d| d.0).collect();
    deleted.sort();
    let files = [1, 2].map(|seq| format!("{cluster}/wal/1/{seq}"));
    assert_eq!(deleted, files);
    assert_eq!(setup.fake.keys(b"gc/").len(), 0);
}
