//! A split reads each level-0 file with one GET of its own, beside the files a broker keeps.
use crate::compaction::{Setup, at, batch, plan_when_due};
use mds_kafka_broker_core::ids::FileName;
use mds_kafka_broker_core::lanes::Knobs;
use mds_kafka_broker_server::compaction::Planner;

#[tokio::test(start_paused = true)]
async fn a_split_reads_each_file_once_and_leaves_the_kept_files_as_they_were() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    for _ in 0..2 {
        setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    }
    let [kept, other] = [1, 2].map(|seq| FileName {
        run: crate::compaction::RUN,
        seq,
    });
    let bytes = setup.bucket.object("c1/wal/42/1").await.unwrap();
    setup.segments.keep(kept, bytes);
    let compactor = setup.compactor(0, Knobs::default());
    plan_when_due(&compactor, &mut Planner::default()).await;
    compactor.work().await.unwrap();

    let reads = || setup.bucket.reads().into_iter().map(|read| read.0);
    let mut read: Vec<String> = reads().collect();
    read.sort();
    assert_eq!(read, ["c1/wal/42/1", "c1/wal/42/2"]);
    setup.segments.read(kept, 0..1).await.unwrap();
    assert_eq!(reads().count(), 2, "still kept");
    setup.segments.read(other, 0..1).await.unwrap();
    assert_eq!(reads().count(), 3, "not kept by the split");
}
