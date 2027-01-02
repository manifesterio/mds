//! Compaction's share of the NIC: a quarter in each direction, waited for on the clock.
use mds_kafka_broker_server::compaction::Throttle;
use std::time::Duration;
use tokio::time::Instant;

const PART: u64 = 64 * 1024 * 1024;

#[tokio::test(start_paused = true)]
async fn a_gib_takes_16_s_at_64_mib_a_second_and_reads_do_not_slow_puts() {
    // A quarter of this NIC is 64 MiB/s.
    let throttle = Throttle::new(4 * PART);
    let started = Instant::now();
    let reads = async {
        for _ in 0..16 {
            throttle.read(PART).await;
        }
        started.elapsed()
    };
    let puts = async {
        for _ in 0..16 {
            throttle.put(PART).await;
        }
        started.elapsed()
    };
    let took = tokio::join!(reads, puts);
    assert_eq!(took, (Duration::from_secs(16), Duration::from_secs(16)));
}
