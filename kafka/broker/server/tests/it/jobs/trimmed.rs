//! What brokers answer while file records are trimmed under them: the live records as before, on
//! every broker, and for the others what Kafka 3.9.1 answers for records that were deleted.
use crate::common::{Conn, Fake, Serving, broker};
use crate::fetch::{self, Limits, ROOM, ROOMY, batches, codes, partitions};
use crate::list_offsets::{EARLIEST, LARGEST, one, produce};
use crate::topics::delete_records::delete;
use crate::topics::{self, create_ok, deletes_by_name};
use bytes::Bytes;
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_protocol::ErrorCode;
use std::time::Duration;
use tokio::time::{Instant, sleep, sleep_until};

/// The planner and another broker on the same stores, with a connection to each, and a topic `t`
/// of one partition that is kept a week.
struct Two {
    planner: Serving,
    /// Kept running.
    _other: Serving,
    /// To the planner.
    conn: Conn,
    /// To the other broker.
    beside: Conn,
    id: [u8; 16],
    started: Instant,
}

impl Two {
    /// The planner makes its first pass 300 s after `started`, and the other 200 ms later.
    async fn start() -> Self {
        let both = LiveBrokers::new(vec![broker(0, None), broker(1, None)]);
        let first = both.planner().unwrap().node_id.0;
        let planner = Serving::on(&Fake::default(), first, None).await;
        let started = Instant::now();
        let mut conn = planner.connect().await;
        let id = create_ok(&mut conn, &["t"], 1).await[0];
        sleep(Duration::from_millis(200)).await;
        let other = planner.beside(1 - first).await;
        let beside = other.connect().await;
        Self {
            planner,
            _other: other,
            conn,
            beside,
            id,
            started,
        }
    }

    /// Sleeps until `ms` after the start.
    async fn at(&self, ms: u64) {
        sleep_until(self.started + Duration::from_millis(ms)).await;
    }

    /// How many file records are left.
    fn records(&self) -> usize {
        self.planner.fake.keys(b"i/").len()
    }
}

/// What a fetch of partition 0 of the topic `id` from `offset` answers: its code, and the base
/// offset and bytes of each batch.
async fn read(conn: &mut Conn, id: [u8; 16], offset: i64) -> (i16, Vec<(i64, Bytes)>) {
    let answer = fetch::fetch(conn, 17, ("t", id), &[(0, offset, ROOM)], ROOMY).await;
    let found = batches(partitions(&answer)[0]).iter();
    let found = found.map(|batch| (batch.base_offset, Bytes::from(batch.clone())));
    (codes(&answer)[0].1, found.collect())
}

fn refused(code: ErrorCode) -> (i16, Vec<(i64, Bytes)>) {
    (code.into(), Vec::new())
}

#[tokio::test(start_paused = true)]
async fn after_a_trim_every_broker_answers_the_live_records_as_before_and_no_other() {
    let mut two = Two::start().await;
    for time in [100, 900, 300, 400] {
        produce(&mut two.conn, &[time, time]).await;
    }
    two.at(299_000).await;
    let (code, stored) = read(&mut two.beside, two.id, 0).await;
    let bases: Vec<i64> = stored.iter().map(|(base, _)| *base).collect();
    assert_eq!((code, bases), (0, vec![0, 2, 4, 6]));
    assert_eq!(read(&mut two.conn, two.id, 0).await, (0, stored.clone()));
    assert_eq!(delete(&mut two.conn, 2, 4).await, (0, 4));
    two.at(303_000).await;
    assert_eq!(two.records(), 2, "file records left");
    let late = two.planner.beside(2).await;
    for (step, conn) in [
        ("the planner", &mut two.conn),
        ("another broker", &mut two.beside),
        ("one started since", &mut late.connect().await),
    ] {
        for (offset, from) in [(4, 2), (5, 2), (6, 3), (8, 4)] {
            let expected = (0, stored[from..].to_vec());
            let found = read(conn, two.id, offset).await;
            assert_eq!(found, expected, "{step}, a fetch from {offset}");
        }
        for offset in [0, 3] {
            let found = read(conn, two.id, offset).await;
            let expected = refused(ErrorCode::OffsetOutOfRange);
            assert_eq!(found, expected, "{step}, a fetch from {offset}");
        }
        for (timestamp, expected) in [
            (EARLIEST, (0, 4, -1)),
            (0, (0, 4, 300)),
            (350, (0, 6, 400)),
            (850, (0, -1, -1)),
            (LARGEST, (0, 6, 400)),
        ] {
            let found = one(conn, 9, (0, timestamp)).await;
            assert_eq!(found, expected, "{step}, the offset of {timestamp}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_fetch_of_a_record_trimmed_since_the_bounds_were_read_is_out_of_range() {
    let mut two = Two::start().await;
    for time in [100, 200] {
        produce(&mut two.conn, &[time]).await;
    }
    two.at(299_800).await;
    let (code, stored) = read(&mut two.beside, two.id, 0).await;
    assert_eq!((code, stored.len()), (0, 2));
    // That fetch reached the end, so the other broker reads the bounds once more within 50 ms.
    two.at(299_900).await;
    assert_eq!(delete(&mut two.conn, 2, 1).await, (0, 1));
    // Both passes are over, and the other broker goes by the bounds it read 600 ms ago.
    two.at(300_500).await;
    assert_eq!(two.records(), 1, "file records left");
    let gone = read(&mut two.beside, two.id, 0).await;
    assert_eq!(gone, refused(ErrorCode::OffsetOutOfRange));
    let live = read(&mut two.beside, two.id, 1).await;
    assert_eq!(live, (0, stored[1..].to_vec()));
}

#[tokio::test(start_paused = true)]
async fn a_fetch_of_a_deleted_topic_whose_records_were_trimmed_names_a_partition_that_is_gone() {
    let mut two = Two::start().await;
    produce(&mut two.conn, &[100]).await;
    two.at(299_800).await;
    assert_eq!(read(&mut two.beside, two.id, 0).await.0, 0);
    let deleted = topics::delete(&mut two.conn, 5, deletes_by_name(&["t"], 30_000)).await;
    assert_eq!(deleted[0].2, 0, "{deleted:?}");
    // The other broker still goes by the topic it read 700 ms ago.
    two.at(300_500).await;
    assert_eq!(two.records(), 0, "file records left");
    let found = read(&mut two.beside, two.id, 0).await;
    assert_eq!(found, refused(ErrorCode::UnknownTopicOrPartition));
    two.at(302_000).await;
    let found = read(&mut two.beside, two.id, 0).await;
    assert_eq!(found, refused(ErrorCode::UnknownTopicId), "read again");
}

/// The first two records are trimmed while the search reads the file of the first, which takes 2 s.
#[tokio::test(start_paused = true)]
async fn a_search_by_time_goes_on_from_the_new_start_when_its_records_are_trimmed_meanwhile() {
    let rows = [
        (
            "the largest was in the first",
            LARGEST,
            [900, 100, 300, 400],
        ),
        ("the second would match", 350, [100, 900, 300, 400]),
    ];
    for (step, timestamp, times) in rows {
        let mut two = Two::start().await;
        for time in times {
            produce(&mut two.conn, &[time]).await;
        }
        two.planner.bucket.slow_reads(Duration::from_secs(2));
        two.at(299_000).await;
        let deleting = async {
            sleep(Duration::from_millis(500)).await;
            delete(&mut two.conn, 2, 2).await
        };
        let (found, deleted) = tokio::join!(one(&mut two.beside, 9, (0, timestamp)), deleting);
        assert_eq!(deleted, (0, 2), "{step}");
        assert_eq!(two.records(), 2, "{step}: file records left");
        assert_eq!(found, (0, 3, 400), "{step}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_fetch_waiting_at_the_end_wakes_after_every_record_was_trimmed() {
    let mut two = Two::start().await;
    for time in [100, 200] {
        produce(&mut two.conn, &[time]).await;
    }
    two.at(299_000).await;
    assert_eq!(read(&mut two.beside, two.id, 0).await.1.len(), 2);
    assert_eq!(delete(&mut two.conn, 2, -1).await, (0, 2));
    let mut same = two.planner.connect().await;
    let late = two.planner.beside(2).await;
    let mut late = late.connect().await;
    let limits = Limits {
        max_wait_ms: 60_000,
        ..ROOMY
    };
    let id = two.id;
    let waiting = async |conn: &mut Conn| {
        let answer = fetch::fetch(conn, 17, ("t", id), &[(0, 2, ROOM)], limits).await;
        let bases: Vec<i64> = batches(partitions(&answer)[0])
            .iter()
            .map(|batch| batch.base_offset)
            .collect();
        (codes(&answer)[0].1, bases, Instant::now())
    };
    let end = two.started + Duration::from_secs(310);
    let fake = two.planner.fake.clone();
    let producing = async {
        sleep_until(end).await;
        assert_eq!(fake.keys(b"i/").len(), 0, "file records left");
        assert_eq!(produce(&mut two.conn, &[300]).await, 2);
        Instant::now()
    };
    let (planner, other, late, produced) = tokio::join!(
        waiting(&mut same),
        waiting(&mut two.beside),
        waiting(&mut late),
        producing
    );
    for (step, (code, bases, woken)) in [
        ("the planner", planner),
        ("another broker", other),
        ("one started since", late),
    ] {
        assert_eq!((code, bases), (0, vec![2]), "{step}");
        let after = woken.saturating_duration_since(produced);
        assert!(after <= Duration::from_millis(100), "{step}: {after:?}");
    }
}
