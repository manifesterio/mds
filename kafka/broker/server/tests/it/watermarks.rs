//! Which file records a broker holds while others trim them: from the first that exists, without
//! those that are gone, and with every one committed since.
use crate::common::{Fake, counting};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_server::watermarks::Watermarks;
use mds_kafka_broker_storage::files::Slice;
use mds_kafka_broker_storage::log::{Bounds, Logs};
use mds_kafka_broker_storage::recent::Lookup;
use mds_kafka_broker_storage::values::{FileRecordValue, encode_counter};
use prost::Message as _;
use std::ops::RangeInclusive;
use std::time::Duration;
use tokio::time::sleep;

const AT: TopicPartition = TopicPartition {
    topic: TopicNum(1),
    partition: 0,
};

/// Commits the records of `seqs`, each a file with 2 records of partition 0 of topic 1.
fn commit(fake: &Fake, seqs: RangeInclusive<u64>) {
    fake.put(b"i", &encode_counter(*seqs.end()));
    for seq in seqs {
        let slice = Slice {
            at: AT,
            start: 0,
            len: 20,
            records: 2,
        };
        let file = FileName { run: RunId(1), seq };
        let record = FileRecordValue::from_slices(file, 5, &[slice]);
        fake.put(format!("i/{seq:020}").as_bytes(), &record.encode_to_vec());
    }
}

fn trim(fake: &Fake, seqs: RangeInclusive<u64>) {
    for seq in seqs {
        fake.delete(format!("i/{seq:020}").as_bytes());
    }
}

/// The bounds of the partition just after the record `as_of`: nothing of it was deleted.
fn bounds(as_of: u64) -> Bounds {
    Bounds {
        start: 0,
        end: 2 * as_of,
        as_of: IngestSeq(as_of),
    }
}

/// The records held, up to the record `as_of`.
fn held(view: &Watermarks, as_of: u64) -> Vec<u64> {
    let slices = view.slices(AT, bounds(as_of));
    slices.iter().map(|slice| slice.seq.0).collect()
}

/// A view of `fake` that holds the records up to `upto`.
async fn following(fake: &Fake, upto: u64) -> Watermarks {
    let logs = Logs::new(fake.kv(Duration::from_secs(1), counting()));
    let (view, _polls) = Watermarks::new(logs);
    view.catch_up(IngestSeq(upto)).await.unwrap();
    view
}

#[tokio::test(start_paused = true)]
async fn the_records_followed_go_on_after_those_that_were_trimmed() {
    let fake = Fake::default();
    commit(&fake, 1..=6);
    trim(&fake, 1..=3);
    let view = following(&fake, 6).await;
    assert_eq!(held(&view, 6), [4, 5, 6], "from the first that exists");
    commit(&fake, 7..=12);
    trim(&fake, 4..=9);
    view.catch_up(IngestSeq(12)).await.unwrap();
    assert_eq!(held(&view, 12), [10, 11, 12], "7 to 9 were never read");
}

#[tokio::test(start_paused = true)]
async fn with_no_record_left_all_that_is_held_is_dropped() {
    let fake = Fake::default();
    commit(&fake, 1..=3);
    let view = following(&fake, 3).await;
    commit(&fake, 4..=5);
    trim(&fake, 1..=5);
    view.catch_up(IngestSeq(5)).await.unwrap();
    for offset in [0, 9] {
        let found = view.find(AT, offset, bounds(5));
        assert_eq!(found, Lookup::Before, "offset {offset} is in no record");
    }
    let scans = fake.scans();
    view.catch_up(IngestSeq(5)).await.unwrap();
    assert_eq!(fake.scans(), scans, "nothing is left to read up to 5");
    commit(&fake, 6..=6);
    view.catch_up(IngestSeq(6)).await.unwrap();
    assert_eq!(held(&view, 6), [6]);
}

#[tokio::test(start_paused = true)]
async fn the_records_trimmed_are_dropped_and_the_others_stay() {
    let fake = Fake::default();
    commit(&fake, 1..=5);
    let view = following(&fake, 5).await;
    let steps: [(&str, RangeInclusive<u64>, &[u64]); 3] = [
        ("none was trimmed", 0..=0, &[1, 2, 3, 4, 5]),
        ("two were trimmed", 1..=2, &[3, 4, 5]),
        ("all were trimmed", 3..=5, &[]),
    ];
    for (step, trimmed, left) in steps {
        trim(&fake, trimmed);
        view.drop_trimmed().await.unwrap();
        assert_eq!(held(&view, 5), left, "{step}");
    }
    commit(&fake, 6..=6);
    view.catch_up(IngestSeq(6)).await.unwrap();
    assert_eq!(held(&view, 6), [6], "the next record");
}

#[tokio::test(start_paused = true)]
async fn a_record_read_while_the_trimmed_ones_are_dropped_stays() {
    let fake = Fake::default();
    commit(&fake, 1..=3);
    let view = following(&fake, 3).await;
    trim(&fake, 1..=3);
    // The answer that no record exists takes 100 ms to come; the record 4 is read meanwhile.
    fake.lag(Duration::from_millis(100));
    let read = async {
        sleep(Duration::from_millis(50)).await;
        fake.lag(Duration::ZERO);
        commit(&fake, 4..=4);
        view.catch_up(IngestSeq(4)).await.unwrap();
        held(&view, 4)
    };
    let (dropped, before) = tokio::join!(view.drop_trimmed(), read);
    dropped.unwrap();
    assert_eq!(before.last(), Some(&4), "read before the answer came");
    assert_eq!(held(&view, 4), [4]);
}
