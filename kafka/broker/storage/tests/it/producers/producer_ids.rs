use crate::common::{Fake, Step, counting, start};
use mds_kafka_broker_storage::kv::{Cond, StoreError, put};
use mds_kafka_broker_storage::producer_ids::ProducerIds;
use mds_kafka_broker_storage::values::encode_counter;
use pulicat_proto::v1::abort_reason::Reason;
use pulicat_proto::v1::{Op, VersionMismatch};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

const RETRY_FOR: Duration = Duration::from_secs(3);

/// The ids of `count` calls of `ids`, in order.
async fn taken(ids: &ProducerIds, count: usize) -> Vec<i64> {
    let mut taken = Vec::new();
    for _ in 0..count {
        let id = ids.next().await;
        taken.push(id.unwrap_or_else(|e| panic!("expected an id, got {e:?}")).0);
    }
    taken
}

fn raise(to: u64, cond: Cond) -> Vec<Op> {
    vec![put(b"pid".to_vec(), encode_counter(to), cond)]
}

#[tokio::test(start_paused = true)]
async fn ids_start_at_0_and_a_block_of_1000_is_taken_at_a_time() {
    let (fake, kv) = start(RETRY_FOR);
    let ids = ProducerIds::new(kv);
    assert_eq!(taken(&ids, 1000).await, (0..1000).collect::<Vec<_>>());
    assert_eq!(fake.value(b"pid"), Some(encode_counter(1000)));
    let first = fake.version(b"pid").unwrap();
    assert_eq!(taken(&ids, 2).await, [1000, 1001]);
    assert_eq!(fake.value(b"pid"), Some(encode_counter(2000)));
    let expected = vec![raise(1000, Cond::Absent), raise(2000, Cond::Version(first))];
    assert_eq!(fake.submits(), expected, "one Submit per block");
}

#[tokio::test(start_paused = true)]
async fn a_block_goes_on_from_the_counter() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"pid", &encode_counter(7000));
    assert_eq!(taken(&ProducerIds::new(kv), 2).await, [7000, 7001]);
    assert_eq!(fake.value(b"pid"), Some(encode_counter(8000)));
}

#[tokio::test(start_paused = true)]
async fn two_brokers_at_once_never_hand_out_the_same_id() {
    let fake = Fake::default();
    fake.lag(Duration::from_millis(3));
    let one = Arc::new(ProducerIds::new(fake.kv(RETRY_FOR, counting())));
    let two = Arc::new(ProducerIds::new(fake.kv(RETRY_FOR, counting())));
    let each = |ids: Arc<ProducerIds>| tokio::spawn(async move { taken(&ids, 2500).await });
    let (a, b) = (each(Arc::clone(&one)), each(Arc::clone(&two)));
    let all: Vec<i64> = [a.await.unwrap(), b.await.unwrap()].concat();
    let distinct: BTreeSet<i64> = all.iter().copied().collect();
    assert_eq!(distinct.len(), all.len(), "an id was handed out twice");
    assert_eq!(fake.value(b"pid"), Some(encode_counter(6000)));
}

#[tokio::test(start_paused = true)]
async fn callers_waiting_for_a_block_share_it() {
    let (fake, kv) = start(RETRY_FOR);
    fake.lag(Duration::from_secs(1));
    let ids = Arc::new(ProducerIds::new(kv));
    let calls: Vec<_> = (0..5)
        .map(|_| {
            let ids = Arc::clone(&ids);
            tokio::spawn(async move { ids.next().await.unwrap().0 })
        })
        .collect();
    let mut got = Vec::new();
    for call in calls {
        got.push(call.await.unwrap());
    }
    got.sort_unstable();
    assert_eq!(got, [0, 1, 2, 3, 4]);
    assert_eq!(fake.submits().len(), 1, "one block for all five");
}

#[tokio::test(start_paused = true)]
async fn a_counter_that_moved_is_read_again() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"pid", &encode_counter(3000));
    let read = fake.version(b"pid").unwrap();
    let mismatch = VersionMismatch { actual: None };
    fake.abort_next(0, Reason::VersionMismatch(mismatch));
    assert_eq!(taken(&ProducerIds::new(kv), 1).await, [3000]);
    assert_eq!(fake.submits(), vec![raise(4000, Cond::Version(read)); 2]);
}

#[tokio::test(start_paused = true)]
async fn after_an_unknown_outcome_the_block_is_given_up_and_another_taken() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script([Step::Pass, Step::Forget]);
    let ids = ProducerIds::new(kv);
    assert_eq!(
        taken(&ids, 2).await,
        [1000, 1001],
        "the first block is skipped"
    );
    assert_eq!(fake.value(b"pid"), Some(encode_counter(2000)));
}

#[tokio::test(start_paused = true)]
async fn the_last_whole_block_below_the_largest_id_is_handed_out_and_then_none() {
    let last = i64::MAX.unsigned_abs();
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"pid", &encode_counter(last - 1000));
    let ids = ProducerIds::new(kv);
    assert_eq!(taken(&ids, 1).await, [i64::MAX - 1000]);
    assert_eq!(fake.value(b"pid"), Some(encode_counter(last)));
    for counter in [last - 999, last + 1, u64::MAX] {
        let (fake, kv) = start(RETRY_FOR);
        fake.put(b"pid", &encode_counter(counter));
        let Err(StoreError::Corrupt { key, .. }) = ProducerIds::new(kv).next().await else {
            panic!("expected no id from a counter at {counter}");
        };
        assert_eq!(key, "pid");
        assert_eq!(fake.submits(), Vec::<Vec<Op>>::new(), "nothing is written");
    }
}

#[tokio::test(start_paused = true)]
async fn when_pulicat_does_not_answer_the_next_call_takes_the_block() {
    let (fake, kv) = start(RETRY_FOR);
    fake.cut_off(true);
    let ids = ProducerIds::new(kv);
    let Err(StoreError::Unavailable(_)) = ids.next().await else {
        panic!("expected Unavailable while pulicat does not answer");
    };
    fake.cut_off(false);
    assert_eq!(taken(&ids, 1).await, [0]);
}
