//! `InitProducerId`: the producer ids of idempotent producers.
use crate::common::{Conn, EPOCH_MS, Serving};
use mds_kafka_broker_storage::values::{FenceValue, encode_counter};
use mds_kafka_protocol::{ErrorCode, InitProducerIdRequest, InitProducerIdResponse};
use prost::Message as _;

const NONE: (i64, i16) = (-1, -1);

fn code(error: ErrorCode) -> i16 {
    error.into()
}

/// The (error code, producer id, epoch) of an `InitProducerId` at `version`, carrying the producer
/// id and epoch `carried` from version 3, which has them.
pub async fn init(
    conn: &mut Conn,
    version: i16,
    transactional_id: Option<&str>,
    carried: (i64, i16),
) -> (i16, i64, i16) {
    let mut request = InitProducerIdRequest::default();
    request.transactional_id = transactional_id.map(str::to_owned);
    request.transaction_timeout_ms = 60_000;
    if version >= 3 {
        (request.producer_id, request.producer_epoch) = (Some(carried.0), Some(carried.1));
    }
    let answer: InitProducerIdResponse = conn.call("app", version, request).await;
    (answer.error_code, answer.producer_id, answer.producer_epoch)
}

#[tokio::test(start_paused = true)]
async fn every_version_hands_out_the_next_id_at_epoch_0() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    for version in 0..=5 {
        let found = init(&mut conn, version, None, NONE).await;
        assert_eq!(found, (0, i64::from(version), 0), "v{version}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_id_and_epoch_sent_get_a_new_id_and_one_without_the_other_is_invalid() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let invalid = (code(ErrorCode::InvalidRequest), -1, -1);
    for (n, version) in (3..=5).enumerate() {
        let found = init(&mut conn, version, None, (77, 4)).await;
        assert_eq!(found, (0, i64::try_from(n).unwrap(), 0), "v{version}");
        let found = init(&mut conn, version, None, (77, -1)).await;
        assert_eq!(found, invalid, "an id without an epoch at v{version}");
        let found = init(&mut conn, version, None, (-1, 4)).await;
        assert_eq!(found, invalid, "an epoch without an id at v{version}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_transactional_id_is_refused_the_empty_one_too() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let refused = (code(ErrorCode::TransactionalIdAuthorizationFailed), -1, -1);
    for version in 0..=5 {
        for id in ["txn", ""] {
            for carried in [NONE, (77, -1)] {
                let found = init(&mut conn, version, Some(id), carried).await;
                assert_eq!(found, refused, "{id:?} carrying {carried:?} at v{version}");
            }
        }
    }
    assert_eq!(serving.fake.value(b"pid"), None, "no id was taken");
}

#[tokio::test(start_paused = true)]
async fn while_pulicat_does_not_answer_the_client_is_told_to_retry() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    assert_eq!(conn.api_versions(3, 1).await.0, 1, "the run serves");
    serving.fake.cut_off(true);
    let found = init(&mut conn, 5, None, NONE).await;
    assert_eq!(found, (code(ErrorCode::CoordinatorLoadInProgress), -1, -1));
    serving.fake.cut_off(false);
    assert_eq!(init(&mut conn, 5, None, NONE).await, (0, 0, 0));
}

#[tokio::test(start_paused = true)]
async fn the_next_run_of_the_process_goes_on_with_its_block() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    assert_eq!(init(&mut conn, 5, None, NONE).await, (0, 0, 0));
    let fence = FenceValue {
        fenced_ms: EPOCH_MS,
        by_node: 5,
    };
    serving.fake.put(b"f/1", &fence.encode_to_vec());
    serving.fake.delete(b"b/0");
    assert!(conn.read_frame().await.is_none(), "the fenced run closes");
    let mut conn = serving.connect().await;
    assert_eq!(init(&mut conn, 5, None, NONE).await, (0, 1, 0));
    assert_eq!(serving.fake.value(b"pid"), Some(encode_counter(1000)));
}
