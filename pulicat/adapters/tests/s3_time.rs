//! The time of an S3 call is the `Date` of its own answer. These tests put a scripted HTTP layer
//! under the store and need no S3.
use async_trait::async_trait;
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
};
use pulicat_adapters::{S3Endpoint, S3Store, StaticCredentials, connect_s3_through};
use pulicat_core::{
    BucketName, CasStore, KeyPrefix, ListLimit, LogPos, LogletId, PutIfAbsentOutcome,
    PutIfVersionOutcome, StoreKey, StoreValue, StoreVersion, VirtualTableId, WallTime, chain_key,
};
use std::num::NonZeroU32;
use std::time::Duration;

/// Answers by method and object, each object at another second. Slots below 4 exist and the
/// chain does not. A create finds its key taken and a replace finds another version, except that
/// a create of slot 9 succeeds, with an answer that has no `Date`.
#[derive(Debug)]
struct Script;

const CHAIN_SECOND: u64 = 40;

/// The second that an answer about slot `pos` names. The slots found are not in time order, and
/// the slots after the first missing one have the latest times of all.
fn second(pos: u64) -> u64 {
    match pos {
        0 => 23,
        1 => 29,
        2 => 21,
        3 => 27,
        4 => 25,
        _ => 50,
    }
}

fn time(second: u64) -> WallTime {
    WallTime::new(1_767_571_200_000 + second * 1_000)
}

#[async_trait]
impl HttpService for Script {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let object = request.uri().path().rsplit('/').next().unwrap();
        let slot: Option<u64> = object.parse().ok();
        let writes = request.method() == http::Method::PUT;
        // Later slots answer first, so the answers of one listing arrive out of order.
        for _ in 0..20 - slot.unwrap_or(0) {
            tokio::task::yield_now().await;
        }
        let (status, body) = match (writes, slot) {
            (true, Some(9)) => (200, ""),
            (true, _) => (412, "<Error><Code>PreconditionFailed</Code></Error>"),
            (false, Some(0..4)) => (200, "v"),
            (false, _) => (404, "<Error><Code>NoSuchKey</Code></Error>"),
        };
        let mut response = http::Response::builder()
            .status(status)
            .header("etag", "\"tag\"")
            .header("content-length", body.len());
        if slot != Some(9) {
            let second = slot.map_or(CHAIN_SECOND, second);
            response = response.header("date", format!("Mon, 05 Jan 2026 00:00:{second} GMT"));
        }
        Ok(response.body(body.to_owned().into()).unwrap())
    }
}

impl HttpConnector for Script {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Script))
    }
}

fn store() -> S3Store {
    let endpoint = S3Endpoint {
        endpoint_url: Some("http://localhost:1".to_owned()),
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_secs(5),
        static_credentials: Some(StaticCredentials {
            access_key: "dummy".to_owned(),
            secret_key: "dummysecret".to_owned(),
        }),
    };
    let bucket = BucketName::try_from("pulicat".to_owned()).unwrap();
    let client = connect_s3_through(&endpoint, &bucket, Script).unwrap();
    let prefix = KeyPrefix::try_from("logs".to_owned()).unwrap();
    let vt = VirtualTableId::try_from("main".to_owned()).unwrap();
    S3Store::new(client, prefix, vt).unwrap()
}

fn slot(pos: u64) -> StoreKey {
    StoreKey::for_slot(LogletId::new(1), LogPos::new(pos))
}

fn value() -> StoreValue {
    StoreValue::try_from(b"v".to_vec()).unwrap()
}

#[tokio::test]
async fn gets_made_together_each_have_the_time_of_their_own_answer() {
    let store = store();
    let gets = (0..5).map(|pos| store.get(slot(pos)));
    let answers = futures::future::join_all(gets).await;
    for (pos, answer) in (0..5).zip(answers) {
        assert_eq!(answer.at, Some(time(second(pos))), "{pos}");
        assert_eq!(answer.value.unwrap().is_some(), pos < 4, "{pos}");
    }
}

#[tokio::test]
async fn a_listing_has_the_latest_time_among_the_answers_it_uses() {
    let limit = ListLimit::new(NonZeroU32::new(8).unwrap());
    let listed = store().list_from(slot(0), limit).await;
    assert_eq!(listed.value.unwrap().items().len(), 4);
    assert_eq!(listed.at, Some(time(second(1))));
    let empty = store().list_from(chain_key(), limit).await;
    assert!(empty.value.unwrap().items().is_empty());
    assert_eq!(empty.at, Some(time(CHAIN_SECOND)));
}

#[tokio::test]
async fn a_refused_write_has_the_time_of_the_refusal() {
    let taken = store().put_if_absent(slot(2), value()).await;
    assert_eq!(taken.value, Ok(PutIfAbsentOutcome::AlreadyExists));
    assert_eq!(taken.at, Some(time(second(2))));
    let version = StoreVersion::try_from(b"\"old\"".to_vec()).unwrap();
    let differs = store().put_if_version(chain_key(), value(), version).await;
    assert_eq!(differs.value, Ok(PutIfVersionOutcome::VersionMismatch));
    assert_eq!(differs.at, Some(time(CHAIN_SECOND)));
}

#[tokio::test]
async fn an_answer_without_a_date_has_no_time() {
    let written = store().put_if_absent(slot(9), value()).await;
    let outcome = written.value.unwrap();
    assert!(matches!(outcome, PutIfAbsentOutcome::Written(_)));
    assert_eq!(written.at, None);
}
