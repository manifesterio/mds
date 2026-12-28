//! The S3 store held to the shared store contract. These tests run only when `S3_ENDPOINT` is
//! set (for example `http://localhost:8333`, an S3-compatible server with the bucket already
//! created); the bucket is `S3_BUCKET`, default `pulicat`. Otherwise each test says so and
//! passes. Every test writes under a key prefix of its own, so the storage starts empty.
//!
//! Each client sends its requests through a guard that records any request other than a GET of
//! an object or a conditional PUT; the tests assert that it saw none.
mod common;

use async_trait::async_trait;
use object_store::ObjectStoreExt;
use object_store::aws::AmazonS3Builder;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use object_store::path::Path;
use pulicat_adapters::{LocalSnapshotStore, S3SnapshotStore};
use pulicat_adapters::{
    S3Client, S3Endpoint, S3Store, StaticCredentials, connect_s3_through, execute,
};
use pulicat_contract::{
    Stores, check_snapshot_store_contract, check_store_contract, check_trim_contract,
};
use pulicat_core::{
    BucketName, CasStore, KeyPrefix, ListLimit, PutIfAbsentOutcome, PutIfVersionOutcome,
    SnapshotLocation, StoreKey, StoreRequest, StoreResponse, StoreValue, VirtualTableId,
    WriteError,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The requests the guard refused to call acceptable, as text.
type Violations = Arc<Mutex<Vec<String>>>;

/// Passes every request on to the real HTTP client and records the ones the store must never make.
#[derive(Debug)]
struct Guard {
    inner: HttpClient,
    violations: Violations,
    allowed: fn(&HttpRequest) -> bool,
}

/// Whether the store is allowed to make `request`: a GET of one object, or a PUT that carries
/// a precondition.
fn allowed(request: &HttpRequest) -> bool {
    let uri = request.uri();
    match *request.method() {
        http::Method::GET => {
            let key_part = uri.path().trim_matches('/');
            uri.query().is_none() && key_part.contains('/')
        }
        http::Method::PUT => {
            request.headers().contains_key("if-none-match")
                || request.headers().contains_key("if-match")
        }
        _ => false,
    }
}

#[async_trait]
impl HttpService for Guard {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        if !(self.allowed)(&request) {
            self.violations
                .lock()
                .unwrap()
                .push(format!("{} {}", request.method(), request.uri()));
        }
        self.inner.execute(request).await
    }
}

#[derive(Debug)]
struct Guarded {
    violations: Violations,
    allowed: fn(&HttpRequest) -> bool,
}

impl HttpConnector for Guarded {
    fn connect(&self, options: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Guard {
            inner: ReqwestConnector::default().connect(options)?,
            violations: self.violations.clone(),
            allowed: self.allowed,
        }))
    }
}

fn unique(what: &str) -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "{what}{nanos}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn credentials() -> StaticCredentials {
    StaticCredentials {
        access_key: "dummy".to_owned(),
        secret_key: "dummysecret".to_owned(),
    }
}

fn endpoint_at(url: &str, timeout: Duration) -> S3Endpoint {
    S3Endpoint {
        endpoint_url: Some(url.to_owned()),
        region: "us-east-1".to_owned(),
        request_timeout: timeout,
        static_credentials: Some(credentials()),
    }
}

fn bucket_name() -> BucketName {
    let name = std::env::var("S3_BUCKET").unwrap_or_else(|_| "pulicat".to_owned());
    BucketName::try_from(name).unwrap()
}

fn client(url: &str, timeout: Duration, bucket: &BucketName, violations: &Violations) -> S3Client {
    client_allowing(url, timeout, bucket, violations, allowed)
}

fn client_allowing(
    url: &str,
    timeout: Duration,
    bucket: &BucketName,
    violations: &Violations,
    allowed: fn(&HttpRequest) -> bool,
) -> S3Client {
    connect_s3_through(
        &endpoint_at(url, timeout),
        bucket,
        Guarded {
            violations: violations.clone(),
            allowed,
        },
    )
    .unwrap()
}

/// What the log may do, and also delete exact objects by key: a DELETE of one object, or a POST
/// of the multi-object delete. Listing stays forbidden.
fn allowed_with_deletes(request: &HttpRequest) -> bool {
    let uri = request.uri();
    let bucket_level = !uri.path().trim_matches('/').contains('/');
    match *request.method() {
        http::Method::DELETE => !bucket_level && uri.query().is_none(),
        http::Method::POST => uri.query() == Some("delete"),
        _ => allowed(request),
    }
}

/// What snapshot objects may do on top of the deletes: multipart uploads and ranged GETs of one
/// object. A request on the bucket itself is never allowed, so nothing lists.
fn allowed_for_snapshots(request: &HttpRequest) -> bool {
    let uri = request.uri();
    let bucket_level = !uri.path().trim_matches('/').contains('/');
    let query = uri.query().unwrap_or_default();
    match *request.method() {
        http::Method::GET => !bucket_level && !query.contains("list"),
        http::Method::POST => {
            query == "delete"
                || (!bucket_level
                    && (query.trim_end_matches('=') == "uploads" || query.starts_with("uploadId=")))
        }
        http::Method::PUT => !bucket_level && query.contains("partNumber="),
        http::Method::DELETE => !bucket_level,
        _ => false,
    }
}

fn prefix() -> KeyPrefix {
    KeyPrefix::try_from(unique("t")).unwrap()
}
fn vt(name: &str) -> VirtualTableId {
    VirtualTableId::try_from(name.to_owned()).unwrap()
}
fn key(text: &str) -> StoreKey {
    StoreKey::try_from(text.as_bytes().to_vec()).unwrap()
}
fn slot(loglet: u64, pos: u64) -> StoreKey {
    key(&format!("{loglet:020}/{pos:020}"))
}
fn value(bytes: &[u8]) -> StoreValue {
    StoreValue::try_from(bytes.to_vec()).unwrap()
}
fn limit(n: u32) -> ListLimit {
    ListLimit::new(n.try_into().unwrap())
}

/// The endpoint, or `None` (after saying so) when the test should be skipped.
fn endpoint(test: &str) -> Option<String> {
    let url = std::env::var("S3_ENDPOINT").ok();
    if url.is_none() {
        println!("skipped {test}: S3_ENDPOINT is not set");
    }
    url
}

fn assert_no_violations(violations: &Violations) {
    let seen = violations.lock().unwrap();
    assert!(seen.is_empty(), "forbidden requests: {seen:?}");
}

/// Starts a test: a store under a fresh prefix, or `None` without an endpoint.
fn setup(test: &str) -> Option<(String, KeyPrefix, Violations, S3Store)> {
    let url = endpoint(test)?;
    let violations = Violations::default();
    let prefix = prefix();
    let store = S3Store::new(
        client(&url, Duration::from_secs(30), &bucket_name(), &violations),
        prefix.clone(),
        vt("main"),
    )
    .unwrap();
    Some((url, prefix, violations, store))
}

#[tokio::test(flavor = "multi_thread")]
async fn s3_store_meets_the_store_contract() {
    let test = "s3_store_meets_the_store_contract";
    let Some(url) = endpoint(test) else {
        return;
    };
    let violations = Violations::default();
    let bucket = bucket_name();
    let patient = client(&url, Duration::from_secs(30), &bucket, &violations);
    let prefix = prefix();
    // The impatient stores talk to a server that never answers, so every request times out.
    let silent = common::black_hole().await;
    let impatient = client(
        &format!("http://{silent}"),
        Duration::from_millis(200),
        &bucket,
        &violations,
    );
    let missing = client(
        &url,
        Duration::from_secs(30),
        &BucketName::try_from(unique("pulicat-missing-")).unwrap(),
        &violations,
    );
    let (open_client, open_prefix, slow_prefix) = (patient, prefix.clone(), prefix.clone());
    let stores = Stores {
        open: Box::new(move |vt| {
            S3Store::new(open_client.clone(), open_prefix.clone(), vt.clone()).unwrap()
        }),
        impatient: Box::new(move |vt| {
            S3Store::new(impatient.clone(), slow_prefix.clone(), vt.clone()).unwrap()
        }),
        missing: S3Store::new(missing, prefix, vt("main")).unwrap(),
    };
    let started = std::time::Instant::now();
    let result = check_store_contract(&stores).await;
    println!("contract run took {:?}", started.elapsed());
    match result {
        Ok(observed) => {
            println!("contract met; observed {observed:?}");
            assert!(observed.short_pages > 0, "no short page was ever returned");
        }
        Err(violations) => {
            for v in &violations {
                println!("violation: {v}");
            }
            panic!("{} contract violation(s)", violations.len());
        }
    }
    assert_no_violations(&violations);
}

#[tokio::test]
async fn a_slot_replace_is_refused() {
    let Some((_, _, violations, store)) = setup("a_slot_replace_is_refused") else {
        return;
    };
    let k = slot(1, 1);
    let created = store.put_if_absent(k.clone(), value(b"a")).await;
    let PutIfAbsentOutcome::Written(v) = created.value.unwrap() else {
        panic!("create");
    };
    let refused = store.put_if_version(k.clone(), value(b"b"), v).await;
    assert_eq!(refused.value, Err(WriteError::Unavailable));
    let got = store.get(k).await.value.unwrap().unwrap();
    assert_eq!(got.value().as_bytes(), b"a");
    assert_no_violations(&violations);
}

#[tokio::test]
async fn objects_land_at_the_documented_keys() {
    let Some((url, prefix, violations, store)) = setup("objects_land_at_the_documented_keys")
    else {
        return;
    };
    store
        .put_if_absent(slot(1, 1), value(b"slot bytes"))
        .await
        .value
        .unwrap();
    store
        .put_if_absent(key("chain"), value(b"chain bytes"))
        .await
        .value
        .unwrap();
    // A plain client, not the store, reads the objects back at their documented keys.
    let plain = AmazonS3Builder::new()
        .with_endpoint(&url)
        .with_allow_http(true)
        .with_region("us-east-1")
        .with_access_key_id("dummy")
        .with_secret_access_key("dummysecret")
        .with_bucket_name(bucket_name().as_str())
        .with_virtual_hosted_style_request(false)
        .build()
        .unwrap();
    let base = prefix.as_str();
    for (object, want) in [
        (
            format!("{base}/vt:main/ll:00000000000000000001/00000000000000000001"),
            &b"slot bytes"[..],
        ),
        (format!("{base}/vt:main/chain"), &b"chain bytes"[..]),
    ] {
        let got = plain
            .get(&Path::parse(&object).unwrap())
            .await
            .unwrap_or_else(|e| panic!("{object}: {e}"))
            .bytes()
            .await
            .unwrap();
        assert_eq!(&got[..], want, "{object}");
    }
    assert_no_violations(&violations);
}

#[tokio::test]
async fn the_version_is_the_etag() {
    let Some((_, _, violations, store)) = setup("the_version_is_the_etag") else {
        return;
    };
    let k = key("chain");
    let created = store.put_if_absent(k.clone(), value(b"a")).await;
    let PutIfAbsentOutcome::Written(v) = created.value.unwrap() else {
        panic!("create");
    };
    let got = store.get(k).await.value.unwrap().unwrap();
    assert_eq!(got.version(), &v);
    let text = std::str::from_utf8(v.as_bytes()).unwrap();
    assert!(text.starts_with('"') && text.ends_with('"'), "{text}");
    assert_no_violations(&violations);
}

#[tokio::test]
async fn execute_runs_each_request_kind() {
    let Some((_, _, violations, store)) = setup("execute") else {
        return;
    };
    let chain = key("chain");
    let put = StoreRequest::PutIfAbsent {
        key: chain.clone(),
        value: value(b"a"),
    };
    let put = execute(&store, put).await.value;
    let StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(v))) = put else {
        panic!("put");
    };
    let swap = StoreRequest::PutIfVersion {
        key: chain.clone(),
        value: value(b"b"),
        expected: v,
    };
    assert!(matches!(
        execute(&store, swap).await.value,
        StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_)))
    ));
    let get = StoreRequest::Get { key: chain.clone() };
    let StoreResponse::Get(Ok(Some(got))) = execute(&store, get).await.value else {
        panic!("get");
    };
    assert_eq!(got.value().as_bytes(), b"b");
    let list = StoreRequest::ListFrom {
        from: chain,
        limit: limit(3),
    };
    let StoreResponse::ListFrom(Ok(page)) = execute(&store, list).await.value else {
        panic!("list")
    };
    assert_eq!(page.items().len(), 1);
    assert_no_violations(&violations);
}

fn request(method: http::Method, uri: &str, headers: &[(&str, &str)]) -> HttpRequest {
    let mut builder = http::Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder
        .body(object_store::client::HttpRequestBody::empty())
        .unwrap()
}

#[test]
fn the_guard_refuses_what_the_store_must_never_do() {
    use http::Method;
    let host = "http://localhost:8333";
    let refused = [
        (Method::GET, "/pulicat?list-type=2&prefix=x/", vec![]),
        (Method::GET, "/pulicat", vec![]),
        (Method::DELETE, "/pulicat/a/b", vec![]),
        (Method::HEAD, "/pulicat/a/b", vec![]),
        (Method::POST, "/pulicat/a/b?uploads", vec![]),
        (Method::PUT, "/pulicat/a/b", vec![]),
    ];
    for (method, path, headers) in refused {
        let r = request(method.clone(), &format!("{host}{path}"), &headers);
        assert!(!allowed(&r), "{method} {path} must be refused");
    }
    let accepted = [
        (Method::GET, "/pulicat/a/vt:t/chain", vec![]),
        (Method::PUT, "/pulicat/a/b", vec![("if-none-match", "*")]),
        (Method::PUT, "/pulicat/a/b", vec![("if-match", "\"x\"")]),
    ];
    for (method, path, headers) in accepted {
        let r = request(method.clone(), &format!("{host}{path}"), &headers);
        assert!(allowed(&r), "{method} {path} must be accepted");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn s3_store_meets_the_trim_contract() {
    let test = "s3_store_meets_the_trim_contract";
    let Some(url) = endpoint(test) else {
        return;
    };
    let violations = Violations::default();
    let bucket = bucket_name();
    let patient = client_allowing(
        &url,
        Duration::from_secs(30),
        &bucket,
        &violations,
        allowed_with_deletes,
    );
    let prefix = prefix();
    let (open_client, open_prefix, slow_client, slow_prefix) = (
        patient.clone(),
        prefix.clone(),
        patient.clone(),
        prefix.clone(),
    );
    let stores = Stores {
        open: Box::new(move |vt| {
            S3Store::new(open_client.clone(), open_prefix.clone(), vt.clone()).unwrap()
        }),
        impatient: Box::new(move |vt| {
            S3Store::new(slow_client.clone(), slow_prefix.clone(), vt.clone()).unwrap()
        }),
        missing: S3Store::new(patient, prefix, vt("main")).unwrap(),
    };
    if let Err(found) = check_trim_contract(&stores).await {
        for v in &found {
            println!("violation: {v}");
        }
        panic!("{} trim contract violation(s)", found.len());
    }
    assert_no_violations(&violations);
}

fn snapshot_location() -> SnapshotLocation {
    SnapshotLocation {
        bucket: bucket_name(),
        prefix: prefix(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn s3_snapshot_store_meets_the_snapshot_contract() {
    let test = "s3_snapshot_store_meets_the_snapshot_contract";
    let Some(url) = endpoint(test) else {
        return;
    };
    let violations = Violations::default();
    let client = client_allowing(
        &url,
        Duration::from_secs(60),
        &bucket_name(),
        &violations,
        allowed_for_snapshots,
    );
    let store = S3SnapshotStore::new(client, vt("main"));
    if let Err(found) = check_snapshot_store_contract(&store, &snapshot_location()).await {
        for v in &found {
            println!("violation: {v}");
        }
        panic!("{} snapshot contract violation(s)", found.len());
    }
    assert_no_violations(&violations);
}

#[tokio::test(flavor = "multi_thread")]
async fn local_snapshot_store_meets_the_snapshot_contract() {
    let dir = std::env::temp_dir().join(unique("snapshots-"));
    std::fs::create_dir_all(&dir).unwrap();
    let store = LocalSnapshotStore::new(dir.clone(), vt("main"));
    let result = check_snapshot_store_contract(&store, &snapshot_location()).await;
    let _ = std::fs::remove_dir_all(&dir);
    if let Err(found) = result {
        for v in &found {
            println!("violation: {v}");
        }
        panic!("{} snapshot contract violation(s)", found.len());
    }
}

/// A location in another bucket than the client's is refused, and no request is sent.
#[tokio::test]
async fn s3_snapshot_store_refuses_another_bucket() {
    use pulicat_core::{ReadError, SnapshotId, SnapshotStore};
    let Some(url) = endpoint("s3_snapshot_store_refuses_another_bucket") else {
        return;
    };
    let violations = Violations::default();
    let client = client_allowing(
        &url,
        Duration::from_secs(5),
        &bucket_name(),
        &violations,
        |_| false,
    );
    let store = S3SnapshotStore::new(client, vt("main"));
    let elsewhere = SnapshotLocation {
        bucket: BucketName::try_from(unique("pulicat-other-")).unwrap(),
        prefix: prefix(),
    };
    let id = SnapshotId::new(1);
    assert_eq!(
        store.begin(id, &elsewhere).await.err(),
        Some(WriteError::Unavailable)
    );
    assert_eq!(
        store.read(id, &elsewhere, 0, 8).await,
        Err(ReadError::Unavailable)
    );
    assert_eq!(
        store.delete(id, &elsewhere).await,
        Err(WriteError::Unavailable)
    );
    assert_no_violations(&violations);
}
