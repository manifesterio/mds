//! Which failed `DynamoDB` requests the SDK sends again by itself: throttled ones only, after a
//! pause. The tests run against a small scripted HTTP server and need no `DynamoDB`.
use aws_config::retry::RetryMode;
use aws_sdk_dynamodb::config::{AsyncSleep, Sleep, StalledStreamProtectionConfig};
use pulicat_adapters::{DynamoClient, DynamoEndpoint, DynamoStore, StaticCredentials, connect};
use pulicat_core::{
    CasStore, PutIfAbsentOutcome, StoreKey, StoreValue, TableName, VirtualTableId, WriteError,
    chain_key,
};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// What the server does with one request.
#[derive(Clone, Copy, Debug)]
enum Answer {
    /// An error with this HTTP status and `DynamoDB` error code.
    Error(u16, &'static str),
    /// `200` with an empty object, what a successful `PutItem` returns.
    Ok,
    /// Closes the connection without answering.
    Close,
    /// Keeps the connection open and never answers.
    Silence,
}

/// Starts a server that gives the n-th request it receives the n-th answer, and the last answer
/// to every request after those. Returns its address and the count of requests received.
async fn server(answers: Vec<Answer>) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let received = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&received);
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(serve(socket, answers.clone(), Arc::clone(&counter)));
        }
    });
    (addr, received)
}

/// Answers the requests of one connection, in turn.
async fn serve(mut socket: TcpStream, answers: Vec<Answer>, received: Arc<AtomicUsize>) {
    let mut buf = Vec::new();
    loop {
        let head_end = loop {
            if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break at + 4;
            }
            if !read_more(&mut socket, &mut buf).await {
                return;
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).to_ascii_lowercase();
        let body_len: usize = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .map_or(0, |n| n.trim().parse().unwrap());
        while buf.len() < head_end + body_len {
            if !read_more(&mut socket, &mut buf).await {
                return;
            }
        }
        buf.drain(..head_end + body_len);
        let n = received.fetch_add(1, Ordering::SeqCst);
        let (status, body) = match answers[n.min(answers.len() - 1)] {
            Answer::Error(status, code) => (
                status,
                format!(r#"{{"__type":"com.amazonaws.dynamodb.v20120810#{code}","message":"x"}}"#),
            ),
            Answer::Ok => (200, "{}".to_owned()),
            Answer::Close => return,
            Answer::Silence => std::future::pending().await,
        };
        let response = format!(
            "HTTP/1.1 {status} X\r\ncontent-type: application/x-amz-json-1.0\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        if socket.write_all(response.as_bytes()).await.is_err() {
            return;
        }
    }
}

async fn read_more(socket: &mut TcpStream, buf: &mut Vec<u8>) -> bool {
    let mut chunk = [0_u8; 4096];
    match socket.read(&mut chunk).await {
        Ok(0) | Err(_) => false,
        Ok(n) => {
            buf.extend_from_slice(&chunk[..n]);
            true
        }
    }
}

/// The SDK's sleep, except that a pause of at most 2 s is recorded and skipped. The SDK's pauses
/// before a second and a third attempt are that short; every timeout the client sets is longer,
/// and runs for real.
#[derive(Clone, Debug, Default)]
struct Pauses(Arc<Mutex<Vec<Duration>>>);

impl AsyncSleep for Pauses {
    fn sleep(&self, duration: Duration) -> Sleep {
        if duration <= Duration::from_secs(2) {
            self.0.lock().unwrap().push(duration);
            Sleep::new(std::future::ready(()))
        } else {
            Sleep::new(tokio::time::sleep(duration))
        }
    }
}

async fn client(addr: SocketAddr, request_timeout: Duration) -> DynamoClient {
    connect(&DynamoEndpoint {
        endpoint_url: Some(format!("http://{addr}")),
        region: "us-east-1".to_owned(),
        request_timeout,
        static_credentials: Some(StaticCredentials {
            access_key: "test".to_owned(),
            secret_key: "test".to_owned(),
        }),
    })
    .await
}

fn store(client: DynamoClient) -> DynamoStore {
    let table = TableName::try_from("retry-test".to_owned()).unwrap();
    let vt = VirtualTableId::try_from("main".to_owned()).unwrap();
    DynamoStore::new(client, table, vt).unwrap()
}

fn key() -> StoreKey {
    chain_key()
}
fn value() -> StoreValue {
    StoreValue::try_from(vec![1]).unwrap()
}

#[tokio::test]
async fn the_client_uses_the_sdk_standard_retry_defaults() {
    let (addr, _) = server(vec![Answer::Ok]).await;
    let client = client(addr, Duration::from_secs(5)).await;
    let config = client.config().retry_config().unwrap();
    assert_eq!(config.mode(), RetryMode::Standard);
    assert_eq!(config.max_attempts(), 4);
    assert_eq!(config.initial_backoff(), Duration::from_secs(1));
    let spec = config.retry_spec().unwrap();
    assert_eq!(
        spec.non_throttling_initial_backoff(),
        Duration::from_millis(25)
    );
}

#[tokio::test]
async fn a_throttled_write_is_sent_again_after_a_pause() {
    for code in [
        "ProvisionedThroughputExceededException",
        "ThrottlingException",
        "RequestLimitExceeded",
    ] {
        let throttled = Answer::Error(400, code);
        let (addr, received) = server(vec![throttled, throttled, Answer::Ok]).await;
        let pauses = Pauses::default();
        let client = client(addr, Duration::from_secs(10)).await;
        // Stalled-stream protection is off: its checks every 100 ms also go through the sleep.
        let config = client
            .config()
            .to_builder()
            .sleep_impl(pauses.clone())
            .stalled_stream_protection(StalledStreamProtectionConfig::disabled());
        let store = store(DynamoClient::from_conf(config.build()));
        let written = store.put_if_absent(key(), value()).await;
        assert!(
            matches!(written, Ok(PutIfAbsentOutcome::Written(_))),
            "{code}: {written:?}"
        );
        assert_eq!(received.load(Ordering::SeqCst), 3, "{code}");
        // With full jitter, the pause before attempt n + 1 is drawn from 0 to 2^(n - 1) s.
        let pauses = pauses.0.lock().unwrap().clone();
        assert_eq!(pauses.len(), 2, "{code}: {pauses:?}");
        assert!(pauses[0] <= Duration::from_secs(1), "{code}: {pauses:?}");
        assert!(pauses[1] <= Duration::from_secs(2), "{code}: {pauses:?}");
    }
}

/// The SDK runs its retry classifiers twice per attempt; each throttled attempt still counts once.
/// The counter reads 0 from the client's start. The test's own recorder is set for this thread,
/// which runs the whole test.
#[test]
fn each_throttled_attempt_is_counted_once() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            let throttled = Answer::Error(400, "ThrottlingException");
            let (addr, received) = server(vec![throttled, throttled, Answer::Ok]).await;
            let client = client(addr, Duration::from_secs(10)).await;
            let config = client
                .config()
                .to_builder()
                .sleep_impl(Pauses::default())
                .stalled_stream_protection(StalledStreamProtectionConfig::disabled());
            let store = store(DynamoClient::from_conf(config.build()));
            let text = recorder.handle().render();
            assert!(
                text.lines()
                    .any(|l| l == "pulicat_dynamo_throttles_total 0"),
                "{text}"
            );
            let written = store.put_if_absent(key(), value()).await;
            assert!(matches!(written, Ok(PutIfAbsentOutcome::Written(_))));
            assert_eq!(received.load(Ordering::SeqCst), 3);
        });
    });
    let text = recorder.handle().render();
    assert!(
        text.lines()
            .any(|l| l == "pulicat_dynamo_throttles_total 2"),
        "{text}"
    );
}

/// Puts once against a server that answers `first`, then success; returns the outcome and the
/// count of requests sent.
async fn put_once(
    first: Answer,
    timeout: Duration,
) -> (Result<PutIfAbsentOutcome, WriteError>, usize) {
    let (addr, received) = server(vec![first, Answer::Ok]).await;
    let outcome = store(client(addr, timeout).await)
        .put_if_absent(key(), value())
        .await;
    (outcome, received.load(Ordering::SeqCst))
}

#[tokio::test]
async fn a_server_error_is_not_sent_again() {
    for status in [500, 503] {
        let first = Answer::Error(status, "InternalServerError");
        let (outcome, sent) = put_once(first, Duration::from_secs(1)).await;
        assert_eq!(
            (outcome, sent),
            (Err(WriteError::Indeterminate), 1),
            "{status}"
        );
    }
}

#[tokio::test]
async fn a_dropped_connection_is_not_sent_again() {
    let (outcome, sent) = put_once(Answer::Close, Duration::from_secs(1)).await;
    assert_eq!((outcome, sent), (Err(WriteError::Indeterminate), 1));
}

#[tokio::test]
async fn a_timed_out_write_is_not_sent_again() {
    let (outcome, sent) = put_once(Answer::Silence, Duration::from_millis(300)).await;
    assert_eq!((outcome, sent), (Err(WriteError::Indeterminate), 1));
}

#[tokio::test]
async fn a_condition_failure_is_not_sent_again() {
    let first = Answer::Error(400, "ConditionalCheckFailedException");
    let (outcome, sent) = put_once(first, Duration::from_secs(1)).await;
    assert_eq!((outcome, sent), (Ok(PutIfAbsentOutcome::AlreadyExists), 1));
}
