//! The metrics a server records, read back from a Prometheus recorder this test binary installs:
//! requests by result, refusals, callers that give up, store calls and the bytes the log wrote,
//! and the driver's gauges. Every test runs its servers under virtual tables of its own, so the
//! tests share the recorder but no series. Needs no backend.
// Metric values here are whole numbers far below 2^53, so they compare exactly as floats.
#![allow(clippy::float_cmp, clippy::cast_precision_loss)]
mod common;

use common::mem::{
    GRACE_MS, Mem, config, env_of, gated, injected, numbered, overload, put, start, submit,
};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use pulicat_core::{
    Key, LogletConfig, PutIfAbsentOutcome, ReadConsistency, ReplicaId, ReplicaRequest, StoreKey,
    StoreRequest, StoreResponse, Timed, TrimError, VirtualTableId, WriteError,
};
use pulicat_proto::in_process;
use pulicat_server::MAX_REQUESTS_IN_PROGRESS;
use pulicat_server::driver::{CallError, Driver, EVENT_QUEUE};
use pulicat_server::env::{BoxFuture, DynStore, ReplicaIds};
use pulicat_server::pb;
use pulicat_server::run::{Connections, MAX_REQUESTS_PER_CONNECTION, serve_with};
use pulicat_server::stores::{AnyStore, BackendClient, StoreFactory, Stores};
use pulicat_server::telemetry::SECONDS_BUCKETS;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tonic::Code;

/// The recorder of this test binary. A server makes its handles when it starts, so every test
/// asks for the recorder before it starts one.
fn recorder() -> &'static PrometheusHandle {
    static HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();
    HANDLE.get_or_init(|| {
        PrometheusBuilder::new()
            .set_buckets_for_metric(Matcher::Suffix("_seconds".to_owned()), SECONDS_BUCKETS)
            .unwrap()
            .install_recorder()
            .unwrap()
    })
}

/// The values of the series named `name` whose labels include all of `labels`.
fn series(name: &str, labels: &[(&str, &str)]) -> Vec<f64> {
    let text = recorder().render();
    let wanted: Vec<String> = labels.iter().map(|(k, v)| format!("{k}=\"{v}\"")).collect();
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| {
            let (series, value) = line.rsplit_once(' ')?;
            let (metric, labels) = series.split_once('{').unwrap_or((series, ""));
            let matches = metric == name && wanted.iter().all(|w| labels.contains(w.as_str()));
            matches.then(|| value.parse().unwrap())
        })
        .collect()
}

/// The sum of the series of `name` whose labels include all of `labels`; 0 when there is none.
fn total(name: &str, labels: &[(&str, &str)]) -> f64 {
    series(name, labels).iter().sum()
}

/// Waits up to ten seconds for `done`.
async fn eventually(what: &str, done: impl Fn() -> bool) {
    for _ in 0..200 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{what} did not happen:\n{}", recorder().render());
}

#[tokio::test]
async fn each_request_is_counted_with_its_result() {
    recorder();
    let vt = "m-results";
    let mut s = start(config(vt), |i| env_of(i, ReplicaIds::random())).await;
    // Before any request, the failures of Snapshot and Trim read 0, and no other method has a
    // series.
    let failures = [
        (
            "snapshot",
            [
                "failed_precondition",
                "unavailable",
                "internal",
                "aborted_status",
                "gave_up",
            ],
        ),
        (
            "trim",
            [
                "failed_precondition",
                "unavailable",
                "internal",
                "permission_denied",
                "gave_up",
            ],
        ),
    ];
    for (method, results) in failures {
        let of_method = [("virtual_table", vt), ("method", method)];
        assert_eq!(series("pulicat_requests_total", &of_method), [0.0; 5]);
        for result in results {
            let labels = [of_method[0], of_method[1], ("result", result)];
            assert_eq!(
                series("pulicat_requests_total", &labels),
                [0.0],
                "{method} {result}"
            );
        }
    }
    let of_table = [("virtual_table", vt)];
    assert_eq!(series("pulicat_requests_total", &of_table).len(), 10);
    submit(&mut s.kv, put("k", b"v")).await;
    // An Append on a value that is not a counter aborts.
    let append = pb::Append {
        key: b"k".to_vec(),
        value: b"e".to_vec(),
        n: 1,
        ..Default::default()
    };
    let aborting = pb::SubmitRequest {
        txn_id: vec![8; 16],
        ops: vec![pb::Op {
            op: Some(pb::op::Op::Append(append)),
        }],
    };
    submit(&mut s.kv, aborting).await;
    let mut bad = put("k", b"v");
    bad.txn_id = vec![1; 3];
    let status = s.kv.submit(bad).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    let get = pb::GetRequest {
        key: b"k".to_vec(),
        consistency: Some(pb::ReadConsistency {
            level: Some(pb::read_consistency::Level::Linearizable(
                pb::Linearizable {},
            )),
        }),
    };
    s.kv.get(get).await.unwrap();
    s.admin.snapshot(pb::SnapshotRequest {}).await.unwrap();
    s.admin.trim(pb::TrimRequest {}).await.unwrap();

    let count = |method, result| {
        let labels = [
            ("virtual_table", vt),
            ("method", method),
            ("result", result),
        ];
        total("pulicat_requests_total", &labels)
    };
    assert_eq!(count("submit", "committed"), 1.0);
    assert_eq!(count("submit", "aborted"), 1.0);
    assert_eq!(count("submit", "invalid_argument"), 1.0);
    assert_eq!(count("get", "ok"), 1.0);
    assert_eq!(count("snapshot", "ok"), 1.0);
    assert_eq!(count("trim", "ok"), 1.0);
    let labels = [
        ("virtual_table", vt),
        ("method", "submit"),
        ("result", "committed"),
    ];
    assert_eq!(
        total("pulicat_request_duration_seconds_count", &labels),
        1.0
    );
}

#[tokio::test]
async fn requests_over_the_server_limit_are_counted_as_refused() {
    const CONNECTIONS: usize = 5;
    recorder();
    let vt = "m-server-limit";
    let g = gated(CONNECTIONS, config(vt)).await;
    let refused = CONNECTIONS * MAX_REQUESTS_PER_CONNECTION - MAX_REQUESTS_IN_PROGRESS;
    overload(&g, MAX_REQUESTS_PER_CONNECTION, refused).await;
    let labels = [("virtual_table", vt), ("reason", "server_limit")];
    assert_eq!(
        total("pulicat_requests_refused_total", &labels),
        refused as f64
    );
    let labels = [("virtual_table", vt), ("result", "resource_exhausted")];
    assert_eq!(total("pulicat_requests_total", &labels), refused as f64);
    g.running.stop().await;
}

#[tokio::test]
async fn a_call_to_a_full_event_queue_is_counted_as_refused() {
    recorder();
    let vt = "m-queue";
    let (injected, meta, _) = injected();
    let factory = StoreFactory {
        client: BackendClient::Injected(injected),
        virtual_table: VirtualTableId::try_from(vt.to_owned()).unwrap(),
    };
    let stores = Stores {
        meta: Arc::new(AnyStore::Injected(meta as Arc<dyn DynStore>)),
        loglets: BTreeMap::new(),
        factory,
    };
    // The driver does not run, so the ticks fill its queue.
    let (_driver, handle) = Driver::new(ReplicaId::new(1), stores, Duration::from_secs(3600));
    for _ in 0..EVENT_QUEUE {
        handle.tick();
    }
    let get = ReplicaRequest::Get {
        key: Key::try_from(b"k".to_vec()).unwrap(),
        consistency: ReadConsistency::Linearizable,
    };
    assert_eq!(handle.call(get).await, Err(CallError::Overloaded));
    let labels = [("virtual_table", vt), ("reason", "event_queue_full")];
    assert_eq!(total("pulicat_requests_refused_total", &labels), 1.0);
}

#[tokio::test]
async fn a_caller_that_gives_up_is_counted() {
    recorder();
    let vt = "m-gave-up";
    let g = gated(1, config(vt)).await;
    // With the permit taken, the next write waits, and so does the submit.
    g.gate.acquire().await.unwrap().forget();
    let mut request = tonic::Request::new(numbered(5));
    request.set_timeout(Duration::from_millis(200));
    let mut kv = g.kvs[0].clone();
    assert!(kv.submit(request).await.is_err());
    let labels = [
        ("virtual_table", vt),
        ("method", "submit"),
        ("result", "gave_up"),
    ];
    eventually("a counted give-up", || {
        total("pulicat_requests_total", &labels) == 1.0
    })
    .await;
    g.gate.add_permits(1);
    g.running.stop().await;
}

#[tokio::test]
async fn requests_refused_by_the_connection_limit_are_received_and_not_handled() {
    recorder();
    let vt = "m-connection";
    let g = gated(1, config(vt)).await;
    overload(&g, MAX_REQUESTS_PER_CONNECTION + 44, 44).await;
    let received = total("pulicat_requests_received_total", &[("virtual_table", vt)]);
    let handled = total("pulicat_requests_total", &[("virtual_table", vt)]);
    assert_eq!(received - handled, 44.0);
    g.running.stop().await;
}

/// Passes requests to the store, except two log writes: the first is throttled, the second
/// takes the request timeout and has no answer. Adds up the bytes of the writes it applies.
struct Faulty {
    inner: Arc<Mem>,
    puts: AtomicUsize,
    written: Arc<AtomicU64>,
}

impl DynStore for Faulty {
    fn execute(&self, req: StoreRequest) -> BoxFuture<'_, Timed<StoreResponse>> {
        Box::pin(async move {
            let StoreRequest::PutIfAbsent { value, .. } = &req else {
                return self.inner.execute(req).await;
            };
            let bytes = u64::try_from(value.as_bytes().len()).unwrap();
            let error = match self.puts.fetch_add(1, Ordering::SeqCst) {
                0 => WriteError::Throttled,
                1 => {
                    tokio::time::sleep(config("timeout").request_timeout()).await;
                    WriteError::Indeterminate
                }
                _ => {
                    let resp = self.inner.execute(req).await;
                    let out = &resp.value;
                    if let StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(_))) = out {
                        self.written.fetch_add(bytes, Ordering::SeqCst);
                    }
                    return resp;
                }
            };
            Timed {
                value: StoreResponse::PutIfAbsent(Err(error)),
                at: None,
            }
        })
    }

    fn delete_run(&self, from: StoreKey, to: StoreKey) -> BoxFuture<'_, Result<(), TrimError>> {
        DynStore::delete_run(&*self.inner, from, to)
    }
}

#[tokio::test]
async fn store_calls_are_counted_by_result_with_the_bytes_written() {
    recorder();
    let vt = "m-store";
    let (mut injected, _meta, _snapshots) = injected();
    let written = Arc::new(AtomicU64::new(0));
    let faulty = Arc::new(Faulty {
        inner: Arc::new(Mem::default()),
        puts: AtomicUsize::new(0),
        written: Arc::clone(&written),
    });
    injected.loglets =
        Arc::new(move |_: &LogletConfig| Some(Arc::clone(&faulty) as Arc<dyn DynStore>));
    let (client, kv_channel) = in_process::pair();
    let (admin, _admin_channel) = in_process::pair();
    let env = env_of(injected, ReplicaIds::random());
    let running = serve_with(env, Connections { client, admin }, config(vt))
        .await
        .unwrap();
    let mut kv = pb::kv_client::KvClient::new(kv_channel);
    submit(&mut kv, put("k", b"v")).await;

    let calls = |store, operation, result| {
        let labels = [
            ("virtual_table", vt),
            ("store", store),
            ("operation", operation),
            ("result", result),
        ];
        total("pulicat_store_calls_total", &labels)
    };
    // The core sends an unanswered write again, so the one that times out may end last.
    eventually("the counted store calls", || {
        calls("log", "put_if_absent", "ok") >= 1.0
            && calls("log", "put_if_absent", "timed_out") == 1.0
    })
    .await;
    assert_eq!(calls("log", "put_if_absent", "throttled"), 1.0);
    assert!(calls("meta", "get", "ok") >= 1.0);
    let labels = [("virtual_table", vt), ("store", "log")];
    assert!(total("pulicat_store_call_duration_seconds_count", &labels) >= 3.0);
    let bytes = total("pulicat_log_bytes_written_total", &[("virtual_table", vt)]);
    assert!(bytes > 0.0);
    assert_eq!(bytes, written.load(Ordering::SeqCst) as f64);
    running.stop().await;
}

/// The store's clock passes the age limit of the server's chain at once, as after a long pause.
#[tokio::test]
async fn a_log_reply_too_long_after_the_chain_is_counted_and_submits_go_on() {
    recorder();
    let vt = "m-late";
    let mut s = start(config(vt), |i| env_of(i, ReplicaIds::random())).await;
    submit(&mut s.kv, numbered(1)).await;
    s.meta.clock.fetch_add(60_000, Ordering::SeqCst);
    submit(&mut s.kv, numbered(2)).await;
    eventually("a counted late reply", || {
        total("pulicat_log_replies_late_total", &[("virtual_table", vt)]) >= 1.0
    })
    .await;
    s.running.stop().await;
}

/// The value of the gauge `name` of `vt`, if it was ever set.
fn gauge(name: &str, vt: &str) -> Option<f64> {
    series(name, &[("virtual_table", vt)]).first().copied()
}

#[tokio::test]
async fn the_gauges_follow_the_server_on_its_ticks() {
    recorder();
    let vt = "m-gauges";
    let mut s = start(config(vt), |i| env_of(i, ReplicaIds::random())).await;
    submit(&mut s.kv, put("k", b"v")).await;
    // A tick after the submit was answered: nothing is in progress or waiting.
    eventually("a tick with one key and nothing waiting", || {
        gauge("pulicat_keys", vt) == Some(1.0)
            && gauge("pulicat_requests_in_progress", vt) == Some(0.0)
            && gauge("pulicat_txns_queued", vt) == Some(0.0)
            && gauge("pulicat_reads_waiting", vt) == Some(0.0)
    })
    .await;
    let since = gauge("pulicat_entries_since_snapshot", vt).unwrap();
    assert!(since >= 1.0, "{since}");
    assert_eq!(gauge("pulicat_serving", vt), Some(1.0));
    assert!(gauge("pulicat_driver_events_waiting", vt).is_some());
    let age = gauge("pulicat_chain_age_seconds", vt).unwrap();
    assert!((0.0..60.0).contains(&age), "{age}");
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let tick = gauge("pulicat_last_tick_seconds", vt).unwrap();
    assert!((now.as_secs_f64() - tick).abs() < 60.0, "{tick}");
    let busy = total(
        "pulicat_driver_busy_nanoseconds_total",
        &[("virtual_table", vt)],
    );
    assert!(busy > 0.0);
    if cfg!(target_os = "linux") {
        eventually("the resident memory", || {
            total("pulicat_process_resident_bytes", &[]) > 0.0
        })
        .await;
    }
    s.running.stop().await;
}

/// Server A snapshots and trims the log below position 1; driver B then starts from nothing
/// over the same stores, finds its position trimmed and, with no snapshot store, cannot reload.
#[tokio::test]
async fn serving_drops_to_zero_when_the_replica_must_reload() {
    recorder();
    let (injected, meta, _snapshots) = injected();
    let (client, kv_channel) = in_process::pair();
    let (admin, admin_channel) = in_process::pair();
    let env = env_of(injected.clone(), ReplicaIds::random());
    let a = serve_with(env, Connections { client, admin }, config("m-reload-a"))
        .await
        .unwrap();
    let mut kv = pb::kv_client::KvClient::new(kv_channel);
    let mut admin = pb::admin_client::AdminClient::new(admin_channel);
    submit(&mut kv, put("k", b"v")).await;
    admin.snapshot(pb::SnapshotRequest {}).await.unwrap();
    meta.clock.fetch_add(GRACE_MS, Ordering::SeqCst);
    let trimmed = admin.trim(pb::TrimRequest {}).await.unwrap().into_inner();
    assert!(!trimmed.deleted.is_empty(), "{trimmed:?}");

    let factory = StoreFactory {
        client: BackendClient::Injected(injected.clone()),
        virtual_table: VirtualTableId::try_from("m-reload-b".to_owned()).unwrap(),
    };
    let stores = Stores {
        meta: Arc::new(AnyStore::Injected(Arc::clone(&injected.meta))),
        loglets: BTreeMap::new(),
        factory,
    };
    let (driver, _b) = Driver::new(ReplicaId::new(2), stores, Duration::from_millis(20));
    tokio::spawn(driver.run());
    // A gauge reads 0 from the start, so B must also have ticked.
    eventually("B not serving", || {
        gauge("pulicat_last_tick_seconds", "m-reload-b") > Some(0.0)
            && gauge("pulicat_serving", "m-reload-b") == Some(0.0)
    })
    .await;
    assert_eq!(gauge("pulicat_serving", "m-reload-a"), Some(1.0));
    a.stop().await;
}
