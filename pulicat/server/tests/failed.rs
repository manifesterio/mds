//! `Running::failed`: it resolves with an error when the driver dies, and stays pending while the
//! server runs, so a normal stop is never reported as a failure. Needs no backend.
use pulicat_adapters::DynamoEndpoint;
use pulicat_core::{
    LogletConfig, PutIfAbsentOutcome, ReadError, StoreKey, StoreRequest, StoreResponse,
    StoreVersion, Stored, TableName, Timed, TrimError, VirtualTableId, WallTime, WriteError,
};
use pulicat_proto::in_process;
use pulicat_server::config::{BackendConfig, Config};
use pulicat_server::env::{BoxFuture, DynStore, Env, Injected, LogletStores};
use pulicat_server::pb;
use pulicat_server::pb::kv_client::KvClient;
use pulicat_server::run::{Connections, Running, serve_with};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tonic::Code;
use tonic::transport::Channel;

/// Keeps what bootstrap and startup need: put-if-absent and get. Everything else fails.
#[derive(Default)]
struct Meta(Mutex<BTreeMap<StoreKey, Stored>>);

impl DynStore for Meta {
    fn execute(&self, req: StoreRequest) -> BoxFuture<'_, Timed<StoreResponse>> {
        let mut data = self.0.lock().unwrap();
        let value = match req {
            StoreRequest::PutIfAbsent { key, .. } if data.contains_key(&key) => {
                StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::AlreadyExists))
            }
            StoreRequest::PutIfAbsent { key, value } => {
                let version = StoreVersion::try_from(1_u64.to_be_bytes().to_vec()).unwrap();
                data.insert(key.clone(), Stored::new(key, value, version.clone()));
                StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(version)))
            }
            StoreRequest::Get { key } => StoreResponse::Get(Ok(data.get(&key).cloned())),
            StoreRequest::PutIfVersion { .. } => {
                StoreResponse::PutIfVersion(Err(WriteError::Unavailable))
            }
            StoreRequest::ListFrom { .. } => StoreResponse::ListFrom(Err(ReadError::Unavailable)),
        };
        let at = Some(WallTime::new(0));
        Box::pin(async move { Timed { value, at } })
    }

    fn delete_run(&self, _: StoreKey, _: StoreKey) -> BoxFuture<'_, Result<(), TrimError>> {
        Box::pin(async { Err(TrimError::Unavailable) })
    }
}

fn config() -> Config {
    let endpoint = DynamoEndpoint {
        endpoint_url: None,
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_secs(1),
        static_credentials: None,
    };
    let table = |name: &str| TableName::try_from(name.to_owned()).unwrap();
    let mut config = Config::new(
        VirtualTableId::try_from("failed".to_owned()).unwrap(),
        table("meta"),
        table("loglet"),
        BackendConfig::Dynamo(endpoint),
    );
    config.tick = Duration::from_millis(20);
    config
}

struct Served {
    running: Running,
    kv: KvClient<Channel>,
    /// Held because a service whose last channel is dropped sees its connections end, and stops.
    _admin: Channel,
}

/// A server whose loglet stores come from `loglets`.
async fn start(loglets: LogletStores) -> Served {
    let mut env = Env::real();
    env.backend = Some(Injected {
        meta: Arc::new(Meta::default()),
        loglets,
        snapshots: None,
    });
    let (client, kv) = in_process::pair();
    let (admin, admin_channel) = in_process::pair();
    let running = serve_with(env, Connections { client, admin }, config())
        .await
        .unwrap();
    Served {
        running,
        kv: KvClient::new(kv),
        _admin: admin_channel,
    }
}

fn put() -> pb::SubmitRequest {
    let put = pb::Put {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        cond: None,
    };
    pb::SubmitRequest {
        txn_id: vec![7; 16],
        ops: vec![pb::Op {
            op: Some(pb::op::Op::Put(put)),
        }],
    }
}

#[tokio::test]
async fn a_dead_driver_is_reported_and_stop_still_returns() {
    // The driver builds a loglet's store on its own task, so this panic kills the driver. The
    // panic message in the test output is expected.
    let mut s = start(Arc::new(|_: &LogletConfig| panic!("no loglet store here"))).await;
    // A put needs the loglet, if the driver has not reached for it already.
    let _ = tokio::time::timeout(Duration::from_secs(10), s.kv.submit(put())).await;
    let error = tokio::time::timeout(Duration::from_secs(10), s.running.failed())
        .await
        .expect("the driver's death was not reported");
    let error = error.to_string();
    assert!(
        error.contains("driver") && error.contains("panicked"),
        "{error}"
    );
    // Left running, the server would answer every call like this for ever.
    let status = s.kv.submit(put()).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable, "{status}");
    // The finished task is not awaited a second time.
    tokio::time::timeout(Duration::from_secs(10), s.running.stop())
        .await
        .expect("stop did not return");
}

#[tokio::test]
async fn a_running_server_is_not_failed_and_stops_normally() {
    let mut s = start(Arc::new(|_: &LogletConfig| None)).await;
    let waited = tokio::time::timeout(Duration::from_millis(500), s.running.failed()).await;
    assert!(waited.is_err(), "reported as failed: {:?}", waited.ok());
    tokio::time::timeout(Duration::from_secs(10), s.running.stop())
        .await
        .expect("stop did not return");
}
