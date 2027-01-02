//! A whole server on stores the test supplies: in-memory stores injected through `serve_with`,
//! real gRPC over in-process connections, and a store clock and replica ids the test controls.
//! Needs no backend.
mod common;

use common::mem::{
    GRACE_MS, Mem, START_MS, Served, config, env_of, gated, injected, numbered, overload, put,
    start, submit,
};
use pulicat_core::{
    BucketName, CasStore, Chain, KeyPrefix, KvState, PutIfVersionOutcome, ReplicaId,
    SnapshotLocation, StoreKey, StoreRequest, StoreResponse, StoreValue, StoredChain, Timed,
    TrimError, VirtualTableId, WriteError, chain_key, encode_chain,
};
use pulicat_proto::in_process;
use pulicat_server::MAX_REQUESTS_IN_PROGRESS;
use pulicat_server::config::Config;
use pulicat_server::driver::Driver;
use pulicat_server::env::{BoxFuture, DynStore, Injected, ReplicaIds};
use pulicat_server::pb;
use pulicat_server::pb::admin_client::AdminClient;
use pulicat_server::pb::kv_client::KvClient;
use pulicat_server::pb::read_consistency::Level;
use pulicat_server::pb::submit_response::Outcome;
use pulicat_server::run::{Connections, MAX_REQUESTS_PER_CONNECTION, Running, serve_with};
use pulicat_server::stores::{AnyStore, BackendClient, StoreFactory, Stores};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tonic::transport::Channel;
use tonic::{Code, Status};

async fn chain_of(meta: &Mem) -> Chain {
    let stored = meta.get(chain_key()).await.value.unwrap().unwrap();
    StoredChain::from_stored(&stored).unwrap().chain().clone()
}

#[tokio::test]
async fn an_injected_server_serves_puts_gets_and_snapshots() {
    let mut s = start(config("injected"), |i| {
        env_of(i, ReplicaIds::from_fn(|| ReplicaId::new(1)))
    })
    .await;
    submit(&mut s.kv, put("k", b"v")).await;
    let request = pb::GetRequest {
        key: b"k".to_vec(),
        consistency: Some(pb::ReadConsistency {
            level: Some(pb::read_consistency::Level::Linearizable(
                pb::Linearizable {},
            )),
        }),
    };
    let got = s.kv.get(request).await.unwrap().into_inner();
    assert_eq!(got.state.unwrap().found.unwrap().value, b"v");

    let done = s.admin.snapshot(pb::SnapshotRequest {}).await.unwrap();
    assert!(done.into_inner().bytes > 0);
    assert_eq!(s.snapshots.objects.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_extend_to_a_backend_the_injected_stores_do_not_serve_is_invalid() {
    let mut s = start(config("injected"), |i| env_of(i, ReplicaIds::random())).await;
    let extend = pb::ExtendRequest {
        after: 1,
        new: Some(pb::LogletConfig {
            backend: Some(pb::loglet_config::Backend::Postgres(pb::PostgresLoglet {
                table: "elsewhere".to_owned(),
            })),
        }),
    };
    let status: Status = s.admin.extend(extend).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status}");
}

/// Adds snapshot attempts to the stored chain until its record has less than 10 bytes left. That
/// is too little for one more attempt or one more sealed loglet.
async fn fill_chain_record(meta: &Mem) {
    let stored = meta.get(chain_key()).await.value.unwrap().unwrap();
    let mut chain = StoredChain::from_stored(&stored).unwrap().chain().clone();
    // Long prefixes fill most of the record quickly, and empty ones fill what is left.
    for prefix in ["p".repeat(512), String::new()] {
        let at = SnapshotLocation {
            bucket: BucketName::try_from("old".to_owned()).unwrap(),
            prefix: KeyPrefix::try_from(prefix).unwrap(),
        };
        loop {
            let (next, _) = chain.with_attempt(at.clone()).unwrap();
            if encode_chain(&next).unwrap().len() > StoreValue::MAX_LEN {
                break;
            }
            chain = next;
        }
    }
    let value = StoreValue::try_from(encode_chain(&chain).unwrap()).unwrap();
    let version = stored.version().clone();
    let Timed { value: written, .. } = meta.put_if_version(chain_key(), value, version).await;
    assert!(matches!(written, Ok(PutIfVersionOutcome::Written(_))));
}

#[tokio::test]
async fn a_full_chain_record_refuses_an_extend_until_a_trim_makes_room() {
    let mut s = start(config("injected"), |i| {
        env_of(i, ReplicaIds::from_fn(|| ReplicaId::new(1)))
    })
    .await;
    submit(&mut s.kv, numbered(0)).await;
    fill_chain_record(&s.meta).await;
    let full = chain_of(&s.meta).await;
    let extend = pb::ExtendRequest {
        after: 1,
        new: Some(pb::LogletConfig {
            backend: Some(pb::loglet_config::Backend::Dynamo(pb::DynamoLoglet {
                table: "loglet".to_owned(),
            })),
        }),
    };
    let refused = s.admin.extend(extend.clone()).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
    let refused = s.admin.snapshot(pb::SnapshotRequest {}).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
    assert!(chain_of(&s.meta).await == full, "the chain changed");
    submit(&mut s.kv, numbered(1)).await;

    // The first trim starts the grace of the attempts, which must fit in the full record too.
    let early = s.admin.trim(pb::TrimRequest {}).await.unwrap().into_inner();
    assert!(early.deleted.is_empty(), "{early:?}");
    s.meta.clock.fetch_add(GRACE_MS, Ordering::SeqCst);
    s.admin.trim(pb::TrimRequest {}).await.unwrap();
    let extended = s.admin.extend(extend).await.unwrap().into_inner().result;
    assert!(
        matches!(extended, Some(pb::extend_response::Result::Extended(_))),
        "{extended:?}"
    );
    submit(&mut s.kv, numbered(2)).await;
}

#[tokio::test]
async fn the_snapshot_and_trim_grace_use_the_clock_of_the_store() {
    let mut s = start(config("injected"), |i| env_of(i, ReplicaIds::random())).await;
    submit(&mut s.kv, put("k", b"v")).await;
    s.admin.snapshot(pb::SnapshotRequest {}).await.unwrap();

    let chain = chain_of(&s.meta).await;
    assert!(!chain.garbage().is_empty());
    assert!(chain.garbage().iter().all(|g| g.since().get() == START_MS));

    s.meta.clock.fetch_add(GRACE_MS - 1, Ordering::SeqCst);
    let early = s.admin.trim(pb::TrimRequest {}).await.unwrap().into_inner();
    assert!(early.deleted.is_empty(), "{early:?}");
    assert!(!early.waiting.is_empty());

    s.meta.clock.fetch_add(1, Ordering::SeqCst);
    let due = s.admin.trim(pb::TrimRequest {}).await.unwrap().into_inner();
    assert!(!due.deleted.is_empty(), "{due:?}");
}

/// A store whose answers carry no time.
struct Untimed(Mem);

impl DynStore for Untimed {
    fn execute(&self, req: StoreRequest) -> BoxFuture<'_, Timed<StoreResponse>> {
        Box::pin(async move {
            let value = self.0.execute(req).await.value;
            Timed { value, at: None }
        })
    }

    fn delete_run(&self, from: StoreKey, to: StoreKey) -> BoxFuture<'_, Result<(), TrimError>> {
        DynStore::delete_run(&self.0, from, to)
    }
}

#[tokio::test]
async fn a_meta_store_that_gives_no_time_stops_the_start() {
    let (mut injected, ..) = injected();
    injected.meta = Arc::new(Untimed(Mem::default()));
    let (client, _kv) = in_process::pair();
    let (admin, _admin) = in_process::pair();
    let env = env_of(injected, ReplicaIds::random());
    let started = serve_with(env, Connections { client, admin }, config("injected")).await;
    let error = started.unwrap_err().to_string();
    assert!(error.contains("carry no time"), "{error}");
}

async fn snapshot(admin: &mut AdminClient<Channel>) -> pb::SnapshotResponse {
    let done = admin.snapshot(pb::SnapshotRequest {}).await;
    done.unwrap().into_inner()
}

#[tokio::test]
async fn a_snapshot_with_nothing_new_answers_the_published_one_and_changes_nothing() {
    let mut s = start(config("injected"), |i| env_of(i, ReplicaIds::random())).await;
    submit(&mut s.kv, numbered(1)).await;
    let first = snapshot(&mut s.admin).await;
    let chain = chain_of(&s.meta).await;

    for _ in 0..3 {
        assert_eq!(snapshot(&mut s.admin).await, first);
    }
    assert_eq!(chain_of(&s.meta).await, chain);
    assert_eq!(s.snapshots.objects.lock().unwrap().len(), 1);

    // One new commit is enough for the next snapshot to be a new one.
    submit(&mut s.kv, numbered(2)).await;
    let next = snapshot(&mut s.admin).await;
    assert!(next.covers > first.covers, "{next:?} after {first:?}");
    assert_eq!(s.snapshots.objects.lock().unwrap().len(), 2);
    s.running.stop().await;
}

/// Applies the first write that records a snapshot attempt, but says that its outcome is unknown.
struct UnclearAttempt {
    inner: Arc<Mem>,
    /// The id of that attempt; 0 before it.
    id: AtomicU64,
}

impl DynStore for UnclearAttempt {
    fn execute(&self, req: StoreRequest) -> BoxFuture<'_, Timed<StoreResponse>> {
        Box::pin(async move {
            let replaces = matches!(req, StoreRequest::PutIfVersion { .. });
            let answer = self.inner.execute(req).await;
            if !replaces || self.id.load(Ordering::SeqCst) != 0 {
                return answer;
            }
            let chain = chain_of(&self.inner).await;
            if chain.garbage().is_empty() {
                return answer;
            }
            self.id.store(chain.version().get(), Ordering::SeqCst);
            Timed {
                value: StoreResponse::PutIfVersion(Err(WriteError::Indeterminate)),
                at: None,
            }
        })
    }

    fn delete_run(&self, from: StoreKey, to: StoreKey) -> BoxFuture<'_, Result<(), TrimError>> {
        DynStore::delete_run(&*self.inner, from, to)
    }
}

/// Two servers that start a snapshot of the same chain write the same record. Neither may use the
/// id in it unless the store said that its own write was the one that counted.
#[tokio::test]
async fn a_snapshot_never_uses_the_id_of_an_attempt_that_may_be_of_another_server() {
    let (mut injected, inner, snapshots) = injected();
    let id = AtomicU64::new(0);
    let meta = Arc::new(UnclearAttempt { inner, id });
    injected.meta = Arc::clone(&meta) as Arc<dyn DynStore>;
    let (running, mut kv, mut admin) = server_on(&injected, config("injected")).await;
    submit(&mut kv, numbered(1)).await;
    let done = snapshot(&mut admin).await;

    let unclear = meta.id.load(Ordering::SeqCst);
    assert_ne!(unclear, 0, "no attempt was recorded");
    assert_ne!(done.snapshot_id, unclear);
    let objects = snapshots.objects.lock().unwrap().len();
    assert_eq!(objects, 1);
    running.stop().await;
}

/// Moves the log to another table, as an operator does. Returns the id of the loglet this seals.
async fn move_log(s: &mut Served) -> u64 {
    let after = chain_of(&s.meta).await.tail().loglet().get();
    let table = "elsewhere".to_owned();
    let dynamo = pb::loglet_config::Backend::Dynamo(pb::DynamoLoglet { table });
    let new = Some(pb::LogletConfig {
        backend: Some(dynamo),
    });
    let done = s.admin.extend(pb::ExtendRequest { after, new }).await;
    let result = done.unwrap().into_inner().result;
    let extended = matches!(result, Some(pb::extend_response::Result::Extended(_)));
    assert!(extended, "{result:?}");
    after
}

/// The commit is in the loglet that the extend sealed. The new tail is empty, which must not be
/// taken for a table with nothing new.
#[tokio::test]
async fn a_snapshot_after_an_extend_covers_the_commit_before_the_extend() {
    let mut s = start(config("injected"), |i| env_of(i, ReplicaIds::random())).await;
    submit(&mut s.kv, numbered(1)).await;
    let first = snapshot(&mut s.admin).await;
    submit(&mut s.kv, numbered(2)).await;
    move_log(&mut s).await;

    let next = snapshot(&mut s.admin).await;
    assert!(next.covers > first.covers, "{next:?} after {first:?}");
    assert_ne!(next.snapshot_id, first.snapshot_id);
    assert_eq!(s.snapshots.objects.lock().unwrap().len(), 2);
    s.running.stop().await;
}

/// Only a new snapshot lets `Trim` delete the loglet that the extend sealed. While nothing is
/// committed there is no new snapshot, and the caller must be told.
#[tokio::test]
async fn a_snapshot_after_an_extend_of_a_quiet_table_is_refused_until_the_next_commit() {
    let mut s = start(config("injected"), |i| env_of(i, ReplicaIds::random())).await;
    submit(&mut s.kv, numbered(1)).await;
    snapshot(&mut s.admin).await;
    let moved = move_log(&mut s).await;

    let refused = s.admin.snapshot(pb::SnapshotRequest {}).await.unwrap_err();
    assert_eq!(refused.code(), Code::Aborted, "{refused}");

    submit(&mut s.kv, numbered(2)).await;
    snapshot(&mut s.admin).await;
    let trim = s.admin.trim(pb::TrimRequest {}).await.unwrap().into_inner();
    let old = pb::GarbageItem {
        item: Some(pb::garbage_item::Item::Loglet(moved)),
    };
    let waits = trim.waiting.iter().any(|w| w.item.as_ref() == Some(&old));
    assert!(waits, "loglet {moved} is not waiting: {trim:?}");
    s.running.stop().await;
}

/// A server configured by `config` on the stores of `injected`, which other servers may share.
async fn server_on(
    injected: &Injected,
    config: Config,
) -> (Running, KvClient<Channel>, AdminClient<Channel>) {
    let (client, kv_channel) = in_process::pair();
    let (admin, admin_channel) = in_process::pair();
    let env = env_of(injected.clone(), ReplicaIds::random());
    let running = serve_with(env, Connections { client, admin }, config)
        .await
        .unwrap();
    let kv = KvClient::new(kv_channel);
    (running, kv, AdminClient::new(admin_channel))
}

async fn has_key(kv: &mut KvClient<Channel>, key: &str, level: Level) -> bool {
    let request = pb::GetRequest {
        key: key.as_bytes().to_vec(),
        consistency: Some(pb::ReadConsistency { level: Some(level) }),
    };
    let got = kv.get(request).await.unwrap().into_inner();
    got.state.unwrap().found.is_some()
}

/// Server B looks for the entries of other servers once when it starts, and then every 3 s. The
/// paused clock moves only when every task waits, so B's first look ends before B answers the read
/// of `k1`, and its second comes only once its snapshot waits for it. So when B is asked for a
/// snapshot, its own state ends exactly where the published snapshot does, although server A has
/// committed one more transaction.
#[tokio::test(start_paused = true)]
async fn a_server_that_is_behind_snapshots_what_another_server_committed() {
    let (injected, meta, _snapshots) = injected();
    let (a, mut a_kv, mut a_admin) = server_on(&injected, config("injected")).await;
    submit(&mut a_kv, numbered(1)).await;
    let first = snapshot(&mut a_admin).await;

    let mut slow = config("injected");
    slow.tick = Duration::from_secs(3);
    let (b, mut b_kv, mut b_admin) = server_on(&injected, slow).await;
    let linearizable = Level::Linearizable(pb::Linearizable {});
    assert!(has_key(&mut b_kv, "k1", linearizable).await);
    submit(&mut a_kv, numbered(2)).await;
    let behind = !has_key(&mut b_kv, "k2", Level::Stale(pb::Stale {})).await;
    assert!(behind, "server B already applied the new entry");

    let second = snapshot(&mut b_admin).await;
    assert!(second.covers > first.covers, "{second:?} after {first:?}");
    let chain = chain_of(&meta).await;
    let published = chain.snapshot().unwrap();
    assert_eq!(published.id().get(), second.snapshot_id);
    assert_eq!(published.covers().get(), second.covers);
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn replica_ids_come_from_the_injected_source() {
    let drawn = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&drawn);
    let ids = ReplicaIds::from_fn(move || {
        ReplicaId::new(u128::from(counter.fetch_add(1, Ordering::SeqCst)) + 100)
    });
    let _ = start(config("injected"), |i| env_of(i, ids.clone())).await;
    assert!(drawn.load(Ordering::SeqCst) >= 1, "the server drew no id");

    let (injected, meta, _) = injected();
    let factory = StoreFactory {
        client: BackendClient::Injected(injected.clone()),
        virtual_table: VirtualTableId::try_from("injected".to_owned()).unwrap(),
    };
    let stores = Stores {
        meta: Arc::new(AnyStore::Injected(meta as Arc<dyn DynStore>)),
        loglets: BTreeMap::new(),
        factory,
    };
    let before = drawn.load(Ordering::SeqCst);
    let (driver, _handle) = Driver::new(ids.next(), stores, Duration::from_secs(1));
    let driver = driver.with_ids(ids.clone()).with_state(KvState::default());
    drop(driver);
    assert_eq!(drawn.load(Ordering::SeqCst), before + 2);
    assert_eq!(ids.next(), ReplicaId::new(u128::from(before + 2) + 100));
}

/// Checks that each refused submit applied nothing, then sends it again and sees it commit.
async fn send_again(kv: &mut KvClient<Channel>, refused: &[usize]) {
    for &n in refused {
        let get = pb::GetRequest {
            key: format!("k{n}").into_bytes(),
            consistency: Some(pb::ReadConsistency {
                level: Some(pb::read_consistency::Level::Linearizable(
                    pb::Linearizable {},
                )),
            }),
        };
        let got = kv.get(get).await.unwrap().into_inner();
        let found = got.state.unwrap().found;
        assert_eq!(found, None, "refused submit {n} was applied");
        let outcome = kv.submit(numbered(n)).await.unwrap().into_inner().outcome;
        assert!(matches!(outcome, Some(Outcome::Committed(_))));
    }
}

#[tokio::test]
async fn submits_over_the_connection_limit_are_refused_at_once_and_commit_when_sent_again() {
    let mut g = gated(1, config("injected")).await;
    let refused = overload(&g, MAX_REQUESTS_PER_CONNECTION + 44, 44).await;
    send_again(&mut g.kvs[0], &refused).await;
    g.running.stop().await;
}

#[tokio::test]
async fn submits_over_the_server_limit_are_refused_at_once_and_commit_when_sent_again() {
    const CONNECTIONS: usize = 5;
    let sent = CONNECTIONS * MAX_REQUESTS_PER_CONNECTION;
    let mut g = gated(CONNECTIONS, config("injected")).await;
    let refused = overload(
        &g,
        MAX_REQUESTS_PER_CONNECTION,
        sent - MAX_REQUESTS_IN_PROGRESS,
    )
    .await;
    send_again(&mut g.kvs[0], &refused).await;
    g.running.stop().await;
}
