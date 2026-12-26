//! A whole server on stores the test supplies: in-memory stores injected through `serve_with`,
//! real gRPC over in-process connections, and a wall clock and replica ids the test controls.
//! Needs no backend.
mod common;

use common::mem::{
    GRACE_MS, Mem, config, env_of, gated, injected, numbered, overload, put, start, submit,
};
use pulicat_core::{
    BucketName, CasStore, Chain, KeyPrefix, KvState, PutIfVersionOutcome, ReplicaId,
    SnapshotLocation, StoreValue, StoredChain, VirtualTableId, WallTime, chain_key, encode_chain,
};
use pulicat_server::MAX_REQUESTS_IN_PROGRESS;
use pulicat_server::driver::Driver;
use pulicat_server::env::{DynStore, ReplicaIds, WallClock};
use pulicat_server::pb;
use pulicat_server::pb::kv_client::KvClient;
use pulicat_server::pb::submit_response::Outcome;
use pulicat_server::run::MAX_REQUESTS_PER_CONNECTION;
use pulicat_server::stores::{AnyStore, BackendClient, StoreFactory, Stores};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tonic::transport::Channel;
use tonic::{Code, Status};

async fn chain_of(meta: &Mem) -> Chain {
    let stored = meta.get(chain_key()).await.unwrap().unwrap();
    StoredChain::from_stored(&stored).unwrap().chain().clone()
}

#[tokio::test]
async fn an_injected_server_serves_puts_gets_and_snapshots() {
    let mut s = start(config("injected"), |i| {
        env_of(
            i,
            WallClock::from_fn(|| 1_000_000),
            ReplicaIds::from_fn(|| ReplicaId::new(1)),
        )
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
    let mut s = start(config("injected"), |i| {
        env_of(i, WallClock::system(), ReplicaIds::random())
    })
    .await;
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
    let stored = meta.get(chain_key()).await.unwrap().unwrap();
    let mut chain = StoredChain::from_stored(&stored).unwrap().chain().clone();
    // Long prefixes fill most of the record quickly, and empty ones fill what is left.
    for prefix in ["p".repeat(512), String::new()] {
        let at = SnapshotLocation {
            bucket: BucketName::try_from("old".to_owned()).unwrap(),
            prefix: KeyPrefix::try_from(prefix).unwrap(),
        };
        loop {
            let (next, _) = chain.with_attempt(WallTime::new(0), at.clone()).unwrap();
            if encode_chain(&next).unwrap().len() > StoreValue::MAX_LEN {
                break;
            }
            chain = next;
        }
    }
    let value = StoreValue::try_from(encode_chain(&chain).unwrap()).unwrap();
    let version = stored.version().clone();
    let written = meta.put_if_version(chain_key(), value, version).await;
    assert!(matches!(written, Ok(PutIfVersionOutcome::Written(_))));
}

#[tokio::test]
async fn a_full_chain_record_refuses_an_extend_until_a_trim_makes_room() {
    let mut s = start(config("injected"), |i| {
        env_of(
            i,
            WallClock::from_fn(|| 1_000_000),
            ReplicaIds::from_fn(|| ReplicaId::new(1)),
        )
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

    s.admin.trim(pb::TrimRequest {}).await.unwrap();
    let extended = s.admin.extend(extend).await.unwrap().into_inner().result;
    assert!(
        matches!(extended, Some(pb::extend_response::Result::Extended(_))),
        "{extended:?}"
    );
    submit(&mut s.kv, numbered(2)).await;
}

#[tokio::test]
async fn the_snapshot_and_trim_grace_use_the_injected_clock() {
    let now = Arc::new(AtomicU64::new(1_000_000));
    let clock = Arc::clone(&now);
    let mut s = start(config("injected"), |i| {
        let wall = WallClock::from_fn(move || clock.load(Ordering::SeqCst));
        env_of(i, wall, ReplicaIds::random())
    })
    .await;
    submit(&mut s.kv, put("k", b"v")).await;
    s.admin.snapshot(pb::SnapshotRequest {}).await.unwrap();

    let chain = chain_of(&s.meta).await;
    assert!(!chain.garbage().is_empty());
    assert!(chain.garbage().iter().all(|g| g.since().get() == 1_000_000));

    now.store(1_000_000 + GRACE_MS - 1, Ordering::SeqCst);
    let early = s.admin.trim(pb::TrimRequest {}).await.unwrap().into_inner();
    assert!(early.deleted.is_empty(), "{early:?}");
    assert!(!early.waiting.is_empty());

    now.store(1_000_000 + GRACE_MS, Ordering::SeqCst);
    let due = s.admin.trim(pb::TrimRequest {}).await.unwrap().into_inner();
    assert!(!due.deleted.is_empty(), "{due:?}");
}

#[tokio::test]
async fn replica_ids_come_from_the_injected_source() {
    let drawn = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&drawn);
    let ids = ReplicaIds::from_fn(move || {
        ReplicaId::new(u128::from(counter.fetch_add(1, Ordering::SeqCst)) + 100)
    });
    let _ = start(config("injected"), |i| {
        env_of(i, WallClock::system(), ids.clone())
    })
    .await;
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
