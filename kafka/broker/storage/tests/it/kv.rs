use crate::common::{Fake, Step, counting, start};
use mds_kafka_broker_storage::kv::{
    AbortKind, Answered, Cond, Consistency, Kv, StoreError, Submitted, append, check, delete, put,
};
use pulicat_proto::v1::abort_reason::Reason;
use pulicat_proto::v1::condition::Kind;
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_proto::v1::kv_server::KvServer;
use pulicat_proto::v1::{self as pb, Version};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;
use tonic::transport::{Channel, Endpoint, Server};

const RETRY_FOR: Duration = Duration::from_secs(3);

fn one_put() -> Vec<pb::Op> {
    vec![put(b"k".to_vec(), b"v".to_vec(), Cond::Unconditional)]
}

#[track_caller]
fn unknown(outcome: &Result<Submitted, StoreError>) {
    let Err(StoreError::OutcomeUnknown) = outcome else {
        panic!("expected OutcomeUnknown, got {outcome:?}");
    };
}

#[track_caller]
fn unavailable<T: std::fmt::Debug>(read: &Result<T, StoreError>) {
    let Err(StoreError::Unavailable(_)) = read else {
        panic!("expected Unavailable, got {read:?}");
    };
}

#[tokio::test(start_paused = true)]
async fn a_retry_reuses_the_txn_id() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script([
        Step::Fail(Code::Unavailable),
        Step::Fail(Code::DeadlineExceeded),
    ]);
    let outcome = kv.submit(one_put()).await.unwrap();
    let Submitted::Committed { .. } = outcome else {
        panic!("expected a commit, got {outcome:?}");
    };
    let ids = fake.txn_ids();
    assert_eq!(ids.len(), 3, "attempts");
    assert_eq!(ids[0].len(), 16, "txn id length");
    assert!(ids.iter().all(|id| *id == ids[0]), "ids differ: {ids:?}");
    assert_eq!(fake.value(b"k").as_deref(), Some(&b"v"[..]));
}

#[tokio::test(start_paused = true)]
async fn a_different_submit_uses_another_txn_id() {
    let (fake, kv) = start(RETRY_FOR);
    kv.submit(one_put()).await.unwrap();
    kv.submit(one_put()).await.unwrap();
    let ids = fake.txn_ids();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
}

#[tokio::test(start_paused = true)]
async fn abort_reasons_map_to_a_kind_and_the_failed_op() {
    let (fake, kv) = start(RETRY_FOR);
    let cases = [
        (Reason::KeyExists(pb::KeyExists {}), AbortKind::KeyExists),
        (Reason::KeyMissing(pb::KeyMissing {}), AbortKind::KeyMissing),
        (
            Reason::VersionMismatch(pb::VersionMismatch { actual: None }),
            AbortKind::VersionMismatch,
        ),
        (Reason::NotACounter(pb::NotACounter {}), AbortKind::Counter),
        (
            Reason::CounterOverflow(pb::CounterOverflow {}),
            AbortKind::Counter,
        ),
    ];
    for (reason, kind) in cases {
        fake.abort_next(2, reason);
        let outcome = kv.submit(one_put()).await.unwrap();
        assert_eq!(
            outcome,
            Submitted::Aborted { failed_op: 2, kind },
            "for {reason:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_condition_that_fails_is_an_abort_not_an_error() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"k", b"old");
    let ops = vec![
        put(b"a".to_vec(), vec![], Cond::Absent),
        put(b"k".to_vec(), b"new".to_vec(), Cond::Absent),
    ];
    let outcome = kv.submit(ops).await.unwrap();
    assert_eq!(
        outcome,
        Submitted::Aborted {
            failed_op: 1,
            kind: AbortKind::KeyExists
        }
    );
}

#[tokio::test(start_paused = true)]
async fn pages_are_joined() {
    let (fake, kv) = start(RETRY_FOR);
    for n in 0..2_500 {
        fake.put(format!("p/{n:05}").as_bytes(), b"x");
    }
    fake.put(b"q/other", b"x");
    fake.put(b"a/other", b"x");
    let entries = kv.scan_all(b"p/", Consistency::Linearizable).await.unwrap();
    assert_eq!(entries.len(), 2_500);
    let keys: Vec<&Vec<u8>> = entries.iter().map(|e| &e.key).collect();
    assert!(
        keys.windows(2).all(|pair| pair[0] < pair[1]),
        "keys are not in order"
    );
    assert_eq!(keys[0], b"p/00000");
    assert_eq!(keys[2_499], b"p/02499");
    assert_eq!(fake.scans(), 3, "pages read");
}

#[tokio::test(start_paused = true)]
async fn get_and_transact_get_return_entries_in_the_order_asked() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"a", b"1");
    fake.put(b"c", b"3");
    let got = kv.get(b"a", Consistency::Stale).await.unwrap().unwrap();
    assert_eq!(
        (got.key.as_slice(), got.value.as_slice()),
        (&b"a"[..], &b"1"[..])
    );
    assert!(
        kv.get(b"zz", Consistency::Linearizable)
            .await
            .unwrap()
            .is_none()
    );
    let keys = vec![b"c".to_vec(), b"b".to_vec(), b"a".to_vec()];
    let all = kv
        .transact_get(&keys, Consistency::Linearizable)
        .await
        .unwrap();
    let values: Vec<Option<&[u8]>> = all
        .iter()
        .map(|e| e.as_ref().map(|e| e.value.as_slice()))
        .collect();
    assert_eq!(values, [Some(&b"3"[..]), None, Some(&b"1"[..])]);
}

#[tokio::test(start_paused = true)]
async fn the_outcome_is_unknown_after_the_deadline() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script((0..1_000).map(|_| Step::Fail(Code::Unavailable)));
    let started = Instant::now();
    unknown(&kv.submit(one_put()).await);
    assert!(
        started.elapsed() >= RETRY_FOR,
        "gave up after {:?}",
        started.elapsed()
    );
    assert!(
        started.elapsed() < RETRY_FOR * 2,
        "kept trying for {:?}",
        started.elapsed()
    );
    let ids = fake.txn_ids();
    assert!(ids.len() > 2, "attempts: {}", ids.len());
    assert!(ids.iter().all(|id| *id == ids[0]));
}

#[tokio::test(start_paused = true)]
async fn a_hung_attempt_does_not_block_for_ever() {
    let (fake, kv) = start(Duration::from_secs(1));
    fake.script((0..100).map(|_| Step::Hang));
    let started = Instant::now();
    unknown(&kv.submit(one_put()).await);
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "waited {:?}",
        started.elapsed()
    );
    unavailable(&kv.get(b"k", Consistency::Linearizable).await);
}

#[tokio::test(start_paused = true)]
async fn a_refusal_is_not_retried() {
    let (fake, kv) = start(RETRY_FOR);
    for code in [Code::InvalidArgument, Code::Internal] {
        fake.script([Step::Fail(code)]);
        let outcome = kv.submit(one_put()).await;
        let Err(StoreError::Rejected(status)) = outcome else {
            panic!("expected Rejected for {code:?}, got {outcome:?}");
        };
        assert_eq!(status.code(), code);
    }
    assert_eq!(fake.txn_ids().len(), 2, "each refused submit is sent once");
}

#[tokio::test(start_paused = true)]
async fn a_submit_cut_off_by_a_graceful_stop_is_sent_again_with_the_same_txn_id() {
    let fake = Fake::default();
    let kv = Kv::new(
        KvClient::new(fake.going_away()),
        counting(),
        fake.wall(),
        RETRY_FOR,
    );
    let outcome = kv.submit(one_put()).await.unwrap();
    let Submitted::Committed { version, .. } = outcome else {
        panic!("expected a commit, got {outcome:?}");
    };
    assert_eq!(fake.version(b"k"), Some(version), "applied once");
    let ids = fake.txn_ids();
    assert_eq!(ids.len(), 2, "the call cut off and the one sent again");
    assert_eq!(ids[0], ids[1]);
}

#[tokio::test(start_paused = true)]
async fn a_read_cut_off_by_a_graceful_stop_is_sent_again() {
    let fake = Fake::default();
    fake.put(b"k", b"v");
    let kv = Kv::new(
        KvClient::new(fake.going_away()),
        counting(),
        fake.wall(),
        RETRY_FOR,
    );
    let found = kv.get(b"k", Consistency::Linearizable).await.unwrap();
    assert_eq!(found.map(|e| e.value), Some(b"v".to_vec()));
}

#[tokio::test(start_paused = true)]
async fn a_goaway_is_internal_with_a_cause_and_an_internal_answer_has_none() {
    let fake = Fake::default();
    let cut = KvClient::new(fake.going_away())
        .get(linearizable_get())
        .await
        .unwrap_err();
    assert_eq!(cut.code(), Code::Internal, "{cut:?}");
    assert!(std::error::Error::source(&cut).is_some(), "{cut:?}");
    fake.script([Step::Fail(Code::Internal)]);
    let refused = KvClient::new(fake.channel())
        .get(linearizable_get())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Internal, "{refused:?}");
    assert!(std::error::Error::source(&refused).is_none(), "{refused:?}");
}

#[tokio::test(start_paused = true)]
async fn a_busy_store_is_asked_again_with_the_same_txn_id() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script([
        Step::Fail(Code::ResourceExhausted),
        Step::Fail(Code::ResourceExhausted),
    ]);
    let outcome = kv.submit(one_put()).await.unwrap();
    let Submitted::Committed { .. } = outcome else {
        panic!("expected a commit, got {outcome:?}");
    };
    let ids = fake.txn_ids();
    assert_eq!(ids.len(), 3, "attempts");
    assert!(ids.iter().all(|id| *id == ids[0]), "ids differ: {ids:?}");
    fake.script([Step::Fail(Code::ResourceExhausted)]);
    let read = kv.get(b"k", Consistency::Linearizable).await.unwrap();
    assert_eq!(read.map(|e| e.value), Some(b"v".to_vec()));
}

fn put_if_absent() -> Vec<pb::Op> {
    vec![put(b"k".to_vec(), b"v".to_vec(), Cond::Absent)]
}

#[tokio::test(start_paused = true)]
async fn an_abort_of_a_resend_after_an_attempt_that_may_have_been_applied_is_unknown() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script([Step::Forget]);
    unknown(&kv.submit(put_if_absent()).await);
    assert_eq!(fake.value(b"k").as_deref(), Some(&b"v"[..]), "applied once");
    let ids = fake.txn_ids();
    assert_eq!((ids.len(), &ids[0]), (2, &ids[1]), "one Submit, sent twice");

    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"k", b"other");
    fake.script([Step::Fail(Code::Unavailable)]);
    unknown(&kv.submit(put_if_absent()).await);
}

#[tokio::test(start_paused = true)]
async fn a_resend_the_store_remembers_still_commits() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script([Step::Lose]);
    let outcome = kv.submit(put_if_absent()).await.unwrap();
    let Submitted::Committed { .. } = outcome else {
        panic!("expected a commit, got {outcome:?}");
    };
    assert_eq!(fake.txn_ids().len(), 2, "attempts");
}

#[tokio::test(start_paused = true)]
async fn an_abort_after_only_refusals_of_a_busy_store_or_at_once_is_an_abort() {
    let key_exists = Submitted::Aborted {
        failed_op: 0,
        kind: AbortKind::KeyExists,
    };
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"k", b"other");
    assert_eq!(kv.submit(put_if_absent()).await.unwrap(), key_exists);
    fake.script([
        Step::Fail(Code::ResourceExhausted),
        Step::Fail(Code::ResourceExhausted),
    ]);
    assert_eq!(kv.submit(put_if_absent()).await.unwrap(), key_exists);
    assert_eq!(fake.txn_ids().len(), 4, "attempts");
}

#[tokio::test(start_paused = true)]
async fn an_answered_submit_is_not_a_resend() {
    let (fake, kv) = start(RETRY_FOR);
    let answered = kv.submit_until_answered(one_put()).await.unwrap();
    let Answered {
        outcome: Submitted::Committed { .. },
        resent: false,
    } = answered
    else {
        panic!("expected a first commit, got {answered:?}");
    };
    assert_eq!(fake.value(b"k").as_deref(), Some(&b"v"[..]));

    fake.put(b"k", b"other");
    let answered = kv.submit_until_answered(put_if_absent()).await.unwrap();
    let aborted = Submitted::Aborted {
        failed_op: 0,
        kind: AbortKind::KeyExists,
    };
    assert_eq!((answered.outcome, answered.resent), (aborted, false));
}

#[tokio::test(start_paused = true)]
async fn a_submit_goes_on_past_the_retry_deadline() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script((0..40).map(|_| Step::Fail(Code::Unavailable)));
    let started = Instant::now();
    let answered = kv.submit_until_answered(put_if_absent()).await.unwrap();
    assert!(started.elapsed() > RETRY_FOR, "{:?}", started.elapsed());
    assert!(matches!(answered.outcome, Submitted::Committed { .. }));
    let ids = fake.txn_ids();
    assert_eq!(ids.len(), 41, "attempts");
    assert!(ids.iter().all(|id| *id == ids[0]));
    assert_eq!(fake.value(b"k").as_deref(), Some(&b"v"[..]), "applied once");
}

#[tokio::test(start_paused = true)]
async fn a_lost_answer_is_a_commit_found_on_the_resend() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script([Step::Lose]);
    let answered = kv.submit_until_answered(put_if_absent()).await.unwrap();
    assert!(matches!(answered.outcome, Submitted::Committed { .. }));
    assert!(answered.resent);
    assert_eq!(fake.txn_ids().len(), 2, "attempts");
}

#[tokio::test(start_paused = true)]
async fn an_abort_of_a_resend_is_returned_as_it_is() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script([Step::Forget]);
    let answered = kv.submit_until_answered(put_if_absent()).await.unwrap();
    let aborted = Submitted::Aborted {
        failed_op: 0,
        kind: AbortKind::KeyExists,
    };
    assert_eq!((answered.outcome, answered.resent), (aborted, true));
    assert_eq!(fake.value(b"k").as_deref(), Some(&b"v"[..]), "applied once");
}

#[tokio::test(start_paused = true)]
async fn a_request_the_store_refuses_ends_a_submit_until_answered() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script([Step::Fail(Code::InvalidArgument)]);
    let outcome = kv.submit_until_answered(one_put()).await;
    let Err(StoreError::Rejected(status)) = outcome else {
        panic!("expected Rejected, got {outcome:?}");
    };
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(fake.txn_ids().len(), 1, "attempts");
}

#[tokio::test(start_paused = true)]
async fn a_store_busy_until_the_deadline_is_unavailable() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script((0..1_000).map(|_| Step::Fail(Code::ResourceExhausted)));
    unknown(&kv.submit(one_put()).await);
    unavailable(&kv.get(b"k", Consistency::Stale).await);
    assert!(
        fake.txn_ids().len() > 2,
        "attempts: {}",
        fake.txn_ids().len()
    );
}

#[tokio::test(start_paused = true)]
async fn reads_end_as_unavailable() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script((0..1_000).map(|_| Step::Fail(Code::Unavailable)));
    let keys = vec![b"a".to_vec()];
    unavailable(&kv.get(b"a", Consistency::Stale).await);
    unavailable(&kv.transact_get(&keys, Consistency::Stale).await);
    unavailable(&kv.scan_all(b"a/", Consistency::Stale).await);
}

#[tokio::test(start_paused = true)]
async fn a_read_is_retried_until_it_answers() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"a", b"1");
    fake.script([
        Step::Fail(Code::Unavailable),
        Step::Fail(Code::DeadlineExceeded),
    ]);
    assert!(
        kv.get(b"a", Consistency::Linearizable)
            .await
            .unwrap()
            .is_some()
    );
}

#[test]
fn the_builders_make_the_ops_of_the_wire() {
    let version = Version { pos: 7, idx: 1 };
    let condition = |kind| Some(pb::Condition { kind: Some(kind) });
    let cases = [
        (Cond::Unconditional, None),
        (Cond::Absent, condition(Kind::NotExists(pb::NotExists {}))),
        (Cond::Exists, condition(Kind::Exists(pb::Exists {}))),
        (Cond::Version(version), condition(Kind::VersionEq(version))),
    ];
    for (cond, expected) in cases {
        let put_op = pb::Op {
            op: Some(pb::op::Op::Put(pb::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                cond: expected,
            })),
        };
        assert_eq!(put(b"k".to_vec(), b"v".to_vec(), cond), put_op);
        let delete_op = pb::Op {
            op: Some(pb::op::Op::Delete(pb::Delete {
                key: b"k".to_vec(),
                cond: expected,
            })),
        };
        assert_eq!(delete(b"k".to_vec(), cond), delete_op);
        let check_op = pb::Op {
            op: Some(pb::op::Op::Check(pb::Check {
                key: b"k".to_vec(),
                cond: expected,
            })),
        };
        assert_eq!(check(b"k".to_vec(), cond), check_op);
    }
}

/// The fake served by tonic over loopback TCP. It keeps a second handle on every socket it
/// accepts, so that a test can close the connections under a call.
struct OverTcp {
    addr: SocketAddr,
    sockets: Arc<Mutex<Vec<std::net::TcpStream>>>,
}

impl OverTcp {
    async fn serve(fake: &Fake) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sockets: Arc<Mutex<Vec<std::net::TcpStream>>> = Arc::default();
        let (feed, accepted) = mpsc::channel(8);
        let kept = Arc::clone(&sockets);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let stream = stream.into_std().unwrap();
                kept.lock().unwrap().push(stream.try_clone().unwrap());
                let stream = tokio::net::TcpStream::from_std(stream).unwrap();
                if feed.send(Ok::<_, std::io::Error>(stream)).await.is_err() {
                    return;
                }
            }
        });
        let server = Server::builder()
            .add_service(KvServer::new(fake.clone()))
            .serve_with_incoming(ReceiverStream::new(accepted));
        tokio::spawn(server);
        Self { addr, sockets }
    }

    fn client(&self) -> KvClient<Channel> {
        client_of(self.addr)
    }

    fn kv(&self, fake: &Fake) -> Kv {
        Kv::new(self.client(), counting(), fake.wall(), RETRY_FOR)
    }

    /// Closes both directions of every connection, as when the peer's host goes away.
    fn break_connections(&self) {
        for socket in self.sockets.lock().unwrap().drain(..) {
            let _ = socket.shutdown(std::net::Shutdown::Both);
        }
    }
}

fn client_of(addr: SocketAddr) -> KvClient<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    KvClient::new(endpoint.connect_lazy())
}

fn linearizable_get() -> pb::GetRequest {
    pb::GetRequest {
        key: b"k".to_vec(),
        consistency: Some(Consistency::Linearizable.into()),
    }
}

/// How a raw call waiting on the server ends once the server process goes: its runtime is
/// dropped, so its tasks go and the kernel closes its sockets.
async fn when_the_process_goes(fake: &Fake) -> Code {
    let (bound, addr) = oneshot::channel();
    let (end, ended) = std::sync::mpsc::channel::<()>();
    let shared = fake.clone();
    let process = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            bound.send(listener.local_addr().unwrap()).unwrap();
            let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
            let server = Server::builder().add_service(KvServer::new(shared));
            tokio::spawn(server.serve_with_incoming(incoming));
            let _ = tokio::task::spawn_blocking(move || ended.recv()).await;
        });
    });
    let mut client = client_of(addr.await.unwrap());
    let request = pb::SubmitRequest {
        txn_id: vec![9; 16],
        ops: one_put(),
    };
    let call = tokio::spawn(async move { client.submit(request).await });
    sleep(Duration::from_millis(200)).await;
    end.send(()).unwrap();
    process.join().unwrap();
    let ended = timeout(Duration::from_secs(2), call)
        .await
        .unwrap()
        .unwrap();
    ended.expect_err("no answer can come").code()
}

#[tokio::test]
async fn a_broken_connection_answers_unknown_and_a_refused_one_unavailable() {
    let fake = Fake::default();
    fake.script([Step::Hang]);
    let served = OverTcp::serve(&fake).await;
    let mut client = served.client();
    let call = tokio::spawn(async move { client.get(linearizable_get()).await });
    sleep(Duration::from_millis(200)).await;
    served.break_connections();
    let closed = timeout(Duration::from_secs(2), call)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(closed.map(drop).map_err(|s| s.code()), Err(Code::Unknown));
    fake.script([Step::Stall]);
    assert_eq!(when_the_process_goes(&fake).await, Code::Unknown);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = client_of(listener.local_addr().unwrap());
    drop(listener);
    let refused = client.get(linearizable_get()).await;
    assert_eq!(
        refused.map(drop).map_err(|s| s.code()),
        Err(Code::Unavailable)
    );
}

#[tokio::test]
async fn a_submit_applied_before_its_connection_breaks_commits_once() {
    let fake = Fake::default();
    fake.script([Step::Stall]);
    let served = OverTcp::serve(&fake).await;
    let kv = served.kv(&fake);
    let submit = tokio::spawn(async move { kv.submit(one_put()).await });
    sleep(Duration::from_millis(200)).await;
    served.break_connections();
    let outcome = timeout(Duration::from_secs(5), submit)
        .await
        .unwrap()
        .unwrap();
    let Ok(Submitted::Committed { version, .. }) = outcome else {
        panic!("expected a commit, got {outcome:?}");
    };
    assert_eq!(fake.version(b"k"), Some(version), "applied once");
    let ids = fake.txn_ids();
    assert!(
        ids.len() >= 2 && ids.iter().all(|id| *id == ids[0]),
        "{ids:?}"
    );
}

#[tokio::test]
async fn a_read_whose_connection_breaks_is_sent_again() {
    let fake = Fake::default();
    fake.put(b"k", b"v");
    fake.script([Step::Hang]);
    let served = OverTcp::serve(&fake).await;
    let kv = served.kv(&fake);
    let read = tokio::spawn(async move { kv.get(b"k", Consistency::Linearizable).await });
    sleep(Duration::from_millis(200)).await;
    served.break_connections();
    let read = timeout(Duration::from_secs(5), read)
        .await
        .unwrap()
        .unwrap();
    let found = read.expect("the read is answered once sent again");
    assert_eq!(found.map(|e| e.value), Some(b"v".to_vec()));
}

#[test]
fn an_append_is_the_op_of_the_wire_and_adds_one() {
    let version = Version { pos: 7, idx: 1 };
    let op = append(
        b"i".to_vec(),
        b"record".to_vec(),
        vec![(b"d/1/0/l".to_vec(), 3), (b"d/2/5/l".to_vec(), 40)],
        vec![
            (b"d/1/0/p/9".to_vec(), b"a".to_vec(), Cond::Absent),
            (b"d/2/5/p/9".to_vec(), b"b".to_vec(), Cond::Version(version)),
        ],
    );
    let condition = |kind| Some(pb::Condition { kind: Some(kind) });
    let expected = pb::Op {
        op: Some(pb::op::Op::Append(pb::Append {
            key: b"i".to_vec(),
            value: b"record".to_vec(),
            n: 1,
            also: vec![
                pb::AlsoCounter {
                    key: b"d/1/0/l".to_vec(),
                    n: 3,
                },
                pb::AlsoCounter {
                    key: b"d/2/5/l".to_vec(),
                    n: 40,
                },
            ],
            put_if: vec![
                pb::PutIf {
                    key: b"d/1/0/p/9".to_vec(),
                    cond: condition(Kind::NotExists(pb::NotExists {})),
                    value: b"a".to_vec(),
                },
                pb::PutIf {
                    key: b"d/2/5/p/9".to_vec(),
                    cond: condition(Kind::VersionEq(version)),
                    value: b"b".to_vec(),
                },
            ],
        })),
    };
    assert_eq!(op, expected);
}

#[tokio::test(start_paused = true)]
async fn a_commit_answers_the_new_counters_of_its_appends_in_op_order() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"i", b"00000000000000000041");
    fake.put(b"h/b", b"00000000000000000100");
    let ops = vec![
        put(b"w/1/1".to_vec(), vec![], Cond::Absent),
        append(
            b"i".to_vec(),
            b"one".to_vec(),
            vec![(b"h/a".to_vec(), 3), (b"h/b".to_vec(), 5)],
            vec![(b"p".to_vec(), b"state".to_vec(), Cond::Absent)],
        ),
        append(b"j".to_vec(), b"two".to_vec(), vec![], vec![]),
    ];
    let outcome = kv.submit(ops).await.unwrap();
    let Submitted::Committed { version, counters } = outcome else {
        panic!("expected a commit, got {outcome:?}");
    };
    assert_eq!(counters, [42, 3, 105, 1]);
    for (key, value) in [
        (&b"i"[..], &b"00000000000000000042"[..]),
        (b"i/00000000000000000042", b"one"),
        (b"h/a", b"00000000000000000003"),
        (b"h/b", b"00000000000000000105"),
        (b"p", b"state"),
        (b"j/00000000000000000001", b"two"),
    ] {
        let key_text = String::from_utf8_lossy(key);
        assert_eq!(fake.value(key).as_deref(), Some(value), "{key_text}");
        assert_eq!(fake.version(key), Some(version), "{key_text}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_append_whose_condition_fails_writes_nothing() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"p", b"other");
    let ops = vec![
        put(b"w/1/1".to_vec(), vec![], Cond::Absent),
        append(
            b"i".to_vec(),
            b"one".to_vec(),
            vec![(b"h/a".to_vec(), 3)],
            vec![(b"p".to_vec(), b"state".to_vec(), Cond::Absent)],
        ),
    ];
    let outcome = kv.submit(ops).await.unwrap();
    let key_exists = Submitted::Aborted {
        failed_op: 1,
        kind: AbortKind::KeyExists,
    };
    assert_eq!(outcome, key_exists);
    for key in [&b"w/1/1"[..], b"i", b"i/00000000000000000001", b"h/a"] {
        assert_eq!(fake.value(key), None, "{}", String::from_utf8_lossy(key));
    }
    assert_eq!(fake.value(b"p").as_deref(), Some(&b"other"[..]));
}

#[tokio::test(start_paused = true)]
async fn a_scan_after_a_key_reads_the_later_keys_in_pages() {
    let (fake, kv) = start(RETRY_FOR);
    for n in 0..2_500 {
        fake.put(format!("p/{n:05}").as_bytes(), b"x");
    }
    fake.put(b"q/00001", b"x");
    let entries = kv
        .scan_after(b"p/", b"p/00699".to_vec(), Consistency::Stale)
        .await
        .unwrap();
    let keys: Vec<&[u8]> = entries.iter().map(|e| e.key.as_slice()).collect();
    assert_eq!(keys.len(), 1_800);
    assert_eq!((keys[0], keys[1_799]), (&b"p/00700"[..], &b"p/02499"[..]));
    assert!(
        keys.windows(2).all(|pair| pair[0] < pair[1]),
        "keys are not in order"
    );
    assert_eq!(fake.scans(), 2, "pages read");
}

#[tokio::test(start_paused = true)]
async fn the_first_key_after_a_key_is_one_scan_of_one_key() {
    let (fake, kv) = start(RETRY_FOR);
    for n in 0..5 {
        fake.put(format!("p/{n:05}").as_bytes(), b"x");
    }
    fake.put(b"q/00001", b"x");
    let first = |after: &[u8]| kv.first_after(b"p/", after.to_vec(), Consistency::Stale);
    let found = first(b"p/00001").await.unwrap().unwrap();
    assert_eq!(found.key, b"p/00002");
    assert_eq!(found.value, b"x");
    assert_eq!(first(b"p/00000").await.unwrap().unwrap().key, b"p/00001");
    assert_eq!(first(b"p/00004").await.unwrap(), None);
    assert_eq!(first(b"p/").await.unwrap().unwrap().key, b"p/00000");
    assert_eq!(fake.scans(), 4, "pages read");
}

/// When the gets made one through each of `clients`, all started together, were answered: the
/// time since they started, earliest first.
async fn answered_at(clients: Vec<Kv>) -> Vec<Duration> {
    let started = Instant::now();
    let calls = clients.into_iter().map(|kv| {
        tokio::spawn(async move {
            kv.get(b"k", Consistency::Stale).await.unwrap();
            started.elapsed()
        })
    });
    let mut times = Vec::new();
    for call in calls.collect::<Vec<_>>() {
        times.push(call.await.unwrap());
    }
    times.sort();
    times
}

#[tokio::test(start_paused = true)]
async fn calls_through_a_sharing_client_wait_for_a_slot_and_the_original_does_not() {
    let (fake, kv) = start(RETRY_FOR);
    fake.lag(Duration::from_secs(1));
    let shared = kv.sharing(2);
    let clones = vec![shared.clone(), shared.clone(), shared.clone(), shared];
    let secs = |s: &[u64]| {
        s.iter()
            .map(|&s| Duration::from_secs(s))
            .collect::<Vec<_>>()
    };
    assert_eq!(answered_at(clones).await, secs(&[1, 1, 2, 2]));
    let originals = vec![kv.clone(), kv.clone(), kv.clone(), kv];
    assert_eq!(answered_at(originals).await, secs(&[1, 1, 1, 1]));
}

#[tokio::test(start_paused = true)]
async fn a_call_holds_its_slot_while_it_is_sent_again() {
    let (fake, kv) = start(RETRY_FOR);
    fake.lag(Duration::from_secs(1));
    fake.script([Step::Fail(Code::Unavailable)]);
    let shared = kv.sharing(1);
    let ms = |m: &[u64]| {
        m.iter()
            .map(|&m| Duration::from_millis(m))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        answered_at(vec![shared.clone(), shared]).await,
        ms(&[1_200, 2_200])
    );
}
