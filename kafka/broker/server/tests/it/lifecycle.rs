use crate::common::{
    Bucket, Conn, EPOCH_MS, Fake, Serving, Step, api_versions_request, kv_over, start_on,
    start_with,
};
use mds_kafka_broker_storage::kv::WallClock;
use mds_kafka_broker_storage::values::{BrokerValue, FenceValue, decode_counter};
use mds_kafka_protocol::{DescribeClusterRequest, MetadataRequest};
use prost::Message as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::Duration;
use tokio::io::AsyncWriteExt as _;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tonic::Code;

/// The node ids the broker lists in `DescribeCluster`, asked on a new connection.
async fn described(serving: &Serving) -> Vec<i32> {
    let mut conn = serving.connect().await;
    let request = DescribeClusterRequest::default().endpoint_type(Some(1));
    let answer = conn.call("test", 1, request).await;
    answer
        .brokers
        .unwrap_or_default()
        .iter()
        .map(|b| b.broker_id)
        .collect()
}

/// The run that holds `node` in the fake, if any.
fn holder(fake: &Fake, node: i32) -> Option<u64> {
    let value = fake.value(format!("b/{node}").as_bytes())?;
    Some(BrokerValue::decode(value.as_slice()).unwrap().run)
}

fn fenced(fake: &Fake, run: u64) -> bool {
    fake.value(format!("f/{run}").as_bytes()).is_some()
}

/// The heartbeat in the broker record of `node`, if any.
fn heartbeat_of(fake: &Fake, node: i32) -> Option<u64> {
    let value = fake.value(format!("b/{node}").as_bytes())?;
    Some(BrokerValue::decode(value.as_slice()).unwrap().heartbeat_ms)
}

/// Waits until the broker closes `conn`, and returns when it did.
async fn closed_at(mut conn: Conn) -> Instant {
    assert!(
        conn.read_frame().await.is_none(),
        "an answer nobody asked for"
    );
    Instant::now()
}

fn record(run: u64, heartbeat_ms: u64) -> Vec<u8> {
    BrokerValue {
        run,
        host: "elsewhere".to_owned(),
        port: 9092,
        rack: None,
        heartbeat_ms,
    }
    .encode_to_vec()
}

#[tokio::test(start_paused = true)]
async fn start_opens_the_cluster_record() {
    let process = start_on(&Fake::default(), Duration::from_secs(30))
        .await
        .unwrap();
    let cluster = process.cluster();
    assert_eq!(cluster.cluster_id.len(), 22);
    assert_eq!((cluster.num_partitions, cluster.auto_create), (1, true));
}

#[tokio::test(start_paused = true)]
async fn a_second_broker_gets_the_first_ones_cluster_record() {
    let fake = Fake::default();
    let first = start_on(&fake, Duration::from_secs(30)).await.unwrap();
    let second = start_on(&fake, Duration::from_secs(30)).await.unwrap();
    assert_eq!(first.cluster(), second.cluster());
}

#[tokio::test(start_paused = true)]
async fn start_keeps_trying_until_pulicat_answers() {
    let fake = Fake::default();
    fake.script((0..20).map(|_| Step::Fail(Code::Unavailable)));
    let started = Instant::now();
    let process = start_on(&fake, Duration::from_secs(30)).await.unwrap();
    assert_eq!(process.cluster().cluster_id.len(), 22);
    assert!(
        started.elapsed() > Duration::from_secs(1),
        "answered after {:?}",
        started.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn start_gives_up_at_the_ready_timeout_with_a_clear_error() {
    let fake = Fake::default();
    fake.script((0..1_000).map(|_| Step::Hang));
    let started = Instant::now();
    let error = start_on(&fake, Duration::from_secs(7)).await.unwrap_err();
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(7),
        "time until start gave up"
    );
    let message = error.to_string();
    assert!(
        message.contains("pulicat did not answer within 7s"),
        "{message}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_refusal_ends_start_at_once() {
    for code in [Code::InvalidArgument, Code::Internal] {
        let fake = Fake::default();
        fake.script([Step::Fail(code)]);
        let started = Instant::now();
        let error = start_on(&fake, Duration::from_secs(30)).await.unwrap_err();
        assert!(error.to_string().contains("refused"), "{code:?}: {error}");
        assert!(started.elapsed() < Duration::from_secs(1), "{code:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn start_goes_on_when_pulicat_stops_gracefully_under_its_first_call() {
    let fake = Fake::default();
    let kv = kv_over(&fake, fake.going_away());
    let bucket = Bucket::default();
    let started = start_with(
        kv,
        &bucket,
        &Fake::default(),
        fake.wall(),
        0,
        None,
        Duration::from_secs(30),
    )
    .await;
    let process = started.unwrap_or_else(|e| panic!("start ended: {e}"));
    assert_eq!(process.cluster().cluster_id.len(), 22);
    let ids = fake.txn_ids();
    assert!(ids.len() >= 2 && ids[1] == ids[0], "{ids:?}");
}

#[tokio::test(start_paused = true)]
async fn a_run_registers_then_answers_with_itself() {
    let serving = Serving::start().await;
    assert_eq!(described(&serving).await, [0]);
    assert_eq!(holder(&serving.fake, 0), Some(1));
}

#[tokio::test(start_paused = true)]
async fn stop_closes_the_connections_then_deregisters() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    assert_eq!(conn.api_versions(3, 1).await.0, 1);
    let fake = serving.fake.clone();
    serving.stop().await;
    assert!(
        conn.read_frame().await.is_none(),
        "the connection stayed open"
    );
    assert_eq!(holder(&fake, 0), None);
    assert!(fenced(&fake, 1), "a clean stop fences its own run");
}

#[tokio::test(start_paused = true)]
async fn client_calls_hold_at_most_48_calls_to_pulicat_and_heartbeats_go_straight_through() {
    let serving = Serving::start().await;
    assert_eq!(described(&serving).await, [0]);
    serving.fake.lag(Duration::from_secs(1));
    let mut conns = Vec::new();
    for _ in 0..300 {
        conns.push(serving.connect().await);
    }
    let beat = heartbeat_of(&serving.fake, 0);
    let started = Instant::now();
    let calls: Vec<_> = conns
        .into_iter()
        .map(|mut conn| {
            tokio::spawn(async move {
                let every_topic = MetadataRequest::default()
                    .allow_auto_topic_creation(Some(false))
                    .include_topic_authorized_operations(Some(false));
                conn.call("app", 12, every_topic).await;
                started.elapsed()
            })
        })
        .collect();
    sleep(Duration::from_millis(3_500)).await;
    assert_ne!(
        heartbeat_of(&serving.fake, 0),
        beat,
        "no heartbeat was written while the client calls waited"
    );
    let mut answered = Vec::new();
    for call in calls {
        answered.push(call.await.unwrap());
    }
    let first = answered
        .iter()
        .filter(|t| **t < Duration::from_millis(1_500));
    assert_eq!(first.count(), 48, "calls answered in the first second");
    let last = answered.iter().max().unwrap();
    assert!(
        (Duration::from_secs(7)..Duration::from_millis(7_500)).contains(last),
        "the last of 300 one-second calls, 48 at a time, answered at {last:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_fenced_run_closes_its_connections_and_serves_again_as_a_new_run() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    assert_eq!(conn.api_versions(3, 1).await.0, 1);
    let started = Instant::now();
    let fence = FenceValue {
        fenced_ms: EPOCH_MS,
        by_node: 5,
    };
    serving.fake.put(b"f/1", &fence.encode_to_vec());
    serving.fake.delete(b"b/0");
    let closed = closed_at(conn).await.duration_since(started);
    assert!(
        closed <= Duration::from_millis(2_100),
        "closed {closed:?} after the fence; the next beat is at 2 s"
    );
    assert_eq!(described(&serving).await, [0]);
    assert_eq!(holder(&serving.fake, 0), Some(2));
}

#[tokio::test(start_paused = true)]
async fn a_run_cut_off_from_pulicat_ends_9_s_after_its_last_good_heartbeat_started() {
    let started = Instant::now();
    let serving = Serving::start().await;
    let conn = serving.connect().await;
    sleep(Duration::from_secs(5)).await;
    serving.fake.cut_off(true);
    let closed = closed_at(conn).await.duration_since(started);
    assert!(
        (Duration::from_secs(13)..Duration::from_millis(13_100)).contains(&closed),
        "closed at {closed:?}; the last heartbeat that succeeded started at 4 s"
    );
    sleep_until(started + Duration::from_secs(20)).await;
    serving.fake.cut_off(false);
    let reconnected = Instant::now();
    assert_eq!(described(&serving).await, [0]);
    assert!(
        reconnected.elapsed() < Duration::from_secs(8),
        "served again {:?} after pulicat answered",
        reconnected.elapsed()
    );
    assert_eq!(holder(&serving.fake, 0), Some(2));
    assert!(fenced(&serving.fake, 1), "the run cut off is fenced");
}

#[tokio::test(start_paused = true)]
async fn a_second_process_with_the_node_id_waits_until_the_first_is_9_s_dead() {
    let started = Instant::now();
    let fake = Fake::default();
    let first = Serving::on(&fake, 0, None).await;
    assert_eq!(described(&first).await, [0], "the first process serves");
    let second = Serving::on(&fake, 0, None).await;
    sleep(Duration::from_millis(20_100)).await;
    assert_eq!(
        holder(&fake, 0),
        Some(1),
        "the second process took the live node"
    );
    first.task.abort();
    let answered = {
        let mut conn = second.connect().await;
        let request = DescribeClusterRequest::default().endpoint_type(Some(1));
        conn.call("test", 1, request).await;
        started.elapsed()
    };
    assert!(
        (Duration::from_secs(29)..Duration::from_millis(29_600)).contains(&answered),
        "the second process served at {answered:?}; the first beat last at 20 s"
    );
    assert_eq!(holder(&fake, 0), Some(2));
    assert!(fenced(&fake, 1));
}

/// The dead broker's heartbeat is stamped 60 s ahead: the time in it does not keep it listed.
#[tokio::test(start_paused = true)]
async fn a_dead_broker_is_fenced_and_left_out() {
    let fake = Fake::default();
    fake.put(b"b/7", &record(40, EPOCH_MS + 60_000));
    let serving = Serving::on(&fake, 0, None).await;
    assert_eq!(described(&serving).await, [0, 7]);
    sleep(Duration::from_millis(10_500)).await;
    assert_eq!(described(&serving).await, [0]);
    assert_eq!(holder(&fake, 7), None);
    assert!(fenced(&fake, 40));
}

/// Only the difference between clocks counts, so the peers of a broker with a fast clock are
/// brokers with a slow one.
#[tokio::test(start_paused = true)]
async fn a_broker_a_minute_ahead_of_its_peers_lists_them_and_lets_them_keep_their_runs() {
    let fake = Fake::default();
    let wall = fake.wall();
    let ahead = WallClock::from_fn(move || wall.now_ms() + 60_000);
    let fast = Serving::with_wall(&fake, ahead).await;
    // Half a second apart: a fence sent as its run heartbeats finds a new version and aborts, so
    // brokers in step would keep their runs whatever the clocks say.
    sleep(Duration::from_millis(500)).await;
    let _first_peer = fast.beside(1).await;
    sleep(Duration::from_millis(500)).await;
    let _second_peer = fast.beside(2).await;
    // Broker 0 reads the brokers again at 2 s.
    sleep(Duration::from_millis(1_500)).await;
    let mut listed_all = 0;
    for _ in 0..60 {
        sleep(Duration::from_secs(1)).await;
        listed_all += u32::from(described(&fast).await == [0, 1, 2]);
    }
    let runs = decode_counter(&fake.value(b"runs").unwrap()).unwrap();
    assert_eq!(
        (runs, listed_all),
        (3, 60),
        "(runs the 3 healthy brokers needed in a minute, checks of 60 in which broker 0 listed all)"
    );
    assert_eq!(
        (holder(&fake, 1), holder(&fake, 2)),
        (Some(2), Some(3)),
        "the runs that hold nodes 1 and 2; their first are 2 and 3"
    );
}

#[tokio::test(start_paused = true)]
async fn a_dead_peer_is_left_out_on_time_although_the_run_ended_meanwhile() {
    let fake = Fake::default();
    fake.put(b"b/7", &record(40, EPOCH_MS));
    let serving = Serving::on(&fake, 0, None).await;
    assert_eq!(described(&serving).await, [0, 7]);
    sleep(Duration::from_secs(5)).await;
    let fence = FenceValue {
        fenced_ms: EPOCH_MS + 5_000,
        by_node: 5,
    };
    fake.put(b"f/1", &fence.encode_to_vec());
    fake.delete(b"b/0");
    sleep(Duration::from_millis(5_500)).await;
    assert_eq!(holder(&fake, 0), Some(2), "broker 0 serves as a new run");
    assert_eq!(
        described(&serving).await,
        [0],
        "10.5 s after broker 0 first read the record of the dead broker 7"
    );
}

#[tokio::test(start_paused = true)]
async fn the_broker_answers_with_itself_when_the_records_cannot_be_read() {
    let fake = Fake::default();
    fake.put(b"b/9", b"not a broker record");
    let serving = Serving::on(&fake, 0, None).await;
    let scans = fake.scans();
    sleep(Duration::from_secs(20)).await;
    assert_eq!(described(&serving).await, [0]);
    assert!(
        fake.scans() - scans <= 11,
        "{} scans in 20 s",
        fake.scans() - scans
    );
    assert_eq!(holder(&fake, 0), Some(1), "the run lives on");
}

#[tokio::test(start_paused = true)]
async fn a_store_that_refuses_does_not_make_the_broker_spin() {
    let started = Instant::now();
    let serving = Serving::start().await;
    let conn = serving.connect().await;
    sleep(Duration::from_millis(4_500)).await;
    let refusals = 20;
    serving
        .fake
        .script((0..refusals).map(|_| Step::Fail(Code::InvalidArgument)));
    let closed = closed_at(conn).await.duration_since(started);
    assert!(
        (Duration::from_secs(13)..Duration::from_millis(13_100)).contains(&closed),
        "closed at {closed:?}; the last heartbeat that succeeded started at 4 s"
    );
    assert_eq!(described(&serving).await, [0]);
    let served = started.elapsed();
    assert!(
        served > Duration::from_secs(25),
        "{refusals} refusals were used up by {served:?}: the broker retried without pausing"
    );
    assert_eq!(holder(&serving.fake, 0), Some(2));
}

/// Whether the broker answers a `DescribeCluster` within a second, on a new connection.
async fn answers(serving: &Serving) -> bool {
    timeout(Duration::from_secs(1), described(serving))
        .await
        .is_ok()
}

#[tokio::test(start_paused = true)]
async fn two_processes_of_one_node_started_together_serve_one_at_a_time() {
    let started = Instant::now();
    let fake = Fake::default();
    fake.lag(Duration::from_millis(50));
    let (first, second) = tokio::join!(Serving::on(&fake, 0, None), Serving::on(&fake, 0, None));
    let mut serving = None;
    for at in [1, 10, 19] {
        sleep_until(started + Duration::from_secs(at)).await;
        let both = [answers(&first).await, answers(&second).await];
        let ([true, false] | [false, true]) = both else {
            panic!("at {at} s the two processes answered {both:?}; exactly one may serve");
        };
        let now = usize::from(both[1]);
        assert_eq!(
            *serving.get_or_insert(now),
            now,
            "the serving process changed at {at} s"
        );
    }
    let (dead, other) = if serving == Some(0) {
        (first, second)
    } else {
        (second, first)
    };
    dead.task.abort();
    let died = Instant::now();
    let mut conn = other.connect().await;
    let request = DescribeClusterRequest::default().endpoint_type(Some(1));
    conn.call("test", 1, request).await;
    let took = died.elapsed();
    assert!(
        (Duration::from_millis(6_500)..Duration::from_millis(10_500)).contains(&took),
        "the other process served {took:?} after the first died"
    );
    assert_eq!(holder(&fake, 0), Some(2));
}

#[tokio::test(start_paused = true)]
async fn the_live_brokers_are_set_before_the_dead_are_fenced() {
    let fake = Fake::default();
    fake.put(b"b/7", &record(40, EPOCH_MS));
    let serving = Serving::on(&fake, 0, None).await;
    sleep(Duration::from_millis(9_500)).await;
    fake.put(b"b/5", &record(41, EPOCH_MS + 9_500));
    // The heartbeat and the read of the brokers at 10 s are served; the fence of node 7 hangs.
    fake.script([Step::Pass, Step::Pass, Step::Hang]);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(described(&serving).await, [0, 5]);
}

/// Brokers 7 and 8, live when broker 0 starts, stop heartbeating at once; then every commit
/// takes `commit`. Checks each second for 40 s that broker 0 leaves them out within 2 s of their
/// records being unchanged for 9 s, fences both (one after the other) and keeps its own run.
async fn dead_while_commits_take(commit: Duration) {
    let fake = Fake::default();
    for (node, run) in [(7, 40), (8, 41)] {
        fake.put(format!("b/{node}").as_bytes(), &record(run, EPOCH_MS));
    }
    let started = Instant::now();
    let serving = Serving::on(&fake, 0, None).await;
    assert_eq!(described(&serving).await, [0, 7, 8]);
    fake.slow_commits(commit);
    let (mut listed, mut both_fenced) = (Duration::ZERO, None);
    while started.elapsed() < Duration::from_secs(40) {
        sleep(Duration::from_secs(1)).await;
        if described(&serving).await != [0] {
            listed = started.elapsed();
        }
        if fenced(&fake, 40) && fenced(&fake, 41) {
            both_fenced.get_or_insert(started.elapsed());
        }
    }
    assert!(
        listed <= Duration::from_secs(11),
        "commits of {commit:?}: a dead broker was listed {listed:?} after its last heartbeat"
    );
    let fenced_by = Duration::from_secs(12) + 2 * commit;
    assert!(
        both_fenced.is_some_and(|at| at <= fenced_by),
        "commits of {commit:?}: both dead runs fenced at {both_fenced:?}, not by {fenced_by:?}"
    );
    assert_eq!((holder(&fake, 7), holder(&fake, 8)), (None, None));
    assert_eq!(holder(&fake, 0), Some(1), "broker 0 kept its run");
}

#[tokio::test(start_paused = true)]
async fn dead_brokers_are_left_out_and_fenced_however_long_commits_take() {
    for ms in [20, 1_900, 2_100, 2_500, 3_000, 4_000, 4_400] {
        dead_while_commits_take(Duration::from_millis(ms)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_joins_while_commits_are_slow_is_listed_within_2_s() {
    let fake = Fake::default();
    let serving = Serving::on(&fake, 0, None).await;
    fake.slow_commits(Duration::from_secs(3));
    sleep(Duration::from_secs(9)).await;
    fake.put(b"b/5", &record(41, fake.wall().now_ms()));
    sleep(Duration::from_millis(2_100)).await;
    assert_eq!(described(&serving).await, [0, 5]);
}

/// How long broker 0 stalls inside the reading of its wall clock.
const STALL: Duration = Duration::from_secs(3);

/// Broker 0 runs on a thread and runtime of its own, as a process. Once armed, its next reading
/// of the wall clock (a heartbeat's) stalls that thread for [`STALL`]; the heartbeat then
/// commits and pulicat is cut off. The run is fenced the moment that heartbeat is 9 s old; no
/// broker fences it sooner. Returns how long after the fence broker 0 still answered.
fn answered_after_a_stalled_heartbeat_was_fenced() -> Duration {
    let fake = Fake::default();
    let (armed, stalled_at) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let wall = {
        let (fake, armed, stalled_at) = (fake.clone(), Arc::clone(&armed), Arc::clone(&stalled_at));
        let wall = fake.wall();
        WallClock::from_fn(move || {
            let now = wall.now_ms();
            if armed.swap(false, SeqCst) {
                stalled_at.store(now, SeqCst);
                std::thread::sleep(STALL);
                fake.cut_off_after_next_submit();
            }
            now
        })
    };
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let (sent, served) = std::sync::mpsc::channel();
    let (end, ended) = tokio::sync::oneshot::channel::<()>();
    let shared = fake.clone();
    let process = std::thread::spawn(move || {
        runtime().block_on(async {
            sent.send(Serving::with_wall(&shared, wall).await).unwrap();
            let _ = ended.await;
        });
    });
    let serving = served.recv().unwrap();
    let after = runtime().block_on(async {
        let mut conn = serving.connect().await;
        assert_eq!(conn.api_versions(3, 1).await.0, 1);
        armed.store(true, SeqCst);
        let stalled = loop {
            let at = stalled_at.load(SeqCst);
            if at > 0 && heartbeat_of(&fake, 0) == Some(at) {
                break at;
            }
            sleep(Duration::from_millis(5)).await;
        };
        while fake.wall().now_ms() < stalled + 9_000 {
            sleep(Duration::from_millis(5)).await;
        }
        let fence = FenceValue {
            fenced_ms: stalled + 9_000,
            by_node: 7,
        };
        fake.put(b"f/1", &fence.encode_to_vec());
        fake.delete(b"b/0");
        let fenced = Instant::now();
        let mut after = Duration::ZERO;
        while conn.0.write_all(&api_versions_request(3, 2)).await.is_ok()
            && matches!(
                timeout(Duration::from_secs(1), conn.read_frame()).await,
                Ok(Some(_))
            )
        {
            after = fenced.elapsed();
            sleep(Duration::from_millis(50)).await;
        }
        after
    });
    end.send(()).unwrap();
    process.join().unwrap();
    after
}

#[test]
fn a_run_stalled_between_the_clocks_of_a_heartbeat_stops_by_its_fence() {
    let after = answered_after_a_stalled_heartbeat_was_fenced();
    assert!(
        after < Duration::from_millis(500),
        "broker 0 answered {after:?} after its fence"
    );
}
