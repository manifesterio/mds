use crate::common::{EPOCH_MS, Fake, Step, counting, start, start_with};
use mds_kafka_broker_core::cluster::ClusterDefaults;
use mds_kafka_broker_core::ids::{NodeId, RunId, Zone};
use mds_kafka_broker_storage::kv::{Cond, RandomBytes, StoreError, WallClock, check, delete, put};
use mds_kafka_broker_storage::registry::{
    HeartbeatError, RegisterError, Registered, Registration, Registry, ReserveError,
};
use mds_kafka_broker_storage::values::{BrokerValue, FenceValue, RunValue, encode_counter};
use prost::Message as _;
use pulicat_proto::v1::abort_reason::Reason;
use pulicat_proto::v1::{self as pb, Version};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{Instant, sleep};
use tonic::Code;

const RETRY_FOR: Duration = Duration::from_secs(3);

#[tokio::test(start_paused = true)]
async fn two_opens_give_the_first_ones_record() {
    let (_fake, kv) = start(RETRY_FOR);
    let registry = Registry::new(kv);
    let first = registry
        .open_cluster(ClusterDefaults {
            num_partitions: 1,
            auto_create: true,
        })
        .await
        .unwrap();
    let second = registry
        .open_cluster(ClusterDefaults {
            num_partitions: 5,
            auto_create: false,
        })
        .await
        .unwrap();
    assert_eq!(second, first);
    assert_eq!(
        (first.num_partitions, first.auto_create, first.created_ms),
        (1, true, 1_000)
    );
    assert_eq!(first.layout_format, 1);
}

#[tokio::test(start_paused = true)]
async fn the_cluster_id_is_16_random_bytes_in_url_safe_base64() {
    let (_fake, kv) = start_with(RETRY_FOR, RandomBytes::from_fn(|bytes| bytes.fill(0xFF)));
    let defaults = ClusterDefaults {
        num_partitions: 1,
        auto_create: true,
    };
    let cluster = Registry::new(kv).open_cluster(defaults).await.unwrap();
    assert_eq!(cluster.cluster_id, "_____________________w");

    let (_fake, kv) = start_with(RETRY_FOR, RandomBytes::from_fn(|bytes| bytes.fill(0)));
    let cluster = Registry::new(kv).open_cluster(defaults).await.unwrap();
    assert_eq!(cluster.cluster_id, "AAAAAAAAAAAAAAAAAAAAAA");
}

#[tokio::test(start_paused = true)]
async fn open_cluster_goes_on_when_the_store_is_slow_to_answer() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script([Step::Fail(Code::Unavailable), Step::Fail(Code::Unavailable)]);
    let defaults = ClusterDefaults {
        num_partitions: 1,
        auto_create: true,
    };
    let cluster = Registry::new(kv).open_cluster(defaults).await.unwrap();
    assert_eq!(cluster.cluster_id.len(), 22);
}

const NODE: NodeId = NodeId(3);
const HOST: &str = "10.0.4.17";
const ZONE: &str = "use1-az2";

fn registration(replaces: Option<u64>) -> Registration {
    Registration {
        node_id: NODE,
        host: HOST.to_owned(),
        port: 9092,
        zone: Some(Zone::from(ZONE)),
        replaces: replaces.map(RunId),
    }
}

fn broker_value(run: u64, heartbeat_ms: u64) -> Vec<u8> {
    BrokerValue {
        run,
        host: HOST.to_owned(),
        port: 9092,
        rack: Some(ZONE.to_owned()),
        heartbeat_ms,
    }
    .encode_to_vec()
}

fn run_value(started_ms: u64) -> Vec<u8> {
    RunValue {
        node_id: NODE.0,
        host: HOST.to_owned(),
        port: 9092,
        started_ms,
        ..RunValue::default()
    }
    .encode_to_vec()
}

fn fence_value(fenced_ms: u64, by_node: i32) -> Vec<u8> {
    FenceValue { fenced_ms, by_node }.encode_to_vec()
}

#[track_caller]
fn version(fake: &Fake, key: &[u8]) -> Version {
    fake.version(key)
        .unwrap_or_else(|| panic!("{} is absent", String::from_utf8_lossy(key)))
}

#[track_caller]
fn registered(outcome: Result<Registered, RegisterError>) -> Registered {
    outcome.unwrap_or_else(|e| panic!("expected a registration, got {e:?}"))
}

/// A registry on a fake whose run counter is at `runs`.
fn at_runs(runs: u64) -> (Fake, Registry) {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"runs", &encode_counter(runs));
    (fake, Registry::new(kv))
}

#[tokio::test(start_paused = true)]
async fn a_first_start_registers_the_next_run_in_one_submit() {
    let (fake, registry) = at_runs(41);
    let runs = version(&fake, b"runs");
    let run = registered(registry.register(&registration(None)).await);
    assert_eq!((run.broker.node_id, run.broker.run), (NODE, RunId(42)));
    assert_eq!(run.version, version(&fake, b"b/3"));
    let now = EPOCH_MS;
    assert_eq!(
        fake.submits(),
        [vec![
            put(b"runs".to_vec(), encode_counter(42), Cond::Version(runs)),
            put(b"r/42".to_vec(), run_value(now), Cond::Absent),
            put(b"b/3".to_vec(), broker_value(42, now), Cond::Absent),
        ]]
    );
}

#[tokio::test(start_paused = true)]
async fn the_very_first_run_puts_the_counter_if_absent() {
    let (fake, kv) = start(RETRY_FOR);
    let run = registered(Registry::new(kv).register(&registration(None)).await);
    assert_eq!(run.broker.run, RunId(1));
    let submits = fake.submits();
    assert_eq!(
        submits[0][0],
        put(b"runs".to_vec(), encode_counter(1), Cond::Absent)
    );
}

#[tokio::test(start_paused = true)]
async fn a_restart_fences_a_dead_run_in_the_same_submit() {
    let (fake, registry) = at_runs(42);
    fake.put(b"b/3", &broker_value(41, EPOCH_MS));
    let (runs, held) = (version(&fake, b"runs"), version(&fake, b"b/3"));
    tokio::time::advance(Duration::from_secs(20)).await;
    let started = Instant::now();
    let run = registered(registry.register(&registration(None)).await);
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "a dead holder is not waited out"
    );
    assert_eq!(run.broker.run, RunId(43));
    let now = EPOCH_MS + 20_000;
    assert_eq!(
        fake.submits(),
        [vec![
            put(b"runs".to_vec(), encode_counter(43), Cond::Version(runs)),
            put(b"r/43".to_vec(), run_value(now), Cond::Absent),
            put(b"b/3".to_vec(), broker_value(43, now), Cond::Version(held)),
            put(b"f/41".to_vec(), fence_value(now, NODE.0), Cond::Absent),
        ]]
    );
}

#[tokio::test(start_paused = true)]
async fn a_live_holder_is_waited_out_until_its_heartbeat_is_9_s_old() {
    let (fake, registry) = at_runs(42);
    fake.put(b"b/3", &broker_value(41, EPOCH_MS));
    tokio::time::advance(Duration::from_secs(1)).await;
    let started = Instant::now();
    let run = registered(registry.register(&registration(None)).await);
    let waited = started.elapsed();
    assert!(
        (Duration::from_secs(8)..Duration::from_millis(8_600)).contains(&waited),
        "registered after {waited:?}, the heartbeat being 1 s old"
    );
    assert_eq!(fake.submits().len(), 1, "no Submit while the holder lived");
    assert_eq!(run.broker.run, RunId(43));
    assert!(fake.value(b"f/41").is_some(), "the old run is fenced");
}

#[tokio::test(start_paused = true)]
async fn a_heartbeat_from_the_future_blocks_only_while_its_record_changes() {
    let (fake, registry) = at_runs(42);
    let future_ms = EPOCH_MS + 3_600_000;
    fake.put(b"b/3", &broker_value(41, future_ms));
    let writer = fake.clone();
    tokio::spawn(async move {
        for beat in 1..=10 {
            tokio::time::sleep(Duration::from_secs(2)).await;
            writer.put(b"b/3", &broker_value(41, future_ms + beat * 2_000));
        }
    });
    let started = Instant::now();
    let run = registered(registry.register(&registration(None)).await);
    let waited = started.elapsed();
    assert!(
        (Duration::from_secs(29)..Duration::from_millis(29_600)).contains(&waited),
        "registered after {waited:?}; the record last changed at 20 s"
    );
    assert_eq!(run.broker.run, RunId(43));
    assert!(fake.value(b"f/41").is_some(), "the old run is fenced");
}

#[tokio::test(start_paused = true)]
async fn the_run_this_process_replaces_is_fenced_at_once() {
    let (fake, registry) = at_runs(42);
    fake.put(b"b/3", &broker_value(41, EPOCH_MS));
    let started = Instant::now();
    let run = registered(registry.register(&registration(Some(41))).await);
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(run.broker.run, RunId(43));
    assert!(fake.value(b"f/41").is_some());
}

#[tokio::test(start_paused = true)]
async fn a_lost_race_for_the_run_counter_is_retried() {
    let (fake, registry) = at_runs(41);
    let actual = Some(Version { pos: 99, idx: 0 });
    fake.abort_next(0, Reason::VersionMismatch(pb::VersionMismatch { actual }));
    let run = registered(registry.register(&registration(None)).await);
    assert_eq!(run.broker.run, RunId(42));
    assert_eq!(fake.submits().len(), 2, "the aborted Submit and the retry");
}

#[tokio::test(start_paused = true)]
async fn a_registration_whose_answer_was_lost_is_sent_again_and_commits_once() {
    let (fake, registry) = at_runs(41);
    fake.script([Step::Pass, Step::Lose]);
    let run = registered(registry.register(&registration(None)).await);
    assert_eq!(run.broker.run, RunId(42));
    assert_eq!(run.version, version(&fake, b"b/3"));
    assert_eq!(fake.value(b"runs"), Some(encode_counter(42)));
    let ids = fake.txn_ids();
    assert_eq!((ids.len(), &ids[0]), (2, &ids[1]), "one Submit, sent twice");
}

/// Two registrations of node 3 that both read before either submits, with `script` for the calls
/// from the two reads on. Exactly one registers; the other waits as long as the first heartbeats,
/// and registers another run once the first stops.
async fn race(script: Vec<Step>) {
    let started = Instant::now();
    let (fake, kv) = start(RETRY_FOR);
    fake.lag(Duration::from_millis(100));
    fake.script(script);
    let registries = [
        Registry::new(kv),
        Registry::new(fake.kv(RETRY_FOR, counting())),
    ];
    let mut tasks: Vec<_> = registries
        .iter()
        .cloned()
        .map(|r| tokio::spawn(async move { r.register(&registration(None)).await }))
        .collect();
    sleep(Duration::from_secs(1)).await;
    let done: Vec<usize> = (0..2).filter(|&i| tasks[i].is_finished()).collect();
    let [winner] = done[..] else {
        panic!("registrations finished at 1 s: {done:?}, expected exactly one");
    };
    let mut run = registered(tasks.remove(winner).await.unwrap());
    let loser = tasks.pop().unwrap();
    while started.elapsed() < Duration::from_secs(30) {
        sleep(Duration::from_secs(2)).await;
        registries[winner].heartbeat(&mut run).await.unwrap();
        assert!(
            !loser.is_finished(),
            "the other registration returned at {:?} while run {:?} heartbeat",
            started.elapsed(),
            run.broker.run
        );
    }
    let stopped = Instant::now();
    let other = registered(loser.await.unwrap());
    assert_ne!(
        other.broker.run, run.broker.run,
        "two processes hold one run"
    );
    let waited = stopped.elapsed();
    assert!(
        (Duration::from_secs(8)..Duration::from_secs(10)).contains(&waited),
        "registered {waited:?} after the first run's last heartbeat"
    );
    assert!(
        fake.value(format!("f/{}", run.broker.run.0).as_bytes())
            .is_some()
    );
}

#[tokio::test(start_paused = true)]
async fn two_registrations_of_one_node_that_race_end_with_one_run() {
    race(Vec::new()).await;
}

#[tokio::test(start_paused = true)]
async fn two_racing_registrations_end_with_one_run_when_the_losers_outcome_is_unknown() {
    race(vec![Step::Pass, Step::Pass, Step::Pass, Step::Hang]).await;
}

#[tokio::test(start_paused = true)]
async fn a_corrupt_record_or_a_refusal_ends_the_registration() {
    let (fake, registry) = at_runs(41);
    fake.put(b"b/3", b"\xff\xff not a record");
    let started = Instant::now();
    let outcome = registry.register(&registration(None)).await;
    let Err(RegisterError::Store(StoreError::Corrupt { .. })) = outcome else {
        panic!("expected a corrupt record, got {outcome:?}");
    };
    fake.delete(b"b/3");
    fake.script([Step::Fail(Code::InvalidArgument)]);
    let outcome = registry.register(&registration(None)).await;
    let Err(RegisterError::Store(StoreError::Rejected(_))) = outcome else {
        panic!("expected a refusal, got {outcome:?}");
    };
    assert_eq!(started.elapsed(), Duration::ZERO, "neither was retried");
    assert!(fake.submits().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_heartbeat_writes_the_record_checked_against_its_version() {
    let (fake, registry) = at_runs(41);
    let mut run = registered(registry.register(&registration(None)).await);
    let before = run.version;
    tokio::time::advance(Duration::from_secs(2)).await;
    let sent = Instant::now();
    registry.heartbeat(&mut run).await.unwrap();
    assert_eq!(
        fake.submits().last(),
        Some(&vec![put(
            b"b/3".to_vec(),
            broker_value(42, EPOCH_MS + 2_000),
            Cond::Version(before)
        )])
    );
    assert_eq!(run.version, version(&fake, b"b/3"));
    assert_eq!(run.broker.heartbeat_ms, EPOCH_MS + 2_000);
    assert_eq!(run.sent, sent);
}

#[tokio::test]
async fn a_heartbeat_is_sent_no_later_than_the_wall_clock_is_read() {
    let fake = Fake::default();
    let read_at: Arc<Mutex<Vec<Instant>>> = Arc::default();
    let wall = {
        let (read_at, wall) = (Arc::clone(&read_at), fake.wall());
        WallClock::from_fn(move || {
            read_at.lock().unwrap().push(Instant::now());
            std::thread::sleep(Duration::from_millis(20));
            wall.now_ms()
        })
    };
    let registry = Registry::new(fake.kv_at(RETRY_FOR, counting(), wall));
    let mut run = registered(registry.register(&registration(None)).await);
    let reads = read_at.lock().unwrap().len();
    registry.heartbeat(&mut run).await.unwrap();
    let read_at = read_at.lock().unwrap();
    let [read] = read_at[reads..] else {
        panic!(
            "the heartbeat read the wall clock {} times",
            read_at.len() - reads
        );
    };
    assert!(
        run.sent <= read,
        "sent {:?} after the wall clock was read",
        run.sent - read
    );
}

#[tokio::test(start_paused = true)]
async fn a_heartbeat_adopts_a_version_its_own_run_moved() {
    let (fake, registry) = at_runs(41);
    let mut run = registered(registry.register(&registration(None)).await);
    fake.put(b"b/3", &broker_value(42, EPOCH_MS + 1));
    registry.heartbeat(&mut run).await.unwrap();
    assert_eq!(run.version, version(&fake, b"b/3"));
    assert_eq!(
        fake.submits().len(),
        3,
        "the registration, the mismatch, the retry"
    );
}

#[tokio::test(start_paused = true)]
async fn a_heartbeat_of_a_run_whose_record_is_gone_or_taken_is_fenced() {
    let (fake, registry) = at_runs(41);
    let mut run = registered(registry.register(&registration(None)).await);
    fake.put(b"b/3", &broker_value(43, EPOCH_MS));
    let outcome = registry.heartbeat(&mut run).await;
    let Err(HeartbeatError::Fenced) = outcome else {
        panic!("expected Fenced for a record of another run, got {outcome:?}");
    };
    fake.delete(b"b/3");
    let outcome = registry.heartbeat(&mut run).await;
    let Err(HeartbeatError::Fenced) = outcome else {
        panic!("expected Fenced for a missing record, got {outcome:?}");
    };
}

#[tokio::test(start_paused = true)]
async fn two_brokers_fencing_one_dead_run_both_succeed_and_it_stays_fenced() {
    let (fake, kv) = start(RETRY_FOR);
    let registry = Registry::new(kv);
    let mut run = registered(registry.register(&registration(None)).await);
    tokio::time::advance(Duration::from_secs(10)).await;
    let listed = registry.brokers().await.unwrap();
    let [dead] = &listed[..] else {
        panic!("expected one broker record, got {listed:?}");
    };
    let held = dead.version;
    let second = Registry::new(fake.kv(RETRY_FOR, counting()));
    registry.fence(dead, NodeId(5)).await.unwrap();
    second.fence(dead, NodeId(7)).await.unwrap();
    let now = EPOCH_MS + 10_000;
    let fence = vec![
        put(b"f/1".to_vec(), fence_value(now, 5), Cond::Absent),
        delete(b"b/3".to_vec(), Cond::Version(held)),
    ];
    assert_eq!(fake.submits()[1], fence);
    assert_eq!(fake.submits().len(), 3, "one Submit each");
    assert_eq!(fake.value(b"b/3"), None);
    assert_eq!(fake.value(b"f/1"), Some(fence_value(now, 5)));
    let outcome = registry.heartbeat(&mut run).await;
    let Err(HeartbeatError::Fenced) = outcome else {
        panic!("a fenced run's heartbeat must answer Fenced, got {outcome:?}");
    };
}

#[tokio::test(start_paused = true)]
async fn a_clean_shutdown_frees_the_node_at_once() {
    let (fake, registry) = at_runs(41);
    let run = registered(registry.register(&registration(None)).await);
    let held = run.version;
    registry.deregister(run).await.unwrap();
    assert_eq!(
        fake.submits().last(),
        Some(&vec![
            delete(b"b/3".to_vec(), Cond::Version(held)),
            put(
                b"f/42".to_vec(),
                fence_value(EPOCH_MS, NODE.0),
                Cond::Absent
            ),
        ])
    );
    let started = Instant::now();
    let next = registered(registry.register(&registration(None)).await);
    assert_eq!(started.elapsed(), Duration::ZERO, "a restart does not wait");
    assert_eq!(next.broker.run, RunId(43));
    assert_eq!(
        fake.submits().last().map(Vec::len),
        Some(3),
        "nothing to fence"
    );
}

#[tokio::test(start_paused = true)]
async fn brokers_lists_every_record_with_its_version() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"b/3", &broker_value(41, 7));
    fake.put(b"b/12", &broker_value(44, 8));
    fake.put(b"bz", b"not a broker");
    let listed = Registry::new(kv.clone()).brokers().await.unwrap();
    let seen: Vec<(i32, u64, u64, Version)> = listed
        .iter()
        .map(|r| {
            (
                r.broker.node_id.0,
                r.broker.run.0,
                r.broker.heartbeat_ms,
                r.version,
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            (12, 44, 8, version(&fake, b"b/12")),
            (3, 41, 7, version(&fake, b"b/3")),
        ]
    );
    assert_eq!(listed[1].broker.zone, Some(Zone::from(ZONE)));
    fake.put(b"b/x", &broker_value(45, 9));
    let outcome = Registry::new(kv).brokers().await;
    let Err(StoreError::Corrupt { .. }) = outcome else {
        panic!("a node id that is not a number must be corrupt, got {outcome:?}");
    };
}

/// A run record of run 9 that has reserved `reserved` file numbers and whose first two files were
/// collected.
fn run_record(reserved: u64) -> Vec<u8> {
    let record = RunValue {
        node_id: 3,
        host: "h".to_owned(),
        port: 9092,
        started_ms: 5,
        reserved,
        collected: 2,
        swept_ms: None,
    };
    record.encode_to_vec()
}

#[tokio::test(start_paused = true)]
async fn reserving_raises_the_run_record_and_checks_the_fence() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"r/9", &run_record(0));
    let registry = Registry::new(kv);
    assert_eq!(registry.reserve(RunId(9), 64).await.unwrap(), 1..65);
    let first = fake.version(b"r/9").unwrap();
    assert_eq!(registry.reserve(RunId(9), 64).await.unwrap(), 65..129);
    assert_eq!(fake.value(b"r/9"), Some(run_record(128)));
    let submits = fake.submits();
    let expected = vec![
        put(b"r/9".to_vec(), run_record(128), Cond::Version(first)),
        check(b"f/9".to_vec(), Cond::Absent),
    ];
    assert_eq!(submits.last(), Some(&expected));
}

#[tokio::test(start_paused = true)]
async fn a_fenced_run_reserves_nothing() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"r/9", &run_record(64));
    fake.put(b"f/9", b"x");
    let reserved = Registry::new(kv).reserve(RunId(9), 64).await;
    let Err(ReserveError::Fenced) = reserved else {
        panic!("expected Fenced, got {reserved:?}");
    };
    assert_eq!(fake.value(b"r/9"), Some(run_record(64)));
}

#[tokio::test(start_paused = true)]
async fn a_reservation_whose_answer_was_lost_is_settled_by_reading_again() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"r/9", &run_record(64));
    fake.script([Step::Forget]);
    let registry = Registry::new(kv);
    assert_eq!(registry.reserve(RunId(9), 64).await.unwrap(), 65..129);
    assert_eq!(fake.value(b"r/9"), Some(run_record(128)), "raised once");
}

#[tokio::test(start_paused = true)]
async fn a_run_whose_record_is_gone_was_fenced() {
    let (_fake, kv) = start(RETRY_FOR);
    let reserved = Registry::new(kv).reserve(RunId(9), 64).await;
    let Err(ReserveError::Fenced) = reserved else {
        panic!("expected Fenced, got {reserved:?}");
    };
}
