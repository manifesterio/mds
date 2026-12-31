//! Named scenarios, each with a fixed seed, for the faults that random seeds reach only now and
//! then. Each must run clean and take the path it is named for.
use manifester_cluster_sim::world::{FETCH_MEMORY, REQUEST_MEMORY};
use manifester_cluster_sim::{
    Action, Answer, Bugs, CommitOffset, Consumer, Event, FetchedOffset, Layout, Op, Planned,
    Producer, Run, Scripted, Timed, World, Write, check_all,
};
use mds_kafka_broker_core::ids::{GroupNum, NodeId, TopicNum, TopicPartition, Zone};
use mds_kafka_broker_core::retention::Retention;

const SEED: u64 = 7;
const DUPLICATE: i16 = 46;

/// Zones `az1`, `az2`, ... with `brokers` brokers each.
#[must_use]
pub fn layout(brokers: &[u8]) -> Layout {
    let zones = (1..)
        .zip(brokers)
        .map(|(i, n)| (Zone::from(format!("az{i}").as_str()), *n));
    Layout {
        zones: zones.collect(),
        replicas: 3,
        group_replicas: 3,
    }
}

/// Client 0 creates each of `names` with 2 partitions through node 1 at 1 s, and deletes those
/// of `deletes` at their times.
fn script(names: &[&str], deletes: &[(u64, &str)]) -> Vec<Scripted> {
    let step = |at_ms: u64, op: Op| Scripted {
        at_ms,
        client: 0,
        zone: None,
        connect_to: NodeId(1),
        op,
        by_id: false,
    };
    let creates = names.iter().map(|name| {
        let op = Op::Create {
            name: (*name).to_owned(),
            partitions: 2,
            retention: None,
        };
        step(1_000, op)
    });
    let deletes = deletes.iter().map(|(at_ms, name)| {
        let op = Op::Delete {
            name: (*name).to_owned(),
        };
        step(*at_ms, op)
    });
    creates.chain(deletes).collect()
}

/// An idempotent producer of zone `az1` that sends a batch of 2 records of 512 bytes every
/// `every_ms` from 2 s until `until_ms`, to each of `topics` in turn, and sends a batch again to
/// another broker `elsewhere` times in a hundred.
#[must_use]
pub fn producer(
    index: usize,
    every_ms: u64,
    until_ms: u64,
    topics: &[&str],
    elsewhere: u64,
) -> Producer {
    let times = (2_000..until_ms).step_by(usize::try_from(every_ms).unwrap_or(1));
    let batches = times
        .zip(topics.iter().cycle())
        .zip(0..)
        .map(|((at_ms, topic), key)| Planned {
            at_ms,
            topic: (*topic).to_owned(),
            key,
            records: 2,
            value_bytes: 512,
        });
    Producer {
        index,
        zone: Some(Zone::from("az1")),
        bootstrap: vec![NodeId(1), NodeId(2)],
        idempotent: true,
        acks: -1,
        elsewhere,
        batches: batches.collect(),
        stalls: Vec::new(),
        until_ms,
    }
}

#[must_use]
pub fn at(at_ms: u64, action: Action) -> Timed {
    Timed { at_ms, action }
}

/// A consumer of zone `zone` that reads every partition of `topics` from `from_ms` until
/// `until_ms`, from a broker of its zone.
fn consumer(index: usize, zone: &str, topics: &[&str], from_ms: u64, until_ms: u64) -> Consumer {
    Consumer {
        index,
        zone: Some(Zone::from(zone)),
        bootstrap: vec![NodeId(1), NodeId(2)],
        topics: topics.iter().map(|t| (*t).to_owned()).collect(),
        stalls: Vec::new(),
        from_ms,
        until_ms,
        elsewhere: 0,
        group: None,
    }
}

/// Runs a scenario with no bug planted and checks that it is clean.
#[track_caller]
fn clean(
    layout: Layout,
    script: &[Scripted],
    producers: &[Producer],
    plan: &[Timed],
    run_ms: u64,
) -> Run {
    clean_reading(layout, script, (producers, &[]), plan, run_ms)
}

/// Runs a scenario with consumers and no bug planted and checks that it is clean.
///
/// # Panics
/// When a checker finds a violation.
#[track_caller]
#[must_use]
pub fn clean_reading(
    layout: Layout,
    script: &[Scripted],
    clients: (&[Producer], &[Consumer]),
    plan: &[Timed],
    run_ms: u64,
) -> Run {
    let run = planted_reading(Bugs::default(), layout, script, clients, plan, run_ms);
    let violations = check_all(&run.history);
    assert!(violations.is_empty(), "{violations:#?}");
    run
}

#[track_caller]
fn planted(
    bugs: Bugs,
    layout: Layout,
    script: &[Scripted],
    producers: &[Producer],
    plan: &[Timed],
    run_ms: u64,
) -> Run {
    planted_reading(bugs, layout, script, (producers, &[]), plan, run_ms)
}

#[track_caller]
fn planted_reading(
    bugs: Bugs,
    layout: Layout,
    script: &[Scripted],
    (producers, consumers): (&[Producer], &[Consumer]),
    plan: &[Timed],
    run_ms: u64,
) -> Run {
    let world = World::new(SEED, layout, bugs);
    world
        .run(script, producers, consumers, plan, run_ms)
        .unwrap_or_else(|e| panic!("the run failed: {e}"))
}

/// Node 1, whose only producer is not idempotent, loses its heartbeats from 6 s to 19 s while
/// its commits reach pulicat 4 s late: its run ends, the next run fences it, and the last commit
/// of the fenced run arrives after the fence.
#[must_use]
pub fn heartbeats_lost(bugs: Bugs) -> Run {
    let mut unnumbered = producer(0, 100, 25_000, &["t0"], 0);
    (unnumbered.idempotent, unnumbered.acks) = (false, 1);
    let plan = [
        at(6_000, Action::LoseHeartbeats(NodeId(1))),
        at(19_000, Action::KeepHeartbeats(NodeId(1))),
        at(25_000, Action::Heal),
    ];
    planted(
        bugs,
        layout(&[1, 1]),
        &script(&["t0"], &[]),
        &[unnumbered],
        &plan,
        35_000,
    )
}

#[must_use]
pub fn count(run: &Run, name: &str) -> u64 {
    run.counters.get(name).copied().unwrap_or(0)
}

/// The produce calls of `run` answered `error_code` by `node`, started at or after `from_ms`.
fn answered(run: &Run, node: i32, error_code: i16, from_ms: u64) -> usize {
    let events = run.history.events.iter().filter(|e| {
        e.broker == NodeId(node)
            && e.start_ms >= from_ms
            && matches!(e.op, Op::Produce { .. })
            && matches!(e.answer, Answer::Produced { error_code: code, .. } if code == error_code)
    });
    events.count()
}

#[test]
fn a_batch_sent_again_through_another_broker_after_its_commit_is_a_duplicate() {
    let producers = [producer(0, 100, 25_000, &["t0"], 100)];
    let plan = [
        at(5_000, Action::CrashAfterCommit(NodeId(1))),
        at(20_000, Action::Heal),
    ];
    let run = clean(
        layout(&[1, 1]),
        &script(&["t0"], &[]),
        &producers,
        &plan,
        35_000,
    );
    assert!(
        answered(&run, 2, DUPLICATE, 5_000) > 0,
        "no batch was answered DUPLICATE_SEQUENCE_NUMBER by node 2: {:#?}",
        run.counters
    );
}

#[test]
fn a_broker_whose_put_stalls_loses_its_producer_and_commits_nothing_of_it_when_it_wakes() {
    let mut unnumbered = producer(1, 100, 25_000, &["t0"], 0);
    (unnumbered.idempotent, unnumbered.acks) = (false, 1);
    let producers = [producer(0, 200, 25_000, &["t0"], 100), unnumbered];
    let plan = [
        at(5_000, Action::HoldPuts(NodeId(1))),
        at(12_000, Action::ReleasePuts(NodeId(1))),
        at(20_000, Action::Heal),
    ];
    let run = clean(
        layout(&[1, 1]),
        &script(&["t0"], &[]),
        &producers,
        &plan,
        35_000,
    );
    assert!(
        count(&run, "commit.repeated_after_producer_moved") > 0,
        "node 1 did not commit its file again after node 2 took the producer: {:#?}",
        run.counters
    );
}

#[test]
fn a_file_with_a_topic_deleted_before_its_commit_is_committed_without_it() {
    let producers = [producer(0, 50, 20_000, &["t0", "t1"], 0)];
    let plan = [
        at(6_000, Action::HoldPuts(NodeId(1))),
        at(8_000, Action::ReleasePuts(NodeId(1))),
        at(15_000, Action::Heal),
    ];
    let script = script(&["t0", "t1"], &[(7_000, "t0")]);
    let run = clean(layout(&[1, 1]), &script, &producers, &plan, 30_000);
    assert!(
        count(&run, "commit.repeated_without_deleted_topic") > 0,
        "no file was committed again without its deleted topic: {:#?}",
        run.counters
    );
}

#[test]
fn produces_are_stored_again_once_s3_takes_puts_after_refusing_them_for_30_s() {
    let mut unnumbered = producer(1, 300, 65_000, &["t1"], 10);
    (unnumbered.idempotent, unnumbered.acks, unnumbered.zone) = (false, 1, Some(Zone::from("az2")));
    let mut producers = [producer(0, 300, 65_000, &["t0"], 10), unnumbered];
    for p in &mut producers {
        p.bootstrap.push(NodeId(3));
    }
    let plan = [
        at(5_000, Action::RefusePuts),
        at(35_000, Action::TakePuts),
        at(35_000, Action::Heal),
    ];
    let run = clean(
        layout(&[1, 1, 1]),
        &script(&["t0", "t1"], &[]),
        &producers,
        &plan,
        75_000,
    );
    assert!(
        count(&run, "s3.file_refused") > 0,
        "no file was given up while S3 refused puts: {:#?}",
        run.counters
    );
    let acknowledged: usize = (1..=3).map(|node| answered(&run, node, 0, 40_000)).sum();
    assert!(
        acknowledged > 50,
        "only {acknowledged} batches acknowledged after S3 came back"
    );
}

#[test]
fn three_loaded_brokers_that_drop_to_one_hold_no_more_than_their_limit_and_answer_after_the_return()
{
    let producers: Vec<Producer> = (0..4)
        .map(|index| {
            let mut p = producer(index, 40, 60_000, &["t0", "t1"], 10);
            p.zone = Some(Zone::from(format!("az{}", index % 3 + 1).as_str()));
            p.bootstrap.push(NodeId(3));
            for batch in &mut p.batches {
                (batch.records, batch.value_bytes) = (3, 1024);
            }
            p
        })
        .collect();
    let plan = [
        at(10_000, Action::CrashBroker(NodeId(2))),
        at(10_000, Action::CrashBroker(NodeId(3))),
        at(30_000, Action::Heal),
    ];
    let run = clean(
        layout(&[1, 1, 1]),
        &script(&["t0", "t1"], &[]),
        &producers,
        &plan,
        75_000,
    );
    let most = run
        .history
        .held_bytes
        .iter()
        .filter(|(node, _, _)| *node == NodeId(1))
        .map(|(_, _, bytes)| *bytes)
        .max()
        .unwrap_or(0);
    assert!(
        most * 2 >= REQUEST_MEMORY,
        "node 1 held at most {most} bytes, not near its limit of {REQUEST_MEMORY}"
    );
    assert!(
        count(&run, "gate.closed_then_opened") > 0,
        "the gate of node 1 never filled and emptied: {:#?}",
        run.counters
    );
    let acknowledged: usize = (1..=3).map(|node| answered(&run, node, 0, 50_000)).sum();
    assert!(
        acknowledged > 100,
        "only {acknowledged} batches acknowledged after the return"
    );
}

#[test]
fn a_run_that_loses_its_heartbeats_commits_nothing_once_fenced() {
    let run = heartbeats_lost(Bugs::default());
    let violations = check_all(&run.history);
    assert!(violations.is_empty(), "{violations:#?}");
    assert!(
        count(&run, "proxy.late_commits") > 1,
        "node 1 sent no commit late: {:#?}",
        run.counters
    );
}

/// A producer in zone `zone` of records of 1 KiB, three to a batch, every `every_ms` until
/// `until_ms`, to `t0`, through a broker of its zone.
fn heavy_producer(index: usize, zone: &str, every_ms: u64, until_ms: u64) -> Producer {
    let mut p = producer(index, every_ms, until_ms, &["t0"], 0);
    p.zone = Some(Zone::from(zone));
    for batch in &mut p.batches {
        (batch.records, batch.value_bytes) = (3, 1024);
    }
    p
}

/// Three consumers of the only broker, from 6 s: the first two read no answer from 8 s for 12 s,
/// the third reads on. A heavy producer has stored more than the fetch limit by then.
#[must_use]
pub fn reading_stopped(bugs: Bugs) -> Run {
    let mut producers = [heavy_producer(0, "az1", 40, 30_000)];
    producers[0].bootstrap = vec![NodeId(1)];
    let mut consumers: Vec<Consumer> = (0..3)
        .map(|i| consumer(i, "az1", &["t0"], 6_000, 55_000))
        .collect();
    for c in &mut consumers {
        c.bootstrap = vec![NodeId(1)];
    }
    consumers[0].stalls = vec![8_000];
    consumers[1].stalls = vec![8_000];
    let plan = [at(25_000, Action::Heal)];
    planted_reading(
        bugs,
        layout(&[1]),
        &script(&["t0"], &[]),
        (&producers, &consumers),
        &plan,
        60_000,
    )
}

/// What a consumer read of one partition without an error, in the order it read it: the base
/// offset of each batch and the offset after its records.
type Batches = Vec<(i64, i64)>;
type Read = ((String, i32), Batches);

fn read_by(run: &Run, client: usize) -> Vec<Read> {
    let mut found: std::collections::BTreeMap<(String, i32), Batches> =
        std::collections::BTreeMap::new();
    for event in run.history.events.iter().filter(|e| e.client == client) {
        let (Op::Fetch(ask), Answer::Fetched(got)) = (&event.op, &event.answer) else {
            continue;
        };
        if got.error_code != 0 {
            continue;
        }
        let read = found.entry((ask.topic.clone(), ask.partition)).or_default();
        read.extend(
            got.batches
                .iter()
                .map(|b| (b.base_offset, b.base_offset + i64::from(b.records))),
        );
    }
    found.into_iter().collect()
}

#[test]
fn a_consumer_fetches_through_one_broker_what_another_produced_while_it_crashes() {
    let producers = [producer(0, 100, 40_000, &["t0"], 10)];
    let mut reader = consumer(0, "az2", &["t0"], 3_000, 60_000);
    reader.bootstrap = vec![NodeId(2), NodeId(1)];
    let plan = [
        at(10_000, Action::CrashBroker(NodeId(1))),
        at(20_000, Action::RestartBroker(NodeId(1))),
        at(25_000, Action::Heal),
    ];
    let run = clean_reading(
        layout(&[1, 1]),
        &script(&["t0"], &[]),
        (&producers, &[reader]),
        &plan,
        70_000,
    );
    assert!(
        count(&run, "fetch.through_other_broker") > 0,
        "no fetch through node 2 returned a file of node 1: {:#?}",
        run.counters
    );
    assert!(count(&run, "broker.crashes") > 0, "{:#?}", run.counters);
}

#[test]
fn consumers_finish_once_every_get_that_failed_for_30_s_comes_back() {
    let producers = [producer(0, 100, 50_000, &["t0"], 0)];
    let readers = [
        consumer(0, "az2", &["t0"], 3_000, 70_000),
        consumer(1, "az1", &["t0"], 3_000, 70_000),
    ];
    let plan = [
        at(10_000, Action::RefuseGets),
        at(40_000, Action::TakeGets),
        at(40_000, Action::Heal),
    ];
    let run = clean_reading(
        layout(&[1, 1]),
        &script(&["t0"], &[]),
        (&producers, &readers),
        &plan,
        80_000,
    );
    assert!(count(&run, "s3.refused_gets") > 0, "{:#?}", run.counters);
    assert!(
        count(&run, "fetch.storage_error_after_failed_get") > 0,
        "no fetch was answered KAFKA_STORAGE_ERROR after a failed GET: {:#?}",
        run.counters
    );
}

#[test]
fn a_consumer_at_the_end_loses_and_repeats_nothing_across_a_broker_restart() {
    let producers = [producer(0, 300, 60_000, &["t0"], 0)];
    let mut reader = consumer(0, "az2", &["t0"], 3_000, 70_000);
    reader.bootstrap = vec![NodeId(2)];
    let plan = [
        at(20_000, Action::BounceBroker(NodeId(2))),
        at(30_000, Action::Heal),
    ];
    let run = clean_reading(
        layout(&[1, 1]),
        &script(&["t0"], &[]),
        (&producers, &[reader]),
        &plan,
        80_000,
    );
    let read = read_by(&run, 200);
    assert!(!read.is_empty(), "the consumer read nothing");
    for (at, batches) in read {
        let mut next = 0;
        for (base, end) in batches {
            assert_eq!(base, next, "{at:?}: a batch at {base} after {next}");
            next = end;
        }
        assert!(next > 50, "{at:?}: read only up to {next}");
    }
    assert!(count(&run, "broker.bounces") > 0, "{:#?}", run.counters);
}

#[test]
fn consumers_that_stop_reading_fill_the_fetch_limit_are_closed_and_the_others_finish() {
    let run = reading_stopped(Bugs::default());
    let violations = check_all(&run.history);
    assert!(violations.is_empty(), "{violations:#?}");
    assert!(
        count(&run, "consume.closed_by_broker") > 0,
        "the broker closed no consumer: {:#?}",
        run.counters
    );
    assert!(
        count(&run, "gate.fetch_closed_then_opened") > 0,
        "the fetch gate never filled and emptied: {:#?}",
        run.counters
    );
    let most = run
        .history
        .fetch_held_bytes
        .iter()
        .map(|(_, _, bytes)| *bytes)
        .max()
        .unwrap_or(0);
    assert!(
        most * 2 >= FETCH_MEMORY,
        "the broker held at most {most} bytes of answers, not near its limit of {FETCH_MEMORY}"
    );
    let read = read_by(&run, 202);
    assert!(
        read.iter().any(|(_, batches)| batches.len() > 100),
        "the consumer that read on read too little: {read:?}"
    );
}

#[test]
fn consumers_keep_reading_while_three_brokers_drop_to_one_and_return() {
    let producers = [
        heavy_producer(0, "az1", 100, 50_000),
        heavy_producer(1, "az2", 100, 50_000),
    ];
    let mut readers: Vec<Consumer> = (0..3)
        .map(|i| {
            let zone = format!("az{}", i + 1);
            consumer(i, &zone, &["t0"], 3_000, 70_000)
        })
        .collect();
    for reader in &mut readers {
        reader.bootstrap = vec![NodeId(1), NodeId(2), NodeId(3)];
        reader.elsewhere = 10;
    }
    let plan = [
        at(10_000, Action::CrashBroker(NodeId(2))),
        at(10_000, Action::CrashBroker(NodeId(3))),
        at(30_000, Action::Heal),
    ];
    let run = clean_reading(
        layout(&[1, 1, 1]),
        &script(&["t0"], &[]),
        (&producers, &readers),
        &plan,
        80_000,
    );
    for client in 200..203 {
        let read = read_by(&run, client);
        assert!(
            read.iter().any(|(_, batches)| batches.len() > 100),
            "consumer {client} read too little: {read:?}"
        );
    }
}

/// A step of scripted client `client` at `at_ms`, which connects to `node`.
#[must_use]
pub fn step(client: usize, node: NodeId, at_ms: u64, op: Op) -> Scripted {
    Scripted {
        at_ms,
        client,
        zone: None,
        connect_to: node,
        op,
        by_id: false,
    }
}

#[must_use]
pub fn find(group: &str) -> Op {
    Op::FindCoordinator {
        group: group.to_owned(),
    }
}

/// The commit of a simple consumer: generation -1 and no member.
#[must_use]
pub fn commit(group: &str, topic: &str, offset: i64) -> Op {
    Op::OffsetCommit {
        group: group.to_owned(),
        member_id: String::new(),
        instance_id: None,
        generation: -1,
        offsets: vec![CommitOffset {
            topic: topic.to_owned(),
            partition: 0,
            offset,
        }],
    }
}

#[must_use]
pub fn fetch_offsets(group: &str) -> Op {
    Op::OffsetFetch {
        group: group.to_owned(),
        partitions: None,
        require_stable: false,
    }
}

/// Whether the answer says every offset of a commit was stored.
#[must_use]
pub fn stored(event: &Event) -> bool {
    matches!(&event.answer, Answer::GroupCodes { error_code: 0, codes }
        if !codes.is_empty() && codes.iter().all(|code| *code == 0))
}

/// The events of `run` whose request `op` matches, in the order they started.
#[must_use]
pub fn events_of(run: &Run, op: impl Fn(&Op) -> bool) -> Vec<&Event> {
    run.history.events.iter().filter(|e| op(&e.op)).collect()
}

/// The first group of `groups` that the broker of `node` coordinates when nothing disturbs the
/// cluster of two brokers, found by asking at 6 s.
fn group_of(node: NodeId, groups: &[&str]) -> String {
    let steps: Vec<Scripted> = (1..)
        .zip(groups)
        .map(|(client, group)| step(client, NodeId(1), 6_000, find(group)))
        .collect();
    let run = clean(
        layout(&[1, 1]),
        &steps,
        &[],
        &[at(9_000, Action::Heal)],
        12_000,
    );
    let asked = events_of(&run, |op| matches!(op, Op::FindCoordinator { .. }));
    asked
        .iter()
        .find_map(|e| match (&e.op, &e.answer) {
            (
                Op::FindCoordinator { group },
                Answer::Coordinator {
                    node: n,
                    error_code: 0,
                },
            ) if *n == node => Some(group.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no group of {groups:?} is coordinated by node {}", node.0))
}

/// The writes of the `groups` table's commits, in log order.
#[must_use]
pub fn group_writes(run: &Run) -> Vec<&Write> {
    run.history
        .group_commits
        .iter()
        .flat_map(|c| &c.writes)
        .collect()
}

/// The nodes that wrote the fence of a group, in log order. A node that writes it again right
/// after itself, as it does each time a retention pass loads the group, counts once.
#[must_use]
pub fn fence_owners(run: &Run) -> Vec<NodeId> {
    let fences = group_writes(run).into_iter().filter_map(|w| match w {
        Write::GroupFence {
            owner: Some((node, _)),
            ..
        } => Some(*node),
        _ => None,
    });
    let mut owners: Vec<NodeId> = fences.collect();
    owners.dedup();
    owners
}

#[test]
fn the_limits_of_a_create_are_in_the_record_of_the_topic_and_of_its_delete() {
    let (ms, bytes) = (Some(9_000), Some(4_096));
    let retention = Some(Retention { ms, bytes });
    let name = "short".to_owned();
    let create = Op::Create {
        name: name.clone(),
        partitions: 1,
        retention,
    };
    let steps = [
        step(0, NodeId(1), 1_000, create),
        step(0, NodeId(1), 3_000, Op::Delete { name }),
    ];
    let run = clean(layout(&[1]), &steps, &[], &[at(4_000, Action::Heal)], 6_000);
    let writes = run.history.commits.iter().flat_map(|c| &c.writes);
    let topics = writes.filter_map(|w| match w {
        Write::Topic { topic, .. } | Write::Deleted { topic, .. } => topic.as_ref(),
        _ => None,
    });
    let limits: Vec<Option<Retention>> = topics.map(|t| t.retention).collect();
    assert_eq!(limits, [retention, retention]);
}

#[test]
fn a_simple_consumers_commit_is_read_back_through_the_coordinator_and_the_table_holds_it() {
    let mut steps = script(&["t0"], &[]);
    steps.extend([
        step(1, NodeId(1), 6_000, find("g0")),
        step(1, NodeId(1), 6_500, commit("g0", "t0", 42)),
        step(1, NodeId(2), 8_000, find("g0")),
        step(1, NodeId(2), 8_500, fetch_offsets("g0")),
        step(
            1,
            NodeId(2),
            9_000,
            Op::DescribeGroups {
                groups: vec!["g0".to_owned()],
            },
        ),
    ]);
    let run = clean(
        layout(&[1, 1]),
        &steps,
        &[],
        &[at(12_000, Action::Heal)],
        15_000,
    );
    let committed = events_of(&run, |op| matches!(op, Op::OffsetCommit { .. }));
    assert!(
        stored(committed[0]),
        "the commit was not stored: {:?}",
        committed[0]
    );
    let owner = committed[0].broker;
    let read = events_of(&run, |op| matches!(op, Op::OffsetFetch { .. }));
    let want = FetchedOffset {
        topic: "t0".to_owned(),
        partition: 0,
        offset: 42,
        error_code: 0,
    };
    assert_eq!(read[0].broker, owner);
    assert!(
        matches!(&read[0].answer, Answer::OffsetsFetched { error_code: 0, offsets } if offsets == &[want]),
        "the offset was not read back: {:?}",
        read[0]
    );
    let described = events_of(&run, |op| matches!(op, Op::DescribeGroups { .. }));
    assert!(
        matches!(&described[0].answer, Answer::Described(groups)
            if groups.len() == 1 && groups[0].error_code == 0 && groups[0].state == "Empty"),
        "the group was not described as empty: {:?}",
        described[0]
    );
    let writes = group_writes(&run);
    let num = GroupNum(1);
    let has = |found: &dyn Fn(&&Write) -> bool| writes.iter().any(found);
    assert!(has(&|w| matches!(w, Write::GroupCounter(1))), "{writes:#?}");
    assert!(
        has(&|w| matches!(w, Write::GroupName { name, num: Some(n) } if name == "g0" && *n == num)),
        "{writes:#?}"
    );
    assert!(
        has(
            &|w| matches!(w, Write::Group { num: n, group: Some((name, _)) } if *n == num && name == "g0")
        ),
        "{writes:#?}"
    );
    assert_eq!(fence_owners(&run), [owner], "{writes:#?}");
    assert!(
        has(
            &|w| matches!(w, Write::GroupOffset { num: n, at: TopicPartition { topic: TopicNum(_), partition: 0 }, offset: Some(o) }
            if *n == num && o.offset == 42)
        ),
        "{writes:#?}"
    );
    assert!(count(&run, "groups.commit_written") > 0);
}

#[test]
fn a_commit_is_read_back_through_the_new_coordinator_after_the_old_one_crashes() {
    let owner = NodeId(1);
    let group = group_of(owner, &["g0", "g1", "g2", "g3"]);
    let survivor = NodeId(2);
    let mut steps = script(&["t0"], &[]);
    steps.extend([
        step(1, survivor, 6_000, find(&group)),
        step(1, survivor, 6_500, commit(&group, "t0", 42)),
        step(1, survivor, 30_000, find(&group)),
        step(1, survivor, 30_500, fetch_offsets(&group)),
    ]);
    let plan = [
        at(9_000, Action::CrashBroker(owner)),
        at(38_000, Action::Heal),
    ];
    let run = clean(layout(&[1, 1]), &steps, &[], &plan, 45_000);
    let read = events_of(&run, |op| matches!(op, Op::OffsetFetch { .. }));
    assert_eq!(read[0].broker, survivor, "{:?}", read[0]);
    assert!(
        matches!(&read[0].answer, Answer::OffsetsFetched { error_code: 0, offsets }
            if offsets.len() == 1 && offsets[0].offset == 42),
        "the offset was not read back through the new coordinator: {:?}",
        read[0]
    );
    assert_eq!(
        fence_owners(&run),
        [owner, survivor],
        "{:#?}",
        group_writes(&run)
    );
    assert!(count(&run, "groups.loaded_by_second_broker") > 0);
}

#[test]
fn a_broker_cut_off_from_the_groups_replicas_serves_produce_and_fetch_but_no_group_request() {
    let group = group_of(NodeId(1), &["g0", "g1", "g2", "g3"]);
    let node = NodeId(1);
    let steps = {
        let mut steps = script(&["t0"], &[]);
        steps.extend([
            step(1, node, 10_000, commit(&group, "t0", 1)),
            step(2, node, 12_000, commit(&group, "t0", 2)),
            step(3, node, 30_000, commit(&group, "t0", 3)),
        ]);
        steps
    };
    let producers = [producer(0, 100, 30_000, &["t0"], 0)];
    let readers = [consumer(0, "az1", &["t0"], 3_000, 30_000)];
    let plan = [
        at(8_000, Action::CutOffGroups(node)),
        at(25_000, Action::ReconnectGroups(node)),
        at(35_000, Action::Heal),
    ];
    let run = clean_reading(
        layout(&[1, 1]),
        &steps,
        (&producers, &readers),
        &plan,
        40_000,
    );
    let cut = 9_000..24_000;
    let produced = run.history.events.iter().filter(|e| {
        e.broker == node
            && cut.contains(&e.start_ms)
            && matches!(e.answer, Answer::Produced { error_code: 0, .. })
    });
    assert!(
        produced.count() > 0,
        "node 1 acknowledged no produce while it was cut off from the groups replicas"
    );
    let fetched = run.history.events.iter().filter(|e| {
        e.broker == node
            && cut.contains(&e.start_ms)
            && matches!(&e.answer, Answer::Fetched(f) if f.error_code == 0 && !f.batches.is_empty())
    });
    assert!(
        fetched.count() > 0,
        "node 1 fetched no records while it was cut off"
    );
    let commits = events_of(&run, |op| matches!(op, Op::OffsetCommit { .. }));
    for event in &commits {
        let offset = match &event.op {
            Op::OffsetCommit { offsets, .. } => offsets[0].offset,
            _ => 0,
        };
        if offset < 3 {
            assert!(
                !stored(event) || event.end_ms >= 25_000,
                "a commit was stored through the cut link at {} ms: {event:?}",
                event.end_ms
            );
        } else {
            assert!(
                stored(event),
                "the commit after the link came back failed: {event:?}"
            );
        }
    }
    assert!(count(&run, "groups.cutoffs") > 0);
}

#[test]
fn commits_are_stored_while_one_groups_replica_is_down() {
    let mut steps = script(&["t0"], &[]);
    steps.extend([
        step(1, NodeId(1), 6_000, find("g0")),
        step(1, NodeId(1), 12_000, commit("g0", "t0", 1)),
        step(1, NodeId(1), 14_000, commit("g0", "t0", 2)),
        step(1, NodeId(1), 16_000, fetch_offsets("g0")),
    ]);
    let plan = [
        at(5_000, Action::CrashGroupReplica(0)),
        at(30_000, Action::RestartGroupReplica(0)),
        at(32_000, Action::Heal),
    ];
    let run = clean(layout(&[1, 1]), &steps, &[], &plan, 40_000);
    let commits = events_of(&run, |op| matches!(op, Op::OffsetCommit { .. }));
    assert_eq!(commits.len(), 2);
    for event in commits {
        assert!(
            stored(event),
            "a commit failed with a replica down: {event:?}"
        );
    }
    let read = events_of(&run, |op| matches!(op, Op::OffsetFetch { .. }));
    assert!(
        matches!(&read[0].answer, Answer::OffsetsFetched { error_code: 0, offsets }
            if offsets.len() == 1 && offsets[0].offset == 2),
        "{:?}",
        read[0]
    );
    assert_eq!(count(&run, "groups.replica_crashes"), 1);
}
