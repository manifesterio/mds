//! Named scenarios, each with a fixed seed, for the faults that random seeds reach only now and
//! then. Each must run clean and take the path it is named for.
use manifester_cluster_sim::world::REQUEST_MEMORY;
use manifester_cluster_sim::{
    Action, Answer, Bugs, Layout, Op, Planned, Producer, Run, Scripted, Timed, World, check_all,
};
use mds_kafka_broker_core::ids::{NodeId, Zone};

const SEED: u64 = 7;
const DUPLICATE: i16 = 46;

/// Zones `az1`, `az2`, ... with `brokers` brokers each.
fn layout(brokers: &[u8]) -> Layout {
    let zones = (1..)
        .zip(brokers)
        .map(|(i, n)| (Zone::from(format!("az{i}").as_str()), *n));
    Layout {
        zones: zones.collect(),
        replicas: 3,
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
fn producer(
    index: usize,
    every_ms: u64,
    until_ms: u64,
    topics: &[&str],
    elsewhere: u64,
) -> Producer {
    let times = (2_000..until_ms).step_by(usize::try_from(every_ms).unwrap());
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

fn at(at_ms: u64, action: Action) -> Timed {
    Timed { at_ms, action }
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
    let run = planted(Bugs::default(), layout, script, producers, plan, run_ms);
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
    let world = World::new(SEED, layout, bugs);
    world
        .run(script, producers, plan, run_ms)
        .unwrap_or_else(|e| panic!("the run failed: {e}"))
}

/// Node 1, whose only producer is not idempotent, loses its heartbeats from 5 s to 19 s while
/// its commits reach pulicat 4 s late: its run ends, the next run fences it, and the last commit
/// of the fenced run arrives after the fence.
#[must_use]
pub fn heartbeats_lost(bugs: Bugs) -> Run {
    let mut unnumbered = producer(0, 100, 25_000, &["t0"], 0);
    (unnumbered.idempotent, unnumbered.acks) = (false, 1);
    let plan = [
        at(5_000, Action::LoseHeartbeats(NodeId(1))),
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

fn count(run: &Run, name: &str) -> u64 {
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
