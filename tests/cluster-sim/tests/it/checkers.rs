//! Small hand-made histories that each checker must accept or refuse.
use manifester_cluster_sim::table::membership;
use manifester_cluster_sim::{
    Answer, Commit, Event, History, MembershipChange, Op, PartitionAnswer, RunRecord, TopicAnswer,
    TopicRecord, Violation, Write, catalog_consistent, dead_brokers_are_left_out,
    deleted_topics_stay_deleted, metadata_answers_the_clients_zone, no_unknown_server_errors,
    one_create_wins, one_unfenced_run_per_node, partitions_only_grow, producer_ids_are_unique,
    topic_numbers_never_reused,
};
use mds_kafka_broker_core::ids::{NodeId, RunId, TopicNum, Zone};

const A: [u8; 16] = [0xa; 16];
const B: [u8; 16] = [0xb; 16];
const UNKNOWN_TOPIC: i16 = 3;
const EXISTS: i16 = 36;
const INVALID_PARTITIONS: i16 = 37;
const UNKNOWN_SERVER_ERROR: i16 = -1;
const TIMED_OUT: i16 = 7;

fn record(name: &str, id: [u8; 16], partitions: u32) -> TopicRecord {
    TopicRecord {
        name: name.to_owned(),
        topic_id: id,
        partitions,
        retention: None,
    }
}

fn commit(pos: u64, sent_ms: u64, seen_ms: u64, writes: Vec<Write>) -> Commit {
    Commit {
        pos,
        sent_ms,
        seen_ms: Some(seen_ms),
        writes,
        sender: None,
    }
}

fn create(num: u64, name: &str, id: [u8; 16], partitions: u32) -> Vec<Write> {
    let num = TopicNum(num);
    vec![
        Write::Counter(num.0),
        Write::Name {
            name: name.to_owned(),
            num: Some(num),
        },
        Write::Id {
            topic_id: id,
            num: Some(num),
        },
        Write::Topic {
            num,
            topic: Some(record(name, id, partitions)),
        },
    ]
}

fn delete(num: u64, name: &str, id: [u8; 16], partitions: u32) -> Vec<Write> {
    let num = TopicNum(num);
    vec![
        Write::Name {
            name: name.to_owned(),
            num: None,
        },
        Write::Id {
            topic_id: id,
            num: None,
        },
        Write::Topic { num, topic: None },
        Write::Deleted {
            num,
            topic: Some(record(name, id, partitions)),
        },
    ]
}

fn grow(num: u64, name: &str, id: [u8; 16], partitions: u32) -> Vec<Write> {
    vec![Write::Topic {
        num: TopicNum(num),
        topic: Some(record(name, id, partitions)),
    }]
}

fn event(client: usize, start_ms: u64, end_ms: u64, op: Op, answer: Answer) -> Event {
    Event {
        client,
        broker: NodeId(1),
        run: Some(RunId(1)),
        zone: None,
        start_ms,
        end_ms,
        op,
        answer,
    }
}

fn found(name: &str, id: [u8; 16], partitions: i32) -> TopicAnswer {
    TopicAnswer {
        name: name.to_owned(),
        topic_id: id,
        error_code: 0,
        partitions: (0..partitions)
            .map(|index| PartitionAnswer {
                index,
                broker: NodeId(1),
            })
            .collect(),
    }
}

fn unknown(name: &str) -> TopicAnswer {
    TopicAnswer {
        name: name.to_owned(),
        topic_id: [0; 16],
        error_code: UNKNOWN_TOPIC,
        partitions: Vec::new(),
    }
}

fn metadata(
    client: usize,
    start: u64,
    end: u64,
    names: &[&str],
    topics: Vec<TopicAnswer>,
) -> Event {
    let op = Op::Metadata {
        topics: Some(names.iter().map(|n| (*n).to_owned()).collect()),
        allow_auto_create: false,
    };
    let answer = Answer::Metadata {
        brokers: vec![NodeId(1)],
        controller: NodeId(1),
        topics,
    };
    event(client, start, end, op, answer)
}

fn topic_call(client: usize, start: u64, end: u64, op: Op, error_code: i16, id: [u8; 16]) -> Event {
    let answer = Answer::Topic {
        error_code,
        topic_id: id,
    };
    event(client, start, end, op, answer)
}

fn history(commits: Vec<Commit>, events: Vec<Event>) -> History {
    History {
        commits,
        events,
        ..History::default()
    }
}

#[track_caller]
fn accepts(check: fn(&History) -> Vec<Violation>, history: &History) {
    let found = check(history);
    assert!(found.is_empty(), "expected no violation, got {found:#?}");
}

#[track_caller]
fn refuses(check: fn(&History) -> Vec<Violation>, history: &History, invariant: &str) {
    let found = check(history);
    assert!(
        found.iter().any(|v| v.invariant == invariant),
        "expected a violation of {invariant}, got {found:#?}"
    );
}

#[test]
fn the_catalog_checker_accepts_a_read_of_a_state_the_call_may_have_seen() {
    let commits = vec![commit(3, 100, 120, create(1, "a", A, 2))];
    let events = vec![
        metadata(0, 50, 150, &["a"], vec![unknown("a")]),
        metadata(1, 60, 150, &["a"], vec![found("a", A, 2)]),
        metadata(2, 200, 210, &["a"], vec![found("a", A, 2)]),
    ];
    accepts(catalog_consistent, &history(commits, events));
}

#[test]
fn the_catalog_checker_refuses_a_name_key_that_points_elsewhere() {
    let mut writes = create(1, "a", A, 2);
    writes.push(Write::Topic {
        num: TopicNum(2),
        topic: Some(record("a", B, 1)),
    });
    refuses(
        catalog_consistent,
        &history(vec![commit(1, 10, 20, writes)], Vec::new()),
        "catalog_consistent",
    );
}

#[test]
fn the_catalog_checker_refuses_a_read_that_misses_a_finished_create() {
    let commits = vec![commit(3, 100, 120, create(1, "a", A, 2))];
    let events = vec![metadata(0, 200, 210, &["a"], vec![unknown("a")])];
    refuses(
        catalog_consistent,
        &history(commits, events),
        "catalog_consistent",
    );
}

#[test]
fn the_catalog_checker_refuses_a_read_of_a_topic_created_after_it_ended() {
    let commits = vec![commit(3, 300, 320, create(1, "a", A, 2))];
    let events = vec![metadata(0, 200, 210, &["a"], vec![found("a", A, 2)])];
    refuses(
        catalog_consistent,
        &history(commits, events),
        "catalog_consistent",
    );
}

#[test]
fn the_numbers_checker_accepts_a_recreate_under_a_new_number() {
    let commits = vec![
        commit(1, 10, 20, create(1, "a", A, 1)),
        commit(2, 30, 40, delete(1, "a", A, 1)),
        commit(3, 50, 60, create(2, "a", B, 1)),
    ];
    accepts(topic_numbers_never_reused, &history(commits, Vec::new()));
}

#[test]
fn the_numbers_checker_refuses_a_number_given_twice() {
    let mut again = create(1, "a", B, 1);
    again[0] = Write::Counter(2);
    let commits = vec![
        commit(1, 10, 20, create(1, "a", A, 1)),
        commit(2, 30, 40, delete(1, "a", A, 1)),
        commit(3, 50, 60, again),
    ];
    refuses(
        topic_numbers_never_reused,
        &history(commits, Vec::new()),
        "topic_numbers_never_reused",
    );
}

#[test]
fn the_numbers_checker_refuses_a_counter_that_falls() {
    let commits = vec![
        commit(1, 10, 20, create(2, "a", A, 1)),
        commit(2, 30, 40, vec![Write::Counter(1)]),
    ];
    refuses(
        topic_numbers_never_reused,
        &history(commits, Vec::new()),
        "topic_numbers_never_reused",
    );
}

#[test]
fn the_create_checker_accepts_one_winner_of_a_race() {
    let create_a = || Op::Create {
        name: "a".to_owned(),
        partitions: 1,
        retention: None,
    };
    let commits = vec![commit(2, 100, 110, create(1, "a", A, 1))];
    let events = vec![
        topic_call(0, 90, 130, create_a(), 0, A),
        topic_call(1, 95, 140, create_a(), EXISTS, [0; 16]),
        topic_call(2, 96, 500, create_a(), -1, [0; 16]),
    ];
    accepts(one_create_wins, &history(commits, events));
}

#[test]
fn the_create_checker_refuses_a_create_over_a_live_name() {
    let commits = vec![
        commit(1, 10, 20, create(1, "a", A, 1)),
        commit(2, 30, 40, create(2, "a", B, 1)),
    ];
    refuses(
        one_create_wins,
        &history(commits, Vec::new()),
        "one_create_wins",
    );
}

#[test]
fn the_create_checker_refuses_two_winners_and_a_false_exists() {
    let op = || Op::Create {
        name: "a".to_owned(),
        partitions: 1,
        retention: None,
    };
    let commits = vec![commit(2, 100, 110, create(1, "a", A, 1))];
    let twice = vec![
        topic_call(0, 90, 130, op(), 0, A),
        topic_call(1, 95, 140, op(), 0, A),
    ];
    refuses(
        one_create_wins,
        &history(commits.clone(), twice),
        "one_create_wins",
    );
    let early = vec![topic_call(1, 10, 50, op(), EXISTS, [0; 16])];
    refuses(
        one_create_wins,
        &history(commits.clone(), early),
        "one_create_wins",
    );
    let unmade = vec![topic_call(0, 90, 130, op(), 0, B)];
    refuses(
        one_create_wins,
        &history(commits, unmade),
        "one_create_wins",
    );
}

#[test]
fn the_create_checker_accepts_a_topic_made_by_a_call_that_may_have_made_it() {
    let op = || Op::Create {
        name: "a".to_owned(),
        partitions: 1,
        retention: None,
    };
    let commits = vec![commit(2, 100, 110, create(1, "a", A, 1))];
    let unanswered = Answer::None("timed out".to_owned());
    accepts(
        one_create_wins,
        &history(
            commits.clone(),
            vec![event(0, 90, 30_000, op(), unanswered)],
        ),
    );
    let timed_out = vec![topic_call(0, 90, 130, op(), 7, [0; 16])];
    accepts(one_create_wins, &history(commits.clone(), timed_out));
    let auto = Op::Metadata {
        topics: Some(vec!["a".to_owned()]),
        allow_auto_create: true,
    };
    let answer = Answer::Metadata {
        brokers: vec![NodeId(1)],
        controller: NodeId(1),
        topics: vec![unknown("a")],
    };
    accepts(
        one_create_wins,
        &history(commits, vec![event(0, 90, 130, auto, answer)]),
    );
}

#[test]
fn the_create_checker_refuses_a_topic_made_under_a_refusal() {
    let op = Op::Create {
        name: "a".to_owned(),
        partitions: 1,
        retention: None,
    };
    let commits = vec![commit(2, 100, 110, create(1, "a", A, 1))];
    let refused = vec![topic_call(0, 90, 130, op, -1, [0; 16])];
    refuses(
        one_create_wins,
        &history(commits.clone(), refused),
        "one_create_wins",
    );
    refuses(
        one_create_wins,
        &history(commits, Vec::new()),
        "one_create_wins",
    );
}

#[test]
fn the_partitions_checker_accepts_growth() {
    let commits = vec![
        commit(1, 10, 20, create(1, "a", A, 2)),
        commit(2, 30, 40, grow(1, "a", A, 3)),
    ];
    let events = vec![
        metadata(0, 21, 25, &["a"], vec![found("a", A, 2)]),
        metadata(0, 50, 55, &["a"], vec![found("a", A, 3)]),
        topic_call(
            1,
            60,
            70,
            Op::Grow {
                name: "a".to_owned(),
                partitions: 3,
            },
            INVALID_PARTITIONS,
            [0; 16],
        ),
    ];
    accepts(partitions_only_grow, &history(commits, events));
}

#[test]
fn the_partitions_checker_refuses_a_count_that_falls() {
    let shrink = vec![
        commit(1, 10, 20, create(1, "a", A, 3)),
        commit(2, 30, 40, grow(1, "a", A, 1)),
    ];
    refuses(
        partitions_only_grow,
        &history(shrink, Vec::new()),
        "partitions_only_grow",
    );
    let commits = vec![commit(1, 10, 20, create(1, "a", A, 3))];
    let answers = vec![
        metadata(0, 21, 25, &["a"], vec![found("a", A, 3)]),
        metadata(0, 50, 55, &["a"], vec![found("a", A, 2)]),
    ];
    refuses(
        partitions_only_grow,
        &history(commits.clone(), answers),
        "partitions_only_grow",
    );
    let refused = vec![topic_call(
        1,
        60,
        70,
        Op::Grow {
            name: "a".to_owned(),
            partitions: 4,
        },
        INVALID_PARTITIONS,
        [0; 16],
    )];
    refuses(
        partitions_only_grow,
        &history(commits, refused),
        "partitions_only_grow",
    );
}

#[test]
fn the_delete_checker_accepts_a_delete_and_a_recreate() {
    let commits = vec![
        commit(1, 10, 20, create(1, "a", A, 1)),
        commit(2, 30, 40, delete(1, "a", A, 1)),
        commit(3, 50, 60, create(2, "a", B, 1)),
    ];
    let events = vec![
        topic_call(
            0,
            25,
            45,
            Op::Delete {
                name: "a".to_owned(),
            },
            0,
            A,
        ),
        metadata(1, 70, 80, &["a"], vec![found("a", B, 1)]),
    ];
    accepts(deleted_topics_stay_deleted, &history(commits, events));
}

#[test]
fn the_delete_checker_refuses_a_name_left_behind_and_a_deleted_id_served() {
    let mut writes = delete(1, "a", A, 1);
    writes.remove(0);
    let left = vec![
        commit(1, 10, 20, create(1, "a", A, 1)),
        commit(2, 30, 40, writes),
    ];
    refuses(
        deleted_topics_stay_deleted,
        &history(left, Vec::new()),
        "deleted_topics_stay_deleted",
    );
    let commits = vec![
        commit(1, 10, 20, create(1, "a", A, 1)),
        commit(2, 30, 40, delete(1, "a", A, 1)),
    ];
    let events = vec![
        topic_call(
            0,
            25,
            45,
            Op::Delete {
                name: "a".to_owned(),
            },
            0,
            A,
        ),
        metadata(1, 70, 80, &["a"], vec![found("a", A, 1)]),
    ];
    refuses(
        deleted_topics_stay_deleted,
        &history(commits, events),
        "deleted_topics_stay_deleted",
    );
}

/// An `InitProducerId` of `client` that `broker` answered at `at` with `error_code` and
/// `producer_id`.
fn producer_id(client: usize, broker: i32, at: u64, error_code: i16, producer_id: i64) -> Event {
    let answer = Answer::ProducerId {
        error_code,
        producer_id,
    };
    Event {
        broker: NodeId(broker),
        ..event(client, at, at + 10, Op::InitProducerId, answer)
    }
}

/// A create, a Metadata answer, a coordinator answer and a producer id answer, each answered
/// `error_code`.
fn answered(error_code: i16) -> Vec<Event> {
    let create = Op::Create {
        name: "a".to_owned(),
        partitions: 1,
        retention: None,
    };
    let mut topic = unknown("b");
    topic.error_code = error_code;
    let mut coordinator = owner(2, 1, 100, 1);
    coordinator.answer = Answer::Coordinator {
        node: NodeId(-1),
        error_code,
    };
    vec![
        topic_call(0, 100, 110, create, error_code, [0; 16]),
        metadata(1, 100, 110, &["a", "b"], vec![found("a", A, 1), topic]),
        coordinator,
        producer_id(3, 1, 100, error_code, -1),
    ]
}

#[test]
fn the_server_error_checker_accepts_errors_clients_retry_or_act_on() {
    for error_code in [0, TIMED_OUT, UNKNOWN_TOPIC, EXISTS] {
        accepts(
            no_unknown_server_errors,
            &history(Vec::new(), answered(error_code)),
        );
    }
}

#[test]
fn the_server_error_checker_refuses_unknown_server_error_in_every_kind_of_answer() {
    for event in answered(UNKNOWN_SERVER_ERROR) {
        refuses(
            no_unknown_server_errors,
            &history(Vec::new(), vec![event]),
            "no_unknown_server_errors",
        );
    }
}

#[test]
fn the_producer_id_checker_accepts_ids_given_once_and_errors_without_an_id() {
    let busy = 14;
    let events = vec![
        producer_id(0, 1, 100, 0, 0),
        producer_id(1, 2, 100, 0, 1000),
        producer_id(2, 1, 200, 0, 1),
        producer_id(0, 2, 300, busy, -1),
        producer_id(1, 1, 300, busy, -1),
    ];
    accepts(producer_ids_are_unique, &history(Vec::new(), events));
}

#[test]
fn the_producer_id_checker_refuses_an_id_given_twice_by_two_brokers_or_by_one() {
    for broker in [1, 2] {
        let events = vec![
            producer_id(0, 1, 100, 0, 7),
            producer_id(1, broker, 400, 0, 7),
        ];
        refuses(
            producer_ids_are_unique,
            &history(Vec::new(), events),
            "producer_ids_are_unique",
        );
    }
}

fn register(run: u64, node: i32, heartbeat_ms: u64, fences: Option<u64>) -> Vec<Write> {
    let mut writes = vec![
        Write::Other("runs".to_owned()),
        Write::Run {
            run: RunId(run),
            node: NodeId(node),
            reserved: 0,
            collected: 0,
            swept: false,
        },
        beat(run, node, heartbeat_ms)[0].clone(),
    ];
    if let Some(old) = fences {
        writes.push(Write::Fence {
            run: RunId(old),
            by: NodeId(node),
            fenced_ms: heartbeat_ms,
        });
    }
    writes
}

fn beat(run: u64, node: i32, heartbeat_ms: u64) -> Vec<Write> {
    vec![Write::Broker {
        node: NodeId(node),
        held: Some((RunId(run), heartbeat_ms)),
    }]
}

fn fence_by(run: u64, node: i32, by: i32) -> Vec<Write> {
    vec![
        Write::Fence {
            run: RunId(run),
            by: NodeId(by),
            fenced_ms: 0,
        },
        Write::Broker {
            node: NodeId(node),
            held: None,
        },
    ]
}

fn run_record(run: u64, node: i32, last_answer_ms: Option<u64>) -> RunRecord {
    RunRecord {
        run: RunId(run),
        node: NodeId(node),
        clock_offset_ms: 0,
        last_answer_ms,
        last_write_ms: None,
    }
}

#[test]
fn the_run_checker_accepts_a_run_fenced_after_9_s_that_answers_until_its_own_limit() {
    let commits = vec![
        commit(1, 0, 10, register(1, 1, 0, None)),
        commit(2, 2_000, 2_010, beat(1, 1, 2_000)),
        commit(3, 0, 10, register(2, 2, 0, None)),
        commit(4, 11_100, 11_110, fence_by(1, 1, 2)),
        commit(5, 12_000, 12_010, register(3, 1, 12_000, None)),
    ];
    let mut history = history(commits, Vec::new());
    history.clock_spread_ms = 200;
    history.runs = vec![
        run_record(1, 1, Some(11_000)),
        run_record(2, 2, None),
        run_record(3, 1, None),
    ];
    accepts(one_unfenced_run_per_node, &history);
}

#[test]
fn the_run_checker_refuses_two_unfenced_runs_and_a_late_heartbeat() {
    let commits = vec![
        commit(1, 0, 10, register(1, 1, 0, None)),
        commit(2, 100, 110, register(2, 1, 100, None)),
    ];
    refuses(
        one_unfenced_run_per_node,
        &history(commits, Vec::new()),
        "one_unfenced_run_per_node",
    );
    let commits = vec![
        commit(1, 0, 10, register(1, 1, 0, None)),
        commit(2, 100, 110, register(2, 1, 100, Some(1))),
        commit(3, 200, 210, beat(1, 1, 200)),
    ];
    refuses(
        one_unfenced_run_per_node,
        &history(commits, Vec::new()),
        "one_unfenced_run_per_node",
    );
}

#[test]
fn the_run_checker_refuses_an_answer_past_the_limit_and_an_early_fence() {
    let commits = vec![commit(1, 0, 10, register(1, 1, 1_000, None))];
    let mut late = history(commits, Vec::new());
    late.runs = vec![run_record(1, 1, Some(10_100))];
    refuses(
        one_unfenced_run_per_node,
        &late,
        "one_unfenced_run_per_node",
    );
    let commits = vec![
        commit(1, 0, 10, register(1, 1, 0, None)),
        commit(2, 0, 10, register(2, 2, 0, None)),
        commit(3, 8_900, 8_910, fence_by(1, 1, 2)),
    ];
    let mut early = history(commits, Vec::new());
    early.clock_spread_ms = 200;
    early.runs = vec![run_record(1, 1, None), run_record(2, 2, None)];
    refuses(
        one_unfenced_run_per_node,
        &early,
        "one_unfenced_run_per_node",
    );
}

fn zoned(history: &mut History) {
    history.zones = vec![
        (NodeId(1), Some(Zone::from("az1"))),
        (NodeId(2), Some(Zone::from("az2"))),
        (NodeId(3), Some(Zone::from("az2"))),
    ];
}

fn routed(
    client: usize,
    broker: i32,
    zone: Option<&str>,
    at: u64,
    brokers: &[i32],
    to: i32,
) -> Event {
    let answer = Answer::Metadata {
        brokers: brokers.iter().copied().map(NodeId).collect(),
        controller: NodeId(to),
        topics: vec![found("a", A, 2)]
            .into_iter()
            .map(|mut t| {
                t.partitions.iter_mut().for_each(|p| p.broker = NodeId(to));
                t
            })
            .collect(),
    };
    let op = Op::Metadata {
        topics: None,
        allow_auto_create: false,
    };
    let mut event = event(client, at, at + 10, op, answer);
    event.broker = NodeId(broker);
    event.zone = zone.map(Zone::from);
    event
}

fn owner(client: usize, broker: i32, at: u64, node: i32) -> Event {
    let op = Op::FindCoordinator {
        group: "g".to_owned(),
    };
    let answer = Answer::Coordinator {
        node: NodeId(node),
        error_code: 0,
    };
    let mut event = event(client, at, at + 10, op, answer);
    event.broker = NodeId(broker);
    event
}

fn settled_history(events: Vec<Event>) -> History {
    let mut history = history(Vec::new(), events);
    zoned(&mut history);
    history.healed_ms = Some(1_000);
    history.membership = vec![MembershipChange {
        from_ms: 500,
        at_ms: 600,
        live: vec![NodeId(1), NodeId(2), NodeId(3)],
    }];
    history
}

#[test]
fn the_zone_checker_accepts_answers_in_the_clients_zone_and_the_fallback() {
    let events = vec![
        routed(0, 1, Some("az2"), 100, &[1, 2, 3], 3),
        routed(1, 2, None, 100, &[1, 2, 3], 2),
        routed(2, 2, Some("az1"), 100, &[2, 3], 2),
        owner(0, 1, 100, 1),
        owner(1, 2, 100, 3),
        routed(0, 1, Some("az2"), 20_000, &[1, 2, 3], 3),
        routed(0, 2, Some("az2"), 20_100, &[1, 2, 3], 3),
        owner(0, 1, 20_000, 2),
        owner(1, 3, 20_100, 2),
    ];
    accepts(metadata_answers_the_clients_zone, &settled_history(events));
}

#[test]
fn the_zone_checker_refuses_another_zone_and_disagreement_once_settled() {
    let other = vec![routed(0, 1, Some("az2"), 100, &[1, 2, 3], 1)];
    refuses(
        metadata_answers_the_clients_zone,
        &settled_history(other),
        "metadata_answers_the_clients_zone",
    );
    let owners = vec![owner(0, 1, 20_000, 2), owner(1, 3, 20_100, 3)];
    refuses(
        metadata_answers_the_clients_zone,
        &settled_history(owners),
        "metadata_answers_the_clients_zone",
    );
    let routes = vec![
        routed(0, 1, Some("az2"), 20_000, &[1, 2, 3], 3),
        routed(0, 2, Some("az2"), 20_100, &[1, 2, 3], 2),
    ];
    refuses(
        metadata_answers_the_clients_zone,
        &settled_history(routes),
        "metadata_answers_the_clients_zone",
    );
    let dead = vec![owner(0, 1, 20_000, 4)];
    refuses(
        metadata_answers_the_clients_zone,
        &settled_history(dead),
        "metadata_answers_the_clients_zone",
    );
}

#[test]
fn the_zone_checker_accepts_one_broker_of_any_zone_for_a_client_that_names_none() {
    let events = vec![
        routed(3, 1, None, 100, &[1, 2, 3], 2),
        routed(4, 2, None, 100, &[1, 2, 3], 1),
        routed(3, 1, None, 20_000, &[1, 2, 3], 2),
        routed(3, 2, None, 20_100, &[1, 2, 3], 2),
        routed(3, 3, None, 20_200, &[1, 2, 3], 2),
        routed(4, 3, None, 20_000, &[1, 2, 3], 1),
    ];
    accepts(metadata_answers_the_clients_zone, &settled_history(events));
}

#[test]
fn the_zone_checker_refuses_a_client_that_names_no_zone_split_or_sent_apart() {
    let mut split = routed(3, 1, None, 100, &[1, 2, 3], 2);
    let Answer::Metadata { topics, .. } = &mut split.answer else {
        panic!("expected a Metadata answer");
    };
    topics[0].partitions[1].broker = NodeId(3);
    let unlisted = routed(3, 1, None, 100, &[1, 2], 3);
    let apart = vec![
        routed(3, 1, None, 20_000, &[1, 2, 3], 2),
        routed(3, 2, None, 20_100, &[1, 2, 3], 3),
    ];
    let dead = routed(3, 1, None, 20_000, &[1, 2, 3, 4], 4);
    for events in [vec![split], vec![unlisted], apart, vec![dead]] {
        refuses(
            metadata_answers_the_clients_zone,
            &settled_history(events),
            "metadata_answers_the_clients_zone",
        );
    }
}

/// Nodes 1 and 2 stay live, node 2 as a new run from 26 s; node 3 last heartbeats at 1 s and
/// registers again at 30 s. The clock spread is 100 ms, so an answer that starts after 14.11 s may
/// not name node 3 until it is back.
fn dead_history(events: Vec<Event>) -> History {
    let live = |run_of_2, at| [beat(1, 1, at), beat(run_of_2, 2, at)].concat();
    let commits = vec![
        commit(1, 0, 10, register(1, 1, 0, None)),
        commit(2, 0, 10, register(2, 2, 0, None)),
        commit(3, 0, 10, register(3, 3, 0, None)),
        commit(4, 1_000, 1_010, beat(3, 3, 1_000)),
        commit(5, 10_000, 10_010, live(2, 10_000)),
        commit(6, 20_000, 20_010, live(2, 20_000)),
        commit(7, 26_000, 26_010, register(4, 2, 26_000, Some(2))),
        commit(8, 30_000, 30_010, register(5, 3, 30_000, Some(3))),
        commit(9, 30_000, 30_010, live(4, 30_000)),
    ];
    let mut history = history(commits, events);
    zoned(&mut history);
    history.clock_spread_ms = 100;
    history
}

#[test]
fn the_dead_checker_accepts_a_dead_broker_named_early_late_or_by_one_that_could_not_know() {
    let mut history = dead_history(vec![
        routed(0, 1, None, 14_000, &[1, 2, 3], 3),
        owner(1, 1, 29_995, 3),
        // Broker 2 could not read at 9 s, and has watched node 3 only since 26 s.
        routed(2, 2, None, 20_000, &[1, 2, 3], 1),
        owner(1, 2, 28_000, 3),
        routed(0, 1, None, 40_000, &[1, 2, 3], 3),
    ]);
    history.link_faults = vec![(NodeId(2), 9_000)];
    accepts(dead_brokers_are_left_out, &history);
}

#[test]
fn the_dead_checker_refuses_a_broker_named_long_after_it_died() {
    for event in [
        routed(0, 1, None, 14_200, &[1, 2, 3], 1),
        owner(1, 2, 20_000, 3),
    ] {
        let mut history = dead_history(vec![event]);
        history.link_faults = vec![(NodeId(2), 1_000), (NodeId(1), 20_000)];
        refuses(
            dead_brokers_are_left_out,
            &history,
            "dead_brokers_are_left_out",
        );
    }
}

#[test]
fn membership_counts_a_stop_from_the_last_heartbeat_and_a_join_from_the_registration() {
    let commits = vec![
        commit(1, 0, 10, register(1, 1, 0, None)),
        commit(2, 0, 10, register(2, 2, 0, None)),
        commit(3, 2_000, 2_010, beat(1, 1, 2_000)),
        commit(4, 2_000, 2_010, beat(2, 2, 2_000)),
        commit(5, 4_000, 4_010, beat(2, 2, 4_000)),
    ];
    let runs = vec![run_record(1, 1, None), run_record(2, 2, None)];
    let changes = membership(&commits, &runs, 100);
    let summary: Vec<(u64, u64, Vec<i32>)> = changes
        .iter()
        .map(|c| (c.from_ms, c.at_ms, c.live.iter().map(|n| n.0).collect()))
        .collect();
    assert_eq!(
        summary,
        vec![
            (0, 10, vec![1]),
            (0, 10, vec![1, 2]),
            (10_900, 2_000, vec![2]),
            (12_900, 4_000, vec![]),
        ]
    );
}

/// The membership changes of `commits` as `(from_ms, at_ms, live nodes)`, with a clock spread of
/// 100 ms.
fn membership_of(commits: &[Commit], runs: &[RunRecord]) -> Vec<(u64, u64, Vec<i32>)> {
    let changes = membership(commits, runs, 100);
    changes
        .iter()
        .map(|c| (c.from_ms, c.at_ms, c.live.iter().map(|n| n.0).collect()))
        .collect()
}

#[test]
fn membership_counts_a_run_that_only_registers_as_live_until_its_registration_is_9_s_old() {
    let commits = vec![commit(1, 0, 10, register(1, 1, 0, None))];
    assert_eq!(
        membership_of(&commits, &[run_record(1, 1, None)]),
        vec![(0, 10, vec![1]), (8_900, 10, vec![])]
    );
    let commits = vec![
        commit(1, 0, 10, register(1, 1, 0, None)),
        commit(2, 2_000, 2_010, beat(1, 1, 2_000)),
        commit(3, 20_000, 20_010, register(2, 1, 20_000, Some(1))),
    ];
    let runs = [run_record(1, 1, None), run_record(2, 1, None)];
    assert_eq!(
        membership_of(&commits, &runs),
        vec![
            (0, 10, vec![1]),
            (10_900, 2_000, vec![]),
            (20_000, 20_010, vec![1]),
            (28_900, 20_010, vec![]),
        ]
    );
}
