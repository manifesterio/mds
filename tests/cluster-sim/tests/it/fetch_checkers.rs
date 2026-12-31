//! Small hand-made histories of fetches and `ListOffsets` calls that each checker must accept or
//! refuse.
use crate::produce_checkers::{
    Put, accepts, crc_of, idempotent, produce, produced, refuses, topic_write, tp, two_files,
};
use manifester_cluster_sim::checks::{
    COMMIT_TO_FETCH_MS, READ_ALL_BY_MS, SETTLE_MS, STORAGE_ERROR_LOOKBACK_MS, WAIT_SLACK_MS,
};
use manifester_cluster_sim::{
    Answer, Commit, Event, Fetch, Fetched, FetchedBatch, History, Listed, Moment, Op, Write,
    acknowledged_records_are_fetched, fetched_batches_are_the_stored_ones,
    fetches_stay_below_the_high_watermark, held_fetch_bytes_stay_within_the_limit,
    latest_offsets_cover_answered_produces, latest_offsets_never_fall, no_unknown_server_errors,
    out_of_range_answers_are_true, records_are_fetched_soon_after_their_commit,
    storage_errors_come_from_failed_reads, waiting_fetches_answer_in_time,
};
use mds_kafka_broker_core::ids::{NodeId, RunId};

const NONE: i16 = 0;
const OFFSET_OUT_OF_RANGE: i16 = 1;
const STORAGE_ERROR: i16 = 56;
const UNKNOWN_SERVER_ERROR: i16 = -1;
const FETCH_LIMIT: u64 = 32 * 1024;

/// Partition 0 of topic `t` holds 9 records: tag 1 at 0, tag 2 at 2 and tag 4 at 5. Partition 1
/// holds tag 3 at 0. Their files committed at 1 s and 2 s.
fn log() -> History {
    let mut history = two_files();
    history.commits[1].sent_ms = 1_000;
    history.commits[1].seen_ms = Some(1_005);
    history.commits[2].sent_ms = 2_000;
    history.commits[2].seen_ms = Some(2_005);
    history.fetch_memory = FETCH_LIMIT;
    history
}

fn first() -> Put {
    idempotent(2, 1, 9, 0)
}

fn second() -> Put {
    idempotent(3, 2, 9, 2)
}

fn third() -> Put {
    idempotent(4, 4, 9, 5)
}

fn only_in_partition_1() -> Put {
    idempotent(1, 3, 9, 0)
}

/// The batch of `put` that a fetch returned at `base`.
fn batch(base: i64, put: Put) -> FetchedBatch {
    FetchedBatch {
        base_offset: base,
        records: put.records,
        crc: crc_of(put.tag),
        crc_holds: true,
        tags: vec![put.tag; usize::try_from(put.records).unwrap()],
    }
}

fn answer(error_code: i16, high_watermark: i64, batches: Vec<FetchedBatch>) -> Answer {
    Answer::Fetched(Fetched {
        error_code,
        high_watermark,
        log_start: 0,
        batches,
    })
}

fn asked(offset: i64, max_wait_ms: i32) -> Fetch {
    Fetch {
        version: 12,
        topic: "t".to_owned(),
        topic_id: None,
        partition: 0,
        offset,
        max_wait_ms,
        min_bytes: 1,
        max_bytes: 1 << 20,
        partition_max_bytes: 1 << 20,
    }
}

fn call(start_ms: u64, end_ms: u64, op: Op, answer: Answer) -> Event {
    Event {
        client: 200,
        broker: NodeId(2),
        run: Some(RunId(1)),
        zone: None,
        start_ms,
        end_ms,
        op,
        answer,
    }
}

fn fetch(start_ms: u64, end_ms: u64, ask: Fetch, answer: Answer) -> Event {
    call(start_ms, end_ms, Op::Fetch(ask), answer)
}

fn list(start_ms: u64, end_ms: u64, partition: i32, offset: i64) -> Event {
    let op = Op::ListOffsets {
        version: 7,
        topic: "t".to_owned(),
        partition,
        moment: Moment::Latest,
    };
    let listed = Listed {
        error_code: NONE,
        offset,
        timestamp: -1,
    };
    call(start_ms, end_ms, op, Answer::Listed(listed))
}

/// The log with the calls `events`.
fn with(events: Vec<Event>) -> History {
    History { events, ..log() }
}

/// `history` with a commit sent at `at_ms` that moves the start of partition 0 to `start`.
fn starting_at(start: u64, at_ms: u64, mut history: History) -> History {
    let moved = Write::LogStart {
        at: tp(1, 0),
        value: Some(start),
    };
    history.commits.push(Commit {
        pos: 4,
        sent_ms: at_ms,
        seen_ms: Some(at_ms + 5),
        writes: vec![moved],
        sender: None,
    });
    history
}

/// Every batch of partition 0 read in two fetches, the second after the last file committed.
fn read_all() -> Vec<Event> {
    vec![
        fetch(
            3_000,
            3_100,
            asked(0, 100),
            answer(
                NONE,
                9,
                vec![batch(0, first()), batch(2, second()), batch(5, third())],
            ),
        ),
        fetch(20_000, 20_500, asked(9, 500), answer(NONE, 9, Vec::new())),
    ]
}

fn acknowledged() -> Vec<Event> {
    vec![
        produce(100, "t", 0, first(), produced(NONE, 0)),
        produce(100, "t", 0, second(), produced(NONE, 2)),
        produce(200, "t", 0, third(), produced(NONE, 5)),
        produce(200, "t", 1, only_in_partition_1(), produced(NONE, 0)),
    ]
}

#[test]
fn the_stored_batches_checker_accepts_what_the_log_holds_by_name_and_by_id() {
    accepts(fetched_batches_are_the_stored_ones, &with(read_all()));
    let mut by_id = asked(2, 100);
    by_id.version = 13;
    by_id.topic_id = Some([1; 16]);
    let events = vec![fetch(
        3_000,
        3_100,
        by_id,
        answer(NONE, 9, vec![batch(2, second()), batch(5, third())]),
    )];
    accepts(fetched_batches_are_the_stored_ones, &with(events));
}

/// A fetch of `ask` sent at `start_ms` that returned the first batch of topic 1, after `t` was
/// deleted and created again as topic 2 at 10 s, seen at 10.05 s.
fn old_topic_after_delete(start_ms: u64, ask: Fetch) -> History {
    let mut history = with(vec![fetch(
        start_ms,
        start_ms + 100,
        ask,
        answer(NONE, 2, vec![batch(0, first())]),
    )]);
    history.commits.push(topic_write(1, "t", false));
    history.commits.push(topic_write(2, "t", true));
    for commit in &mut history.commits[3..] {
        (commit.sent_ms, commit.seen_ms) = (10_000, Some(10_050));
    }
    history
}

#[test]
fn the_stored_batches_checker_accepts_the_old_topic_of_an_id_just_after_it_was_deleted() {
    let mut by_id = asked(0, 100);
    by_id.version = 13;
    by_id.topic_id = Some([1; 16]);
    let history = old_topic_after_delete(10_500, by_id);
    accepts(fetched_batches_are_the_stored_ones, &history);
}

#[test]
fn the_stored_batches_checker_takes_the_old_topic_of_a_name_only_before_its_delete_was_seen() {
    let history = old_topic_after_delete(10_040, asked(0, 100));
    accepts(fetched_batches_are_the_stored_ones, &history);
    let history = old_topic_after_delete(10_060, asked(0, 100));
    refuses(
        fetched_batches_are_the_stored_ones,
        &history,
        "fetched_batches_are_the_stored_ones",
    );
}

#[test]
fn the_stored_batches_checker_refuses_other_bytes_other_offsets_and_other_counts() {
    let name = "fetched_batches_are_the_stored_ones";
    let other_object = batch(0, idempotent(2, 7, 9, 0));
    let history = with(vec![fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![other_object]),
    )]);
    refuses(fetched_batches_are_the_stored_ones, &history, name);
    let moved = batch(1, first());
    let history = with(vec![fetch(
        3_000,
        3_100,
        asked(1, 100),
        answer(NONE, 9, vec![moved]),
    )]);
    refuses(fetched_batches_are_the_stored_ones, &history, name);
    let mut shorter = batch(0, first());
    shorter.records = 1;
    let history = with(vec![fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![shorter]),
    )]);
    refuses(fetched_batches_are_the_stored_ones, &history, name);
    let mut retagged = batch(0, first());
    retagged.tags = vec![1, 9];
    let history = with(vec![fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![retagged]),
    )]);
    refuses(fetched_batches_are_the_stored_ones, &history, name);
}

#[test]
fn the_stored_batches_checker_refuses_a_batch_of_another_partition() {
    let history = with(vec![fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![batch(0, only_in_partition_1())]),
    )]);
    refuses(
        fetched_batches_are_the_stored_ones,
        &history,
        "fetched_batches_are_the_stored_ones",
    );
}

#[test]
fn the_bounds_checker_accepts_whole_batches_in_order_below_the_high_watermark() {
    accepts(fetches_stay_below_the_high_watermark, &with(read_all()));
    let inside = vec![fetch(
        3_000,
        3_100,
        asked(3, 100),
        answer(NONE, 9, vec![batch(2, second()), batch(5, third())]),
    )];
    accepts(fetches_stay_below_the_high_watermark, &with(inside));
    let errors = vec![fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(STORAGE_ERROR, -1, Vec::new()),
    )];
    accepts(fetches_stay_below_the_high_watermark, &with(errors));
}

#[test]
fn the_bounds_checker_refuses_an_offset_at_the_high_watermark_a_gap_and_a_wrong_start() {
    let name = "fetches_stay_below_the_high_watermark";
    let past = vec![fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(
            NONE,
            6,
            vec![batch(0, first()), batch(2, second()), batch(5, third())],
        ),
    )];
    refuses(fetches_stay_below_the_high_watermark, &with(past), name);
    let gap = vec![fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![batch(0, first()), batch(5, third())]),
    )];
    refuses(fetches_stay_below_the_high_watermark, &with(gap), name);
    let reordered = vec![fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![batch(2, second()), batch(0, first())]),
    )];
    refuses(
        fetches_stay_below_the_high_watermark,
        &with(reordered),
        name,
    );
    let late = vec![fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![batch(2, second())]),
    )];
    refuses(fetches_stay_below_the_high_watermark, &with(late), name);
    let mut rotten = batch(0, first());
    rotten.crc_holds = false;
    let broken = vec![fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![rotten]),
    )];
    refuses(fetches_stay_below_the_high_watermark, &with(broken), name);
}

#[test]
fn the_bounds_checker_refuses_a_fetch_past_the_high_watermark_that_is_not_out_of_range() {
    let past = vec![fetch(
        3_000,
        3_100,
        asked(10, 100),
        answer(NONE, 9, Vec::new()),
    )];
    refuses(
        fetches_stay_below_the_high_watermark,
        &with(past),
        "fetches_stay_below_the_high_watermark",
    );
}

#[test]
fn the_completeness_checker_accepts_records_all_read_and_those_too_new_to_be() {
    let mut events = acknowledged();
    events.extend(read_all());
    let in_partition_1 = Fetch {
        partition: 1,
        ..asked(0, 500)
    };
    events.push(fetch(
        20_000,
        20_500,
        in_partition_1,
        answer(NONE, 1, vec![batch(0, only_in_partition_1())]),
    ));
    accepts(acknowledged_records_are_fetched, &with(events));
    let mut events = acknowledged();
    events.push(fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![batch(0, first()), batch(2, second())]),
    ));
    let soon = 2_005 + READ_ALL_BY_MS - 1;
    events.push(fetch(
        soon - 100,
        soon,
        asked(5, 100),
        answer(NONE, 9, Vec::new()),
    ));
    let mut history = with(events);
    history.events.retain(|e| match &e.op {
        Op::Produce { partition, .. } => *partition == 0,
        _ => true,
    });
    accepts(acknowledged_records_are_fetched, &history);
}

#[test]
fn the_completeness_checker_accepts_records_of_a_topic_that_is_gone_and_unwatched_partitions() {
    let mut events = acknowledged();
    events.push(fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![batch(0, first())]),
    ));
    events.push(fetch(
        20_000,
        20_500,
        asked(5, 500),
        answer(NONE, 9, Vec::new()),
    ));
    let mut history = with(events);
    history.commits.push(topic_write(1, "t", false));
    accepts(acknowledged_records_are_fetched, &history);
}

/// The log with the first two batches of partition 0 read and the third, of offsets 5 to 8, not.
/// The last answer comes at 20.5 s.
fn third_never_read() -> History {
    let read = answer(NONE, 9, vec![batch(0, first()), batch(2, second())]);
    with(vec![
        produce(200, "t", 0, third(), produced(NONE, 5)),
        fetch(3_000, 3_100, asked(0, 100), read),
        fetch(20_000, 20_500, asked(5, 500), answer(NONE, 9, Vec::new())),
    ])
}

#[test]
fn the_completeness_checker_accepts_a_batch_deleted_before_the_last_answer() {
    let history = starting_at(9, 15_000, third_never_read());
    accepts(acknowledged_records_are_fetched, &history);
}

#[test]
fn the_completeness_checker_refuses_a_batch_half_deleted_or_deleted_after_the_last_answer() {
    let name = "acknowledged_records_are_fetched";
    let half = starting_at(8, 15_000, third_never_read());
    refuses(acknowledged_records_are_fetched, &half, name);
    let late = starting_at(9, 20_501, third_never_read());
    refuses(acknowledged_records_are_fetched, &late, name);
}

#[test]
fn the_completeness_checker_refuses_a_record_never_read_or_read_as_other_bytes() {
    let name = "acknowledged_records_are_fetched";
    let mut events = acknowledged();
    events.push(fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![batch(0, first()), batch(2, second())]),
    ));
    events.push(fetch(
        20_000,
        20_500,
        asked(5, 500),
        answer(NONE, 9, Vec::new()),
    ));
    let mut history = with(events);
    history.events.retain(|e| match &e.op {
        Op::Produce { partition, .. } => *partition == 0,
        _ => true,
    });
    refuses(acknowledged_records_are_fetched, &history, name);
    let other = batch(5, idempotent(4, 8, 9, 5));
    let mut events = acknowledged();
    events.push(fetch(
        3_000,
        3_100,
        asked(0, 100),
        answer(NONE, 9, vec![batch(0, first()), batch(2, second()), other]),
    ));
    events.push(fetch(
        20_000,
        20_500,
        asked(9, 500),
        answer(NONE, 9, Vec::new()),
    ));
    let mut history = with(events);
    history.events.retain(|e| match &e.op {
        Op::Produce { partition, .. } => *partition == 0,
        _ => true,
    });
    refuses(acknowledged_records_are_fetched, &history, name);
}

fn storage_error(start_ms: u64, end_ms: u64) -> Event {
    fetch(
        start_ms,
        end_ms,
        asked(0, 100),
        answer(STORAGE_ERROR, -1, Vec::new()),
    )
}

#[test]
fn the_storage_error_checker_accepts_an_error_after_a_failed_read_of_its_broker() {
    let mut history = with(vec![storage_error(10_000, 10_100)]);
    history.read_faults = vec![(NodeId(2), 10_050)];
    accepts(storage_errors_come_from_failed_reads, &history);
    let mut history = with(vec![storage_error(10_000, 10_100)]);
    history.read_faults = vec![(NodeId(2), 10_000 - STORAGE_ERROR_LOOKBACK_MS)];
    accepts(storage_errors_come_from_failed_reads, &history);
    let mut history = with(vec![storage_error(10_000, 10_100)]);
    history.link_faults = vec![(NodeId(2), 9_900)];
    accepts(storage_errors_come_from_failed_reads, &history);
    accepts(storage_errors_come_from_failed_reads, &with(read_all()));
}

#[test]
fn the_storage_error_checker_refuses_an_error_with_no_failed_read_to_blame() {
    let name = "storage_errors_come_from_failed_reads";
    refuses(
        storage_errors_come_from_failed_reads,
        &with(vec![storage_error(10_000, 10_100)]),
        name,
    );
    let mut other_broker = with(vec![storage_error(10_000, 10_100)]);
    other_broker.read_faults = vec![(NodeId(1), 10_050)];
    refuses(storage_errors_come_from_failed_reads, &other_broker, name);
    let mut long_ago = with(vec![storage_error(20_000, 20_100)]);
    long_ago.read_faults = vec![(NodeId(2), 20_000 - STORAGE_ERROR_LOOKBACK_MS - 1)];
    refuses(storage_errors_come_from_failed_reads, &long_ago, name);
    let mut after = with(vec![storage_error(10_000, 10_100)]);
    after.read_faults = vec![(NodeId(2), 10_101)];
    refuses(storage_errors_come_from_failed_reads, &after, name);
}

#[test]
fn the_latest_offset_checker_accepts_offsets_that_grow_and_calls_that_overlap() {
    let events = vec![
        list(1_000, 1_100, 0, 5),
        list(2_000, 2_100, 0, 5),
        list(3_000, 3_100, 0, 9),
        list(3_050, 3_200, 0, 5),
        list(4_000, 4_100, 1, 1),
    ];
    accepts(latest_offsets_never_fall, &with(events));
}

#[test]
fn the_latest_offset_checker_refuses_an_offset_below_that_of_an_earlier_call() {
    let events = vec![list(1_000, 1_100, 0, 9), list(2_000, 2_100, 0, 5)];
    refuses(
        latest_offsets_never_fall,
        &with(events),
        "latest_offsets_never_fall",
    );
}

#[test]
fn the_latest_offset_coverage_checker_accepts_offsets_past_every_answered_produce() {
    let mut events = acknowledged();
    events.push(list(1_000, 1_100, 0, 9));
    events.push(list(1_000, 1_100, 1, 1));
    accepts(latest_offsets_cover_answered_produces, &with(events));
    let mut events = acknowledged();
    events.push(produce(900, "t", 0, third(), produced(7, -1)));
    events.push(list(1_000, 1_100, 0, 9));
    accepts(latest_offsets_cover_answered_produces, &with(events));
    let mut events = acknowledged();
    events.retain(|e| match &e.op {
        Op::Produce { partition, .. } => *partition == 0,
        _ => true,
    });
    events[2].end_ms = 5_000;
    events.push(list(1_000, 1_100, 0, 5));
    accepts(latest_offsets_cover_answered_produces, &with(events));
}

#[test]
fn the_latest_offset_coverage_checker_refuses_an_offset_short_of_an_answered_produce() {
    let mut events = acknowledged();
    events.push(list(1_000, 1_100, 0, 8));
    refuses(
        latest_offsets_cover_answered_produces,
        &with(events),
        "latest_offsets_cover_answered_produces",
    );
}

fn after_the_heal(start_ms: u64, wait: i32, took_ms: u64, answer: Answer) -> Event {
    let start_ms = SETTLE_MS + 40_000 + start_ms;
    fetch(start_ms, start_ms + took_ms, asked(9, wait), answer)
}

#[test]
fn the_waiting_checker_accepts_answers_within_the_wait_and_before_the_heal_settled() {
    let empty = answer(NONE, 9, Vec::new());
    let events = vec![
        after_the_heal(0, 500, 500 + WAIT_SLACK_MS, empty.clone()),
        after_the_heal(1_000, 0, 20, empty),
        fetch(
            1_000,
            9_000,
            asked(9, 100),
            answer(STORAGE_ERROR, -1, Vec::new()),
        ),
        after_the_heal(
            2_000,
            100,
            50,
            Answer::None("connect: timed out".to_owned()),
        ),
    ];
    let mut history = with(events);
    history.healed_ms = Some(40_000);
    accepts(waiting_fetches_answer_in_time, &history);
    let mut unhealed = with(vec![fetch(
        70_000,
        90_000,
        asked(9, 100),
        answer(NONE, 9, Vec::new()),
    )]);
    unhealed.healed_ms = None;
    accepts(waiting_fetches_answer_in_time, &unhealed);
}

#[test]
fn the_waiting_checker_refuses_a_late_answer_and_no_answer_once_the_heal_settled() {
    let name = "waiting_fetches_answer_in_time";
    let late = after_the_heal(0, 100, 100 + WAIT_SLACK_MS + 1, answer(NONE, 9, Vec::new()));
    let mut history = with(vec![late]);
    history.healed_ms = Some(40_000);
    refuses(waiting_fetches_answer_in_time, &history, name);
    let lost = after_the_heal(0, 100, 20_000, Answer::None("timed out".to_owned()));
    let mut history = with(vec![lost]);
    history.healed_ms = Some(40_000);
    refuses(waiting_fetches_answer_in_time, &history, name);
}

/// A fetch at the end of partition 0 that waits from `start_ms`, and a file committed at
/// `commit_ms`, which holds `third` there.
fn waiting_for_a_file(commit_ms: u64, start_ms: u64, wait: i32, min_bytes: i32) -> History {
    let mut ask = asked(5, wait);
    ask.min_bytes = min_bytes;
    let mut history = with(vec![fetch(
        start_ms,
        commit_ms + COMMIT_TO_FETCH_MS,
        ask,
        answer(NONE, 9, vec![batch(5, third())]),
    )]);
    history.commits[2].sent_ms = commit_ms;
    history.commits[2].seen_ms = Some(commit_ms + 10);
    history.healed_ms = Some(10_000);
    history
}

#[test]
fn the_wake_checker_accepts_a_fetch_answered_with_the_records_soon_after_the_commit() {
    let history = waiting_for_a_file(SETTLE_MS + 20_000, SETTLE_MS + 19_000, 5_000, 1);
    accepts(records_are_fetched_soon_after_their_commit, &history);
}

#[test]
fn the_wake_checker_accepts_a_fetch_whose_wait_ended_first_and_one_that_wants_more_bytes() {
    let mut expired = waiting_for_a_file(SETTLE_MS + 20_000, SETTLE_MS + 19_000, 500, 1);
    expired.events[0].end_ms = SETTLE_MS + 19_500;
    expired.events[0].answer = answer(NONE, 5, Vec::new());
    accepts(records_are_fetched_soon_after_their_commit, &expired);
    let mut wants_more = waiting_for_a_file(SETTLE_MS + 20_000, SETTLE_MS + 19_000, 5_000, 100_000);
    wants_more.events[0].end_ms = SETTLE_MS + 24_000;
    wants_more.events[0].answer = answer(NONE, 5, Vec::new());
    accepts(records_are_fetched_soon_after_their_commit, &wants_more);
    let mut early = waiting_for_a_file(20_000, 19_000, 5_000, 1);
    early.events[0].end_ms = 28_000;
    early.healed_ms = Some(40_000);
    accepts(records_are_fetched_soon_after_their_commit, &early);
}

#[test]
fn the_wake_checker_accepts_a_fetch_long_after_the_commit_that_returns_the_batch() {
    let long_after = SETTLE_MS + 20_000 + COMMIT_TO_FETCH_MS + 10;
    let mut history = waiting_for_a_file(SETTLE_MS + 20_000, long_after, 0, 1);
    history.events[0].end_ms = long_after + 30;
    accepts(records_are_fetched_soon_after_their_commit, &history);
    let mut wants_more = waiting_for_a_file(SETTLE_MS + 20_000, long_after, 0, 100_000);
    wants_more.events[0].end_ms = long_after + 100;
    wants_more.events[0].answer = answer(NONE, 9, Vec::new());
    accepts(records_are_fetched_soon_after_their_commit, &wants_more);
}

#[test]
fn the_wake_checker_refuses_a_fetch_long_after_the_commit_that_does_not_return_the_batch() {
    let long_after = SETTLE_MS + 20_000 + COMMIT_TO_FETCH_MS + 10;
    let mut history = waiting_for_a_file(SETTLE_MS + 20_000, long_after, 0, 1);
    history.events[0].end_ms = long_after + 100;
    history.events[0].answer = answer(NONE, 5, Vec::new());
    refuses(
        records_are_fetched_soon_after_their_commit,
        &history,
        "records_are_fetched_soon_after_their_commit",
    );
}

#[test]
fn the_wake_checker_refuses_a_fetch_that_waits_on_after_the_commit() {
    let name = "records_are_fetched_soon_after_their_commit";
    let mut late = waiting_for_a_file(SETTLE_MS + 20_000, SETTLE_MS + 19_000, 10_000, 1);
    late.events[0].end_ms = SETTLE_MS + 20_000 + COMMIT_TO_FETCH_MS + 2_000;
    refuses(records_are_fetched_soon_after_their_commit, &late, name);
    let mut empty = waiting_for_a_file(SETTLE_MS + 20_000, SETTLE_MS + 19_000, 10_000, 1);
    empty.events[0].end_ms = SETTLE_MS + 20_000 + COMMIT_TO_FETCH_MS + 500;
    empty.events[0].answer = answer(NONE, 5, Vec::new());
    refuses(records_are_fetched_soon_after_their_commit, &empty, name);
}

#[test]
fn the_fetch_memory_checker_accepts_held_bytes_up_to_the_limit_and_refuses_a_kib_more() {
    let mut history = log();
    history.fetch_held_bytes = vec![(NodeId(1), 5, FETCH_LIMIT)];
    accepts(held_fetch_bytes_stay_within_the_limit, &history);
    history
        .fetch_held_bytes
        .push((NodeId(2), 9, FETCH_LIMIT + 1024));
    refuses(
        held_fetch_bytes_stay_within_the_limit,
        &history,
        "held_fetch_bytes_stay_within_the_limit",
    );
}

fn out_of_range(offset: i64, start_ms: u64, end_ms: u64) -> Event {
    fetch(
        start_ms,
        end_ms,
        asked(offset, 100),
        answer(OFFSET_OUT_OF_RANGE, -1, Vec::new()),
    )
}

#[test]
fn the_out_of_range_checker_accepts_an_offset_past_the_end_or_before_the_start() {
    let events = vec![
        out_of_range(10, 3_000, 3_100),
        out_of_range(-1, 3_000, 3_100),
        out_of_range(12, 1_500, 1_600),
        out_of_range(3, 100, 900),
    ];
    accepts(out_of_range_answers_are_true, &with(events));
    let mut events = vec![out_of_range(7, 1_990, 2_100)];
    events.push(fetch(
        1_000,
        1_100,
        asked(0, 100),
        answer(NONE, 5, vec![batch(0, first())]),
    ));
    accepts(out_of_range_answers_are_true, &with(events));
}

#[test]
fn the_out_of_range_checker_refuses_an_offset_the_log_held_all_through_the_call() {
    let name = "out_of_range_answers_are_true";
    refuses(
        out_of_range_answers_are_true,
        &with(vec![out_of_range(9, 3_000, 3_100)]),
        name,
    );
    refuses(
        out_of_range_answers_are_true,
        &with(vec![out_of_range(4, 1_100, 1_200)]),
        name,
    );
}

#[test]
fn the_out_of_range_checker_accepts_an_offset_before_a_start_that_moved_by_the_answer() {
    let before = with(vec![out_of_range(4, 3_000, 3_100)]);
    accepts(
        out_of_range_answers_are_true,
        &starting_at(5, 2_500, before),
    );
    let during = with(vec![out_of_range(4, 3_000, 3_100)]);
    accepts(
        out_of_range_answers_are_true,
        &starting_at(5, 3_050, during),
    );
}

#[test]
fn the_out_of_range_checker_refuses_an_offset_at_the_start_or_before_one_that_moved_later() {
    let name = "out_of_range_answers_are_true";
    let at_the_start = with(vec![out_of_range(5, 3_000, 3_100)]);
    let history = starting_at(5, 2_500, at_the_start);
    refuses(out_of_range_answers_are_true, &history, name);
    let too_early = with(vec![out_of_range(4, 3_000, 3_100)]);
    let history = starting_at(5, 3_101, too_early);
    refuses(out_of_range_answers_are_true, &history, name);
}

#[test]
fn the_server_error_checker_covers_fetches_and_offset_lists() {
    accepts(no_unknown_server_errors, &with(read_all()));
    let fetched = answer(UNKNOWN_SERVER_ERROR, -1, Vec::new());
    let history = with(vec![fetch(3_000, 3_100, asked(0, 100), fetched)]);
    refuses(
        no_unknown_server_errors,
        &history,
        "no_unknown_server_errors",
    );
    let mut failed = list(3_000, 3_100, 0, -1);
    failed.answer = Answer::Listed(Listed {
        error_code: UNKNOWN_SERVER_ERROR,
        offset: -1,
        timestamp: -1,
    });
    refuses(
        no_unknown_server_errors,
        &with(vec![failed]),
        "no_unknown_server_errors",
    );
}
