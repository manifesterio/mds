//! Small hand-made histories of produced batches that each checker must accept or refuse.
use manifester_cluster_sim::{
    Answer, Commit, Event, History, JobFault, Op, SentBatch, StoredBatch, StoredObject,
    TopicRecord, Violation, Write, acknowledged_batches_are_stored, deleted_topics_take_no_batches,
    fenced_runs_commit_nothing, files_commit_once, held_bytes_stay_within_the_limit,
    high_watermarks_never_fall, no_batch_is_stored_twice, offsets_are_dense,
    out_of_order_refusals_are_true, producers_find_their_batches_in_order,
    produces_are_answered_after_the_heal, records_point_at_stored_bytes,
};
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::ids::{
    FileName, IngestSeq, NodeId, ProducerId, RunId, TopicNum, TopicPartition,
};
use mds_kafka_broker_storage::files::Slice;

const NONE: i16 = 0;
const TIMED_OUT: i16 = 7;
const DUPLICATE: i16 = 46;
const STORAGE_ERROR: i16 = 56;
const LIMIT: u64 = 32 * 1024;
const HEALED_MS: u64 = 40_000;
const SETTLED_MS: u64 = 60_000;

/// One batch to put in a file: its records, its tag and, for an idempotent producer, its
/// producer id and first sequence. Each record takes 10 bytes and each batch 61 more.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Put {
    pub(crate) records: u32,
    pub(crate) tag: u64,
    sequenced: Option<(i64, i32)>,
}

/// The CRC a batch of `tag` has in the stored objects of these histories.
pub(crate) fn crc_of(tag: u64) -> u32 {
    u32::try_from(tag).unwrap() * 1000 + 7
}

pub(crate) fn plain(records: u32, tag: u64) -> Put {
    Put {
        records,
        tag,
        sequenced: None,
    }
}

pub(crate) fn idempotent(records: u32, tag: u64, producer: i64, first_seq: i32) -> Put {
    Put {
        records,
        tag,
        sequenced: Some((producer, first_seq)),
    }
}

fn sequenced(put: Put) -> Option<Sequenced> {
    put.sequenced.map(|(producer, first_seq)| Sequenced {
        producer: ProducerId(producer),
        epoch: 0,
        first_seq,
        last_seq: first_seq + i32::try_from(put.records).unwrap() - 1,
    })
}

fn len(put: Put) -> u64 {
    61 + 10 * u64::from(put.records)
}

pub(crate) fn tp(topic: u64, partition: u32) -> TopicPartition {
    TopicPartition {
        topic: TopicNum(topic),
        partition,
    }
}

pub(crate) fn name(run: u64, seq: u64) -> FileName {
    FileName {
        run: RunId(run),
        seq,
    }
}

/// The object of a file that holds `parts`, each a partition and its batches in order.
pub(crate) fn object(parts: &[(TopicPartition, Vec<Put>)]) -> StoredObject {
    let mut start = 0;
    let mut batches = Vec::new();
    for put in parts.iter().flat_map(|(_, puts)| puts) {
        batches.push(StoredBatch {
            start,
            len: len(*put),
            records: put.records,
            crc: crc_of(put.tag),
            tag: Some(put.tag),
            producer: sequenced(*put),
        });
        start += len(*put);
    }
    StoredObject { batches }
}

/// The slices of a file that stores all of `parts`, one per partition.
pub(crate) fn slices(parts: &[(TopicPartition, Vec<Put>)]) -> Vec<Slice> {
    let mut start = 0;
    let mut slices = Vec::new();
    for (at, puts) in parts {
        let bytes: u64 = puts.iter().map(|p| len(*p)).sum();
        let records = puts.iter().map(|p| p.records).sum();
        slices.push(Slice {
            at: *at,
            start,
            len: bytes,
            records,
        });
        start += bytes;
    }
    slices
}

/// The commit of `file` with `slices` at log position `pos`, which sets the high watermarks
/// `marks`.
pub(crate) fn file_commit(
    pos: u64,
    file: FileName,
    slices: Vec<Slice>,
    marks: &[(TopicPartition, u64)],
) -> Commit {
    let mut writes = vec![
        Write::File { file },
        Write::FileRecord {
            ingest: IngestSeq(pos),
            file,
            created_ms: pos * 10,
            slices,
        },
    ];
    writes.extend(marks.iter().map(|&(at, value)| Write::HighWatermark {
        at,
        value: Some(value),
    }));
    Commit {
        pos,
        sent_ms: pos * 10,
        seen_ms: Some(pos * 10 + 5),
        writes,
        sender: None,
    }
}

pub(crate) fn topic_write(num: u64, name: &str, alive: bool) -> Commit {
    let record = TopicRecord {
        name: name.to_owned(),
        topic_id: [u8::try_from(num).unwrap(); 16],
        partitions: 2,
        retention: None,
    };
    Commit {
        pos: 0,
        sent_ms: 0,
        seen_ms: Some(1),
        writes: vec![Write::Topic {
            num: TopicNum(num),
            topic: alive.then_some(record),
        }],
        sender: None,
    }
}

/// A history of `commits`, with positions in order, and the objects of `files`.
pub(crate) fn stored(commits: Vec<Commit>, files: Vec<(FileName, StoredObject)>) -> History {
    let commits = commits
        .into_iter()
        .enumerate()
        .map(|(i, c)| Commit {
            pos: u64::try_from(i).unwrap() + 1,
            ..c
        })
        .collect();
    History {
        commits,
        objects: files.into_iter().collect(),
        request_memory: LIMIT,
        healed_ms: Some(HEALED_MS),
        ..History::default()
    }
}

/// Topic `t` as number 1, and two files of run 1: the first stores 2 records of tag 1 and 3 of
/// tag 2 in partition 0, and 1 record of tag 3 in partition 1; the second 4 records of tag 4 in
/// partition 0. Every batch is of producer 9, in sequence.
pub(crate) fn two_files() -> History {
    let first = [
        (
            tp(1, 0),
            vec![idempotent(2, 1, 9, 0), idempotent(3, 2, 9, 2)],
        ),
        (tp(1, 1), vec![idempotent(1, 3, 9, 0)]),
    ];
    let second = [(tp(1, 0), vec![idempotent(4, 4, 9, 5)])];
    stored(
        vec![
            topic_write(1, "t", true),
            file_commit(
                0,
                name(1, 1),
                slices(&first),
                &[(tp(1, 0), 5), (tp(1, 1), 1)],
            ),
            file_commit(0, name(1, 2), slices(&second), &[(tp(1, 0), 9)]),
        ],
        vec![(name(1, 1), object(&first)), (name(1, 2), object(&second))],
    )
}

pub(crate) fn produce(
    start_ms: u64,
    topic: &str,
    partition: i32,
    put: Put,
    answer: Answer,
) -> Event {
    Event {
        client: 10,
        broker: NodeId(1),
        run: Some(RunId(1)),
        zone: None,
        start_ms,
        end_ms: start_ms + 100,
        op: Op::Produce {
            topic: topic.to_owned(),
            partition,
            acks: -1,
            batch: SentBatch {
                tag: put.tag,
                records: put.records,
                sequenced: sequenced(put),
            },
        },
        answer,
    }
}

pub(crate) fn produced(error_code: i16, base_offset: i64) -> Answer {
    Answer::Produced {
        error_code,
        base_offset,
    }
}

#[track_caller]
pub(crate) fn accepts(check: fn(&History) -> Vec<Violation>, history: &History) {
    let found = check(history);
    assert!(found.is_empty(), "expected no violation, got {found:#?}");
}

#[track_caller]
pub(crate) fn refuses(check: fn(&History) -> Vec<Violation>, history: &History, invariant: &str) {
    let found = check(history);
    assert!(
        found.iter().any(|v| v.invariant == invariant),
        "expected a violation of {invariant}, got {found:#?}"
    );
}

/// The high watermark write of `at` in the last commit of `history`, set to `value`.
fn set_mark(history: &mut History, at: TopicPartition, value: u64) {
    let last = history.commits.last_mut().unwrap();
    for write in &mut last.writes {
        if let Write::HighWatermark { at: a, value: v } = write
            && *a == at
        {
            *v = Some(value);
        }
    }
}

#[test]
fn the_offsets_checker_accepts_counters_that_count_every_record_once() {
    accepts(offsets_are_dense, &two_files());
    let parts = [(tp(1, 0), vec![plain(1, 5)]), (tp(1, 0), vec![plain(2, 6)])];
    let history = stored(
        vec![file_commit(0, name(1, 1), slices(&parts), &[(tp(1, 0), 3)])],
        vec![(name(1, 1), object(&parts))],
    );
    accepts(offsets_are_dense, &history);
}

#[test]
fn the_offsets_checker_refuses_a_counter_one_too_high_or_not_written() {
    let mut history = two_files();
    set_mark(&mut history, tp(1, 0), 10);
    refuses(offsets_are_dense, &history, "offsets_are_dense");
    let mut history = two_files();
    history.commits.last_mut().unwrap().writes.pop();
    refuses(offsets_are_dense, &history, "offsets_are_dense");
}

/// The high watermark of partition 0 of `t` deleted, and the topic deleted before it if `gone`.
fn mark_deleted(gone: bool) -> History {
    let mut history = two_files();
    history.commits.push(topic_write(1, "t", !gone));
    let mut clear = topic_write(1, "t", false);
    clear.writes = vec![Write::HighWatermark {
        at: tp(1, 0),
        value: None,
    }];
    history.commits.push(clear);
    history
}

#[test]
fn the_offsets_checker_accepts_a_counter_deleted_after_its_topic_and_refuses_it_before() {
    accepts(offsets_are_dense, &mark_deleted(true));
    refuses(offsets_are_dense, &mark_deleted(false), "offsets_are_dense");
}

#[test]
fn the_twice_checker_accepts_a_plain_batch_stored_twice_and_a_batch_in_a_new_topic() {
    accepts(no_batch_is_stored_twice, &two_files());
    let parts = [(tp(1, 0), vec![plain(1, 5), plain(1, 5)])];
    let history = stored(
        vec![file_commit(0, name(1, 1), slices(&parts), &[(tp(1, 0), 2)])],
        vec![(name(1, 1), object(&parts))],
    );
    accepts(no_batch_is_stored_twice, &history);
    let mut history = two_files();
    let again = [(tp(2, 1), vec![idempotent(1, 3, 9, 0)])];
    history.commits.push(topic_write(1, "t", false));
    history.commits.push(topic_write(2, "t", true));
    history
        .commits
        .push(file_commit(0, name(2, 1), slices(&again), &[(tp(2, 1), 1)]));
    history.objects.insert(name(2, 1), object(&again));
    accepts(no_batch_is_stored_twice, &history);
}

#[test]
fn the_twice_checker_refuses_a_batch_of_an_idempotent_producer_in_two_files() {
    let mut history = two_files();
    let again = [(tp(1, 1), vec![idempotent(1, 3, 9, 0)])];
    history
        .commits
        .push(file_commit(4, name(2, 1), slices(&again), &[(tp(1, 1), 2)]));
    history.objects.insert(name(2, 1), object(&again));
    refuses(
        no_batch_is_stored_twice,
        &history,
        "no_batch_is_stored_twice",
    );
}

#[test]
fn the_acknowledged_checker_accepts_offsets_duplicates_and_errors_that_promise_nothing() {
    let mut history = two_files();
    history.events = vec![
        produce(100, "t", 0, idempotent(2, 1, 9, 0), produced(NONE, 0)),
        produce(100, "t", 0, idempotent(3, 2, 9, 2), produced(NONE, 2)),
        produce(200, "t", 1, idempotent(1, 3, 9, 0), produced(DUPLICATE, -1)),
        produce(300, "t", 0, idempotent(4, 4, 9, 5), produced(NONE, 5)),
        produce(300, "t", 0, idempotent(4, 8, 9, 9), produced(TIMED_OUT, -1)),
        produce(
            400,
            "t",
            1,
            plain(1, 9),
            Answer::None("timed out".to_owned()),
        ),
    ];
    accepts(acknowledged_batches_are_stored, &history);
}

#[test]
fn the_acknowledged_checker_refuses_a_wrong_offset_a_lost_batch_and_a_false_duplicate() {
    let invariant = "acknowledged_batches_are_stored";
    for event in [
        produce(100, "t", 0, idempotent(3, 2, 9, 2), produced(NONE, 3)),
        produce(100, "t", 1, idempotent(3, 2, 9, 2), produced(NONE, 2)),
        produce(100, "u", 0, idempotent(3, 2, 9, 2), produced(NONE, 2)),
        produce(100, "t", 0, plain(1, 77), produced(NONE, 9)),
        produce(
            100,
            "t",
            0,
            idempotent(1, 78, 9, 9),
            produced(DUPLICATE, -1),
        ),
    ] {
        let mut history = two_files();
        history.events = vec![event];
        refuses(acknowledged_batches_are_stored, &history, invariant);
    }
}

#[test]
fn the_bytes_checker_accepts_slices_over_whole_batches() {
    accepts(records_point_at_stored_bytes, &two_files());
}

#[test]
fn the_bytes_checker_refuses_a_missing_object_a_cut_batch_and_a_wrong_count() {
    let invariant = "records_point_at_stored_bytes";
    let mut history = two_files();
    history.objects.remove(&name(1, 2));
    refuses(records_point_at_stored_bytes, &history, invariant);
    let mut history = two_files();
    let Write::FileRecord { slices, .. } = &mut history.commits[1].writes[1] else {
        panic!("the second write of a file commit is its record");
    };
    slices[0].len -= 10;
    slices[1].start -= 10;
    refuses(records_point_at_stored_bytes, &history, invariant);
    let mut history = two_files();
    let Write::FileRecord { slices, .. } = &mut history.commits[2].writes[1] else {
        panic!("the second write of a file commit is its record");
    };
    slices[0].records += 1;
    refuses(records_point_at_stored_bytes, &history, invariant);
}

#[test]
fn the_high_watermark_checker_accepts_counters_that_grow() {
    accepts(high_watermarks_never_fall, &two_files());
}

#[test]
fn the_high_watermark_checker_refuses_a_counter_that_falls() {
    let mut history = two_files();
    set_mark(&mut history, tp(1, 0), 4);
    refuses(
        high_watermarks_never_fall,
        &history,
        "high_watermarks_never_fall",
    );
}

#[test]
fn the_once_checker_accepts_files_committed_once() {
    accepts(files_commit_once, &two_files());
}

#[test]
fn the_once_checker_refuses_a_file_committed_twice() {
    let mut history = two_files();
    let again = history.commits[2].clone();
    history.commits.push(Commit { pos: 9, ..again });
    refuses(files_commit_once, &history, "files_commit_once");
}

fn fence(run: u64) -> Commit {
    Commit {
        pos: 0,
        sent_ms: 0,
        seen_ms: None,
        writes: vec![Write::Fence {
            run: RunId(run),
            by: NodeId(2),
            fenced_ms: 0,
        }],
        sender: None,
    }
}

#[test]
fn the_fence_checker_accepts_files_of_other_runs_after_a_fence() {
    let mut history = two_files();
    history.commits.insert(2, fence(3));
    history.commits.push(fence(1));
    accepts(fenced_runs_commit_nothing, &history);
}

#[test]
fn the_fence_checker_refuses_a_file_of_a_fenced_run() {
    let mut history = two_files();
    history.commits.insert(2, fence(1));
    refuses(
        fenced_runs_commit_nothing,
        &history,
        "fenced_runs_commit_nothing",
    );
}

#[test]
fn the_deleted_topic_checker_accepts_batches_before_the_delete_and_in_the_new_topic() {
    let mut history = two_files();
    history.commits.push(topic_write(1, "t", false));
    history.commits.push(topic_write(2, "t", true));
    let parts = [(tp(2, 0), vec![plain(1, 20)])];
    history
        .commits
        .push(file_commit(0, name(1, 3), slices(&parts), &[(tp(2, 0), 1)]));
    history.objects.insert(name(1, 3), object(&parts));
    accepts(deleted_topics_take_no_batches, &history);
}

#[test]
fn the_deleted_topic_checker_refuses_a_batch_committed_after_the_delete() {
    let mut history = two_files();
    history.commits.insert(2, topic_write(1, "t", false));
    refuses(
        deleted_topics_take_no_batches,
        &history,
        "deleted_topics_take_no_batches",
    );
}

/// The events of `two_files()` as producer 9 sent them, each answered without an error.
fn acknowledged() -> Vec<Event> {
    vec![
        produce(100, "t", 0, idempotent(2, 1, 9, 0), produced(NONE, 0)),
        produce(100, "t", 0, idempotent(3, 2, 9, 2), produced(NONE, 2)),
        produce(100, "t", 1, idempotent(1, 3, 9, 0), produced(NONE, 0)),
        produce(300, "t", 0, idempotent(4, 4, 9, 5), produced(NONE, 5)),
    ]
}

/// `two_files()` with a third file that stores, in partition 1, producer 4's sequences 0 and 1
/// and then `last`; producer 4's batch of sequence 2 was answered `REQUEST_TIMED_OUT`.
fn with_a_failed_batch(last: Put) -> History {
    let mut history = two_files();
    history.events = acknowledged();
    let parts = [(
        tp(1, 1),
        vec![idempotent(1, 30, 4, 0), idempotent(1, 31, 4, 1), last],
    )];
    history
        .commits
        .push(file_commit(0, name(1, 3), slices(&parts), &[(tp(1, 1), 4)]));
    history.objects.insert(name(1, 3), object(&parts));
    history.events.extend([
        produce(400, "t", 1, idempotent(1, 30, 4, 0), produced(NONE, 1)),
        produce(400, "t", 1, idempotent(1, 31, 4, 1), produced(NONE, 2)),
        produce(
            400,
            "t",
            1,
            idempotent(1, 32, 4, 2),
            produced(TIMED_OUT, -1),
        ),
    ]);
    history
}

#[test]
fn the_order_checker_accepts_batches_in_order_whatever_their_answers() {
    let mut history = two_files();
    history.events = acknowledged();
    accepts(producers_find_their_batches_in_order, &history);
    accepts(
        producers_find_their_batches_in_order,
        &with_a_failed_batch(idempotent(1, 32, 4, 2)),
    );
    let parts = [(
        tp(1, 1),
        vec![idempotent(2, 40, 6, 5), idempotent(1, 41, 6, 7)],
    )];
    history
        .commits
        .push(file_commit(0, name(1, 3), slices(&parts), &[(tp(1, 1), 4)]));
    history.objects.insert(name(1, 3), object(&parts));
    accepts(producers_find_their_batches_in_order, &history);
}

#[test]
fn the_order_checker_refuses_a_gap_after_a_failed_batch() {
    refuses(
        producers_find_their_batches_in_order,
        &with_a_failed_batch(idempotent(1, 33, 4, 3)),
        "producers_find_their_batches_in_order",
    );
}

#[test]
fn the_order_checker_refuses_batches_out_of_order_or_with_a_gap() {
    let invariant = "producers_find_their_batches_in_order";
    for parts in [
        [(
            tp(1, 0),
            vec![idempotent(3, 2, 9, 2), idempotent(2, 1, 9, 0)],
        )],
        [(
            tp(1, 0),
            vec![idempotent(2, 1, 9, 0), idempotent(3, 2, 9, 3)],
        )],
    ] {
        let rest = [(tp(1, 1), vec![idempotent(1, 3, 9, 0)])];
        let second = [(tp(1, 0), vec![idempotent(4, 4, 9, 5)])];
        let all = [parts[0].clone(), rest[0].clone()];
        let mut history = stored(
            vec![
                topic_write(1, "t", true),
                file_commit(0, name(1, 1), slices(&all), &[(tp(1, 0), 5), (tp(1, 1), 1)]),
                file_commit(0, name(1, 2), slices(&second), &[(tp(1, 0), 9)]),
            ],
            vec![(name(1, 1), object(&all)), (name(1, 2), object(&second))],
        );
        history.events = acknowledged();
        refuses(producers_find_their_batches_in_order, &history, invariant);
    }
}

#[test]
fn the_memory_checker_accepts_held_bytes_up_to_the_limit() {
    let mut history = two_files();
    history.held_bytes = vec![(NodeId(1), 100, 4096), (NodeId(2), 200, LIMIT)];
    accepts(held_bytes_stay_within_the_limit, &history);
}

#[test]
fn the_memory_checker_refuses_a_kib_past_the_limit() {
    let mut history = two_files();
    history.held_bytes = vec![(NodeId(1), 100, 4096), (NodeId(2), 200, LIMIT + 1024)];
    refuses(
        held_bytes_stay_within_the_limit,
        &history,
        "held_bytes_stay_within_the_limit",
    );
}

#[test]
fn the_heal_checker_accepts_answers_in_time_errors_before_it_settled_and_lost_connections() {
    let mut history = two_files();
    let late = SETTLED_MS + 100;
    let mut zero = produce(
        late,
        "t",
        0,
        plain(1, 40),
        Answer::None("acks 0".to_owned()),
    );
    if let Op::Produce { acks, .. } = &mut zero.op {
        *acks = 0;
    }
    history.events = vec![
        produce(HEALED_MS, "t", 0, plain(1, 41), produced(TIMED_OUT, -1)),
        produce(
            HEALED_MS,
            "t",
            0,
            plain(1, 42),
            Answer::None("timed out".to_owned()),
        ),
        produce(late, "t", 0, plain(1, 43), produced(NONE, 3)),
        produce(late, "t", 0, plain(1, 44), produced(DUPLICATE, -1)),
        produce(
            late,
            "t",
            0,
            plain(1, 45),
            Answer::None("connect: refused".to_owned()),
        ),
        zero,
    ];
    accepts(produces_are_answered_after_the_heal, &history);
}

#[test]
fn the_heal_checker_refuses_a_timeout_a_storage_error_and_no_answer_once_settled() {
    let late = SETTLED_MS + 100;
    for answer in [
        produced(TIMED_OUT, -1),
        produced(STORAGE_ERROR, -1),
        Answer::None("timed out".to_owned()),
    ] {
        let mut history = two_files();
        history.events = vec![produce(late, "t", 0, plain(1, 50), answer)];
        refuses(
            produces_are_answered_after_the_heal,
            &history,
            "produces_are_answered_after_the_heal",
        );
    }
}

#[test]
fn the_heal_checker_does_not_judge_calls_to_a_broker_whose_run_a_later_fault_ended() {
    let unanswered = |node, start_ms| {
        let answer = Answer::None("connection: reset".to_owned());
        let mut history = two_files();
        // It lasts 100 ms.
        let event = produce(start_ms, "t", 0, plain(1, 50), answer);
        let broker = NodeId(node);
        history.events = vec![Event { broker, ..event }];
        history.job_faults = vec![JobFault {
            node: NodeId(1),
            from_ms: 120_000,
            until_ms: Some(130_000),
            ended_its_run: true,
        }];
        history
    };
    let settled_ms = 130_000 + SETTLED_MS - HEALED_MS;
    let rule = "produces_are_answered_after_the_heal";
    for start_ms in [119_900, 125_000, settled_ms - 1] {
        accepts(
            produces_are_answered_after_the_heal,
            &unanswered(1, start_ms),
        );
        let other = unanswered(2, start_ms);
        refuses(produces_are_answered_after_the_heal, &other, rule);
    }
    for start_ms in [119_899, settled_ms] {
        let judged = unanswered(1, start_ms);
        refuses(produces_are_answered_after_the_heal, &judged, rule);
    }
}

const OUT_OF_ORDER: i16 = 45;

/// Topic `t` as number 1, seen at 1 ms, and a file of run 1 committed from 100 to 105 ms that
/// stores producer 9's sequences 0 and 1 in partition 0; then `more`, each a commit with the time
/// it was sent and the time it was seen.
fn refused_history(more: Vec<(u64, Option<u64>, Commit)>) -> History {
    let first = [(tp(1, 0), vec![idempotent(2, 1, 9, 0)])];
    let mut history = stored(
        vec![
            topic_write(1, "t", true),
            file_commit(10, name(1, 1), slices(&first), &[(tp(1, 0), 2)]),
        ],
        vec![(name(1, 1), object(&first))],
    );
    for (sent_ms, seen_ms, commit) in more {
        let pos = history.commits.len() as u64 + 1;
        history.commits.push(Commit {
            pos,
            sent_ms,
            seen_ms,
            ..commit
        });
    }
    history
}

/// A batch of producer 9 to `t`/0 with sequence `first_seq`, sent from 5,000 to 5,100 ms and
/// answered `OUT_OF_ORDER_SEQUENCE_NUMBER`.
fn refused(first_seq: i32) -> Event {
    produce(
        5_000,
        "t",
        0,
        idempotent(1, 50, 9, first_seq),
        produced(OUT_OF_ORDER, -1),
    )
}

/// A file of run 2 that stores producer `producer`'s sequence `first_seq` in partition 0.
fn later_file(seq: u64, producer: i64, first_seq: i32) -> (Commit, (FileName, StoredObject)) {
    let parts = [(tp(1, 0), vec![idempotent(1, 60 + seq, producer, first_seq)])];
    let commit = file_commit(0, name(2, seq), slices(&parts), &[(tp(1, 0), 3)]);
    (commit, (name(2, seq), object(&parts)))
}

#[test]
fn the_out_of_order_checker_accepts_a_gap_a_store_during_the_call_and_a_topic_deleted_near_it() {
    let mut history = refused_history(Vec::new());
    history.events = vec![refused(3)];
    accepts(out_of_order_refusals_are_true, &history);
    let (commit, object) = later_file(1, 9, 2);
    let mut history = refused_history(vec![(5_050, Some(5_060), commit)]);
    history.objects.extend([object]);
    history.events = vec![refused(2)];
    accepts(out_of_order_refusals_are_true, &history);
    let mut history = refused_history(vec![(4_000, Some(4_010), topic_write(1, "t", false))]);
    history.events = vec![refused(2)];
    accepts(out_of_order_refusals_are_true, &history);
}

#[test]
fn the_out_of_order_checker_refuses_a_refusal_of_the_next_sequence() {
    let (commit, object) = later_file(1, 7, 0);
    let mut history = refused_history(vec![(5_050, Some(5_060), commit)]);
    history.objects.extend([object]);
    history.events = vec![refused(2)];
    refuses(
        out_of_order_refusals_are_true,
        &history,
        "out_of_order_refusals_are_true",
    );
}

#[test]
fn the_out_of_order_checker_refuses_a_refusal_of_the_newest_stored_batch_itself() {
    let mut history = refused_history(Vec::new());
    let again = idempotent(2, 1, 9, 0);
    history.events = vec![produce(5_000, "t", 0, again, produced(OUT_OF_ORDER, -1))];
    refuses(
        out_of_order_refusals_are_true,
        &history,
        "out_of_order_refusals_are_true",
    );
}
