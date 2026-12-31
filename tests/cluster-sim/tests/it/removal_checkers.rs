//! Small hand-made histories of removed records, objects and topics that each checker must accept
//! or refuse.
use crate::produce_checkers::{
    accepts, file_commit, name, object, plain, refuses, slices, topic_write, tp, two_files,
};
use manifester_cluster_sim::checks::{
    FAULTY_SUBMIT_WAITS_MS, OLD_BOUNDS_MS, SETTLE_MS, SUBMIT_WAITS_MS,
};
use manifester_cluster_sim::{
    Answer, Commit, Event, Fetch, Fetched, GateClosed, History, JobFault, JobTimes, Listed, Moment,
    ObjectDelete, Op, TopicRecord, Violation, Write, deleted_records_stay_deleted,
    jobs_wait_for_open_gates, log_starts_move_only_as_allowed, no_object_is_leaked,
    objects_are_deleted_only_when_dead, topic_deletes_complete,
};
use mds_kafka_broker_core::ids::{FileName, IngestSeq, NodeId, RunId, TopicNum};
use mds_kafka_broker_core::retention::Retention;
use mds_kafka_broker_storage::keys::DeadFile;

const NONE: i16 = 0;
const OFFSET_OUT_OF_RANGE: i16 = 1;
const DELAY_MS: u64 = 10_000;
/// Two passes after the delay, with the spread of the clocks.
const DONE_MS: u64 = DELAY_MS + 2 * 1_000 + SPREAD_MS;
const SPREAD_MS: u64 = 100;

fn commit(sent_ms: u64, writes: Vec<Write>) -> Commit {
    Commit {
        pos: 0,
        sent_ms,
        seen_ms: Some(sent_ms + 5),
        writes,
        sender: None,
    }
}

/// `history` with `commits` after its own. The wall clocks of its brokers show simulated time.
fn then(mut history: History, commits: Vec<Commit>) -> History {
    history.commits.extend(commits);
    for (commit, pos) in history.commits.iter_mut().zip(1..) {
        commit.pos = pos;
    }
    history.job_times = JobTimes {
        interval_ms: 1_000,
        gc_delay_ms: DELAY_MS,
        orphan_sweep_delay_ms: DELAY_MS,
    };
    history.clock_spread_ms = SPREAD_MS;
    history
}

/// The trim at 1 s of the record of file 1 of run 1, whose object is due the GC delay later.
fn trimmed() -> Commit {
    let ingest = IngestSeq(1);
    let deleted = Write::FileRecordDeleted { ingest };
    commit(1_000, vec![queue(name(1, 1), true), deleted])
}

fn queue(file: FileName, put: bool) -> Write {
    let due_ms = 1_000 + DELAY_MS;
    Write::DeadFile {
        dead: DeadFile { file, due_ms },
        put,
    }
}

/// Run 1 stored files 1 and 2 of topic `t`, each with a record of its own number.
fn history_of_files() -> History {
    let mut history = two_files();
    for (commit, n) in history.commits.iter_mut().zip(0..) {
        for write in &mut commit.writes {
            if let Write::FileRecord { ingest, .. } = write {
                *ingest = IngestSeq(n);
            }
        }
    }
    history
}

fn fence(run: u64, at_ms: u64) -> Commit {
    let fence = Write::Fence {
        run: RunId(run),
        by: NodeId(2),
        fenced_ms: at_ms,
    };
    commit(at_ms, vec![fence])
}

fn delete(file: FileName, sent_ms: u64) -> ObjectDelete {
    ObjectDelete {
        file,
        host: "b1",
        sent_ms,
        sent_wall_ms: sent_ms,
        removed_ms: Some(sent_ms + 5),
    }
}

fn deleting(commits: Vec<Commit>, deletes: Vec<ObjectDelete>) -> History {
    let mut history = then(history_of_files(), commits);
    history.deletes = deletes;
    history
}

#[track_caller]
fn refused_delete(history: &History) {
    let rule = "objects_are_deleted_only_when_dead";
    refuses(objects_are_deleted_only_when_dead, history, rule);
}

#[test]
fn an_object_may_be_deleted_once_its_file_is_due_and_again_after_it_left_the_queue() {
    let due_ms = 1_000 + DELAY_MS;
    let off = commit(due_ms + 50, vec![queue(name(1, 1), false)]);
    let deletes = vec![delete(name(1, 1), due_ms), delete(name(1, 1), due_ms + 900)];
    accepts(
        objects_are_deleted_only_when_dead,
        &deleting(vec![trimmed(), off], deletes),
    );
}

#[test]
fn an_object_deleted_before_it_is_due_or_without_being_queued_is_refused() {
    let early = delete(name(1, 1), 1_000 + DELAY_MS - 1);
    refused_delete(&deleting(vec![trimmed()], vec![early]));
    let never_queued = delete(name(1, 2), 90_000);
    refused_delete(&deleting(vec![trimmed()], vec![never_queued]));
    // The queue it was put in later proves nothing for a DELETE sent before.
    let before = delete(name(1, 1), 900);
    refused_delete(&deleting(vec![trimmed()], vec![before]));
}

#[test]
fn an_object_that_a_file_record_points_at_is_never_deleted() {
    let queued = commit(1_000, vec![queue(name(1, 1), true)]);
    let deletes = vec![delete(name(1, 1), 90_000)];
    refused_delete(&deleting(vec![queued], deletes));
}

#[test]
fn a_file_never_committed_goes_once_its_run_is_fenced_for_the_sweep_delay() {
    let orphan = name(1, 3);
    let swept = delete(orphan, 2_000 + DELAY_MS);
    accepts(
        objects_are_deleted_only_when_dead,
        &deleting(vec![fence(1, 2_000)], vec![swept]),
    );
    let early = delete(orphan, 2_000 + DELAY_MS - 1);
    refused_delete(&deleting(vec![fence(1, 2_000)], vec![early]));
    let of_a_live_run = delete(orphan, 90_000);
    refused_delete(&deleting(vec![fence(2, 2_000)], vec![of_a_live_run]));
    // One that was committed waits for the queue, however long ago its run was fenced.
    let committed = delete(name(1, 1), 90_000);
    let trimmed = Commit {
        writes: vec![trimmed().writes[1].clone()],
        ..trimmed()
    };
    refused_delete(&deleting(vec![trimmed, fence(1, 2_000)], vec![committed]));
}

/// The two files of run 1, and the object of a third that it never committed.
fn with_an_orphan(commits: Vec<Commit>, deletes: Vec<ObjectDelete>) -> History {
    let mut history = deleting(commits, deletes);
    let put = object(&[(tp(1, 0), vec![plain(1, 9)])]);
    history.objects.insert(name(1, 3), put);
    history
}

#[test]
fn an_object_that_is_named_queued_deleted_or_not_yet_committed_is_no_leak() {
    accepts(no_object_is_leaked, &with_an_orphan(Vec::new(), Vec::new()));
    accepts(
        no_object_is_leaked,
        &with_an_orphan(vec![trimmed()], Vec::new()),
    );
    let off = commit(90_000, vec![queue(name(1, 1), false)]);
    let deletes = vec![delete(name(1, 1), 80_000)];
    accepts(
        no_object_is_leaked,
        &with_an_orphan(vec![trimmed(), off], deletes),
    );
}

#[test]
fn an_object_that_no_record_names_and_no_queue_holds_is_a_leak() {
    let off = commit(90_000, vec![queue(name(1, 1), false)]);
    let refused = |deletes| {
        let history = with_an_orphan(vec![trimmed(), off.clone()], deletes);
        refuses(no_object_is_leaked, &history, "no_object_is_leaked");
    };
    refused(Vec::new());
    // S3 refused the DELETE.
    refused(vec![ObjectDelete {
        removed_ms: None,
        ..delete(name(1, 1), 80_000)
    }]);
}

#[test]
fn a_file_that_can_no_longer_be_committed_is_a_leak() {
    let later = file_commit(0, name(1, 4), Vec::new(), &[]);
    let history = with_an_orphan(vec![later], Vec::new());
    refuses(no_object_is_leaked, &history, "no_object_is_leaked");
    let last = |ms| commit(ms, Vec::new());
    let in_time = vec![fence(1, 2_000), last(2_000 + DONE_MS - 1)];
    accepts(no_object_is_leaked, &with_an_orphan(in_time, Vec::new()));
    let too_late = vec![fence(1, 2_000), last(2_000 + DONE_MS)];
    let history = with_an_orphan(too_late, Vec::new());
    refuses(no_object_is_leaked, &history, "no_object_is_leaked");
}

/// Partition 0 of topic `t` holds slices of 5 and 4 records, of 111 and 101 bytes, committed at
/// 10 and 20 ms; `t` keeps its records as `limits` say. Its start then moves as `moves` say.
fn log(limits: Option<Retention>, moves: &[(u64, u64)], events: Vec<Event>) -> History {
    let parts = [
        [(tp(1, 0), vec![plain(5, 1)])],
        [(tp(1, 0), vec![plain(4, 2)])],
    ];
    let record = TopicRecord {
        name: "t".to_owned(),
        topic_id: [1; 16],
        partitions: 2,
        retention: limits,
    };
    let topic = Write::Topic {
        num: TopicNum(1),
        topic: Some(record),
    };
    let named = Write::Name {
        name: "t".to_owned(),
        num: Some(TopicNum(1)),
    };
    let mut commits = vec![
        commit(0, vec![topic, named]),
        file_commit(1, name(1, 1), slices(&parts[0]), &[(tp(1, 0), 5)]),
        file_commit(2, name(1, 2), slices(&parts[1]), &[(tp(1, 0), 9)]),
    ];
    commits.extend(moves.iter().map(|&(ms, start)| starts_at(ms, start)));
    History {
        events,
        ..then(History::default(), commits)
    }
}

fn starts_at(ms: u64, start: u64) -> Commit {
    let moved = Write::LogStart {
        at: tp(1, 0),
        value: Some(start),
    };
    commit(ms, vec![moved])
}

fn call(run: u64, (start_ms, end_ms): (u64, u64), op: Op, answer: Answer) -> Event {
    Event {
        client: 8,
        broker: NodeId(i32::try_from(run).unwrap()),
        run: Some(RunId(run)),
        zone: None,
        start_ms,
        end_ms,
        op,
        answer,
    }
}

/// A `DeleteRecords` for partition 0 of `t` before `offset`, sent to run 1, that answers `start`.
fn delete_records(sent: (u64, u64), offset: i64, start: i64) -> Event {
    let op = Op::DeleteRecords {
        topic: "t".to_owned(),
        partition: 0,
        offset,
    };
    let answer = Answer::RecordsDeleted {
        error_code: NONE,
        low_watermark: start,
    };
    call(1, sent, op, answer)
}

#[track_caller]
fn refused_start(history: &History) {
    let rule = "log_starts_move_only_as_allowed";
    refuses(log_starts_move_only_as_allowed, history, rule);
}

#[test]
fn a_start_moves_to_where_a_delete_of_records_asked() {
    let accepted = |events, start| {
        let history = log(None, &[(5_000, start)], events);
        accepts(log_starts_move_only_as_allowed, &history);
    };
    accepted(vec![delete_records((4_990, 5_010), 3, 3)], 3);
    accepted(vec![delete_records((4_990, 5_010), -1, 9)], 9);
    let mut unanswered = delete_records((4_000, 4_500), 3, 3);
    unanswered.answer = Answer::None("timed out".to_owned());
    accepted(vec![unanswered], 3);
}

#[test]
fn a_start_moves_past_what_the_limits_of_its_topic_let_go() {
    let limits = |ms, bytes| Some(Retention { ms, bytes });
    // The second slice, of 101 bytes, is left after the first; nothing is after the second.
    let by_bytes = log(limits(None, Some(101)), &[(5_000, 5)], Vec::new());
    accepts(log_starts_move_only_as_allowed, &by_bytes);
    refused_start(&log(limits(None, Some(102)), &[(5_000, 5)], Vec::new()));
    refused_start(&log(limits(None, Some(101)), &[(5_000, 9)], Vec::new()));
    // The first was committed at 10 ms and the second at 20 ms, by clocks 100 ms apart at most.
    let first_old_ms = 10 + 3_000 - SPREAD_MS + 1;
    let by_age = log(limits(Some(3_000), None), &[(first_old_ms, 5)], Vec::new());
    accepts(log_starts_move_only_as_allowed, &by_age);
    let too_young = |start| {
        let moves = [(first_old_ms + 5, start)];
        log(limits(Some(3_000), None), &moves, Vec::new())
    };
    accepts(log_starts_move_only_as_allowed, &too_young(5));
    refused_start(&too_young(9));
    refused_start(&log(limits(None, None), &[(5_000, 5)], Vec::new()));
}

#[test]
fn a_start_that_moves_back_or_past_the_end_is_refused() {
    let back = vec![
        delete_records((900, 1_100), 5, 5),
        delete_records((900, 1_100), 3, 3),
    ];
    refused_start(&log(None, &[(1_000, 5), (1_050, 3)], back));
    let past = vec![delete_records((900, 1_100), 10, 10)];
    refused_start(&log(None, &[(1_000, 10)], past));
}

#[test]
fn a_start_that_no_call_of_the_time_asked_for_is_refused() {
    let refused = |event| refused_start(&log(None, &[(5_000, 3)], vec![event]));
    refused(delete_records((4_990, 5_010), 4, 4));
    // Answered before the move, and sent after it.
    refused(delete_records((4_000, 4_999), 3, 3));
    refused(delete_records((5_001, 5_100), 3, 3));
    // For the end, which was never 3.
    refused(delete_records((4_990, 5_010), -1, 3));
    let mut other = delete_records((4_990, 5_010), 3, 3);
    if let Op::DeleteRecords { partition, .. } = &mut other.op {
        *partition = 1;
    }
    refused(other);
}

/// A fetch of partition 0 of `t` from `offset`, sent to `run`, that answers `error_code`.
fn fetch(run: u64, start_ms: u64, offset: i64, error_code: i16) -> Event {
    let ask = Fetch {
        version: 12,
        topic: "t".to_owned(),
        topic_id: None,
        partition: 0,
        offset,
        max_wait_ms: 0,
        min_bytes: 1,
        max_bytes: 1 << 20,
        partition_max_bytes: 1 << 20,
    };
    let answer = Answer::Fetched(Fetched {
        error_code,
        high_watermark: 9,
        log_start: 0,
        batches: Vec::new(),
    });
    call(run, (start_ms, start_ms + 20), Op::Fetch(ask), answer)
}

fn earliest(run: u64, start_ms: u64, offset: i64) -> Event {
    let op = Op::ListOffsets {
        version: 7,
        topic: "t".to_owned(),
        partition: 0,
        moment: Moment::Earliest,
    };
    let listed = Listed {
        error_code: NONE,
        offset,
        timestamp: -1,
    };
    call(run, (start_ms, start_ms + 20), op, Answer::Listed(listed))
}

/// Records before 5 of partition 0 of `t` are deleted by run 1, which answers at 1,100 ms. Then
/// `event` happens.
fn after_the_delete(event: Event) -> History {
    let deleted = delete_records((900, 1_100), 5, 5);
    log(None, &[(1_000, 5)], vec![deleted, event])
}

const RECORDS: fn(&History) -> Vec<Violation> = deleted_records_stay_deleted;

#[track_caller]
fn refused_read(history: &History) {
    refuses(RECORDS, history, "deleted_records_stay_deleted");
}

#[test]
fn the_run_that_deleted_records_serves_none_of_them_from_its_answer_on() {
    refused_read(&after_the_delete(fetch(1, 1_101, 4, NONE)));
    let accepted = |event| accepts(RECORDS, &after_the_delete(event));
    accepted(fetch(1, 1_101, 4, OFFSET_OUT_OF_RANGE));
    accepted(fetch(1, 1_101, 5, NONE));
    accepted(fetch(1, 1_050, 4, NONE));
}

#[test]
fn another_run_serves_deleted_records_only_while_its_bounds_are_old() {
    let old_ms = 1_100 + OLD_BOUNDS_MS;
    accepts(RECORDS, &after_the_delete(fetch(2, old_ms - 1, 4, NONE)));
    refused_read(&after_the_delete(fetch(2, old_ms, 4, NONE)));
    let mut behind = after_the_delete(fetch(2, old_ms, 4, NONE));
    behind.old_reads = vec![(NodeId(2), old_ms - 50)];
    accepts(RECORDS, &behind);
    // The replica that another broker reads from proves nothing for this one.
    behind.old_reads = vec![(NodeId(3), old_ms - 50)];
    refused_read(&behind);
}

#[test]
fn the_earliest_offset_is_the_new_start_at_every_broker_at_once() {
    refused_read(&after_the_delete(earliest(2, 1_101, 0)));
    refused_read(&after_the_delete(earliest(2, 1_101, 4)));
    accepts(RECORDS, &after_the_delete(earliest(2, 1_101, 5)));
}

#[test]
fn nothing_is_concluded_of_a_topic_that_was_deleted_meanwhile() {
    let mut history = after_the_delete(fetch(1, 9_000, 0, NONE));
    refused_read(&history);
    let deleted = Write::Name {
        name: "t".to_owned(),
        num: None,
    };
    history.commits.push(commit(5_000, vec![deleted]));
    accepts(RECORDS, &history);
}

/// Topic 1 is created, stores records and is deleted at 1 s. The writes `cleared` come once the GC
/// delay is over, and the history ends `more_ms` after two more passes.
fn deleted_topic(cleared: Vec<Write>, more_ms: u64) -> History {
    let (num, topic_id) = (TopicNum(1), [1; 16]);
    let mut created = topic_write(1, "t", true);
    created.writes.extend([
        Write::Name {
            name: "t".to_owned(),
            num: Some(num),
        },
        Write::Id {
            topic_id,
            num: Some(num),
        },
        Write::HighWatermark {
            at: tp(1, 1),
            value: Some(4),
        },
        Write::LogStart {
            at: tp(1, 1),
            value: Some(2),
        },
    ]);
    let record = created.writes[0].clone();
    let Write::Topic { topic, .. } = record else {
        panic!("a topic is created by its record");
    };
    let deleted = vec![
        Write::Topic { num, topic: None },
        Write::Deleted { num, topic },
    ];
    let commits = vec![
        created,
        commit(1_000, deleted),
        commit(1_000 + DELAY_MS, cleared),
        commit(1_000 + DONE_MS + more_ms, Vec::new()),
    ];
    then(History::default(), commits)
}

/// The deletes of every other key of topic 1.
fn all_keys() -> Vec<Write> {
    let num = TopicNum(1);
    vec![
        Write::Name {
            name: "t".to_owned(),
            num: None,
        },
        Write::Id {
            topic_id: [1; 16],
            num: None,
        },
        Write::Deleted { num, topic: None },
        Write::HighWatermark {
            at: tp(1, 1),
            value: None,
        },
        Write::LogStart {
            at: tp(1, 1),
            value: None,
        },
    ]
}

#[test]
fn a_deleted_topic_of_which_any_key_is_left_in_the_end_is_refused() {
    accepts(topic_deletes_complete, &deleted_topic(all_keys(), 1));
    for left in 0..all_keys().len() {
        let mut cleared = all_keys();
        cleared.remove(left);
        let history = deleted_topic(cleared.clone(), 1);
        refuses(topic_deletes_complete, &history, "topic_deletes_complete");
        // Two passes were not over yet.
        accepts(topic_deletes_complete, &deleted_topic(cleared, 0));
    }
}

#[test]
fn a_key_of_a_deleted_topic_that_is_written_again_is_refused() {
    let mut history = deleted_topic(all_keys(), 1);
    let again = Write::HighWatermark {
        at: tp(1, 1),
        value: Some(5),
    };
    history.commits.push(commit(20_000, vec![again]));
    refuses(topic_deletes_complete, &history, "topic_deletes_complete");
}

/// A gate of `b1` is closed from 100 to 140 s, long after the heal has settled. The jobs of `host`
/// send DELETEs at `deletes` and a Submit at each time of `submits`.
fn gate(host: &'static str, deletes: &[u64], submits: &[u64]) -> History {
    let files = deletes.iter().zip(1..);
    let of_host = |(&at, n)| ObjectDelete {
        host,
        ..delete(name(1, n), at)
    };
    History {
        healed_ms: Some(40_000),
        gates_closed: vec![GateClosed {
            host: "b1",
            from_ms: 100_000,
            until_ms: Some(140_000),
        }],
        deletes: files.map(of_host).collect(),
        job_submits: submits.iter().map(|&at| (host, at)).collect(),
        ..History::default()
    }
}

#[track_caller]
fn refused_batch(history: &History) {
    refuses(
        jobs_wait_for_open_gates,
        history,
        "jobs_wait_for_open_gates",
    );
}

#[test]
fn no_object_is_deleted_while_a_gate_of_its_broker_is_closed() {
    accepts(
        jobs_wait_for_open_gates,
        &gate("b1", &[99_990, 100_000, 140_000], &[]),
    );
    accepts(jobs_wait_for_open_gates, &gate("b2", &[120_000], &[]));
    refused_batch(&gate("b1", &[100_001], &[]));
    let mut to_the_end = gate("b1", &[150_000], &[]);
    accepts(jobs_wait_for_open_gates, &to_the_end);
    to_the_end.gates_closed[0].until_ms = None;
    refused_batch(&to_the_end);
}

#[test]
fn a_batch_deletes_8_objects_at_most() {
    accepts(jobs_wait_for_open_gates, &gate("b1", &[90_000; 8], &[]));
    refused_batch(&gate("b1", &[90_000; 9], &[]));
}

#[test]
fn a_job_sends_no_submit_long_after_a_gate_closed() {
    let waited_ms = 100_000 + SUBMIT_WAITS_MS;
    accepts(jobs_wait_for_open_gates, &gate("b1", &[], &[waited_ms]));
    refused_batch(&gate("b1", &[], &[waited_ms + 1]));
    accepts(jobs_wait_for_open_gates, &gate("b2", &[], &[waited_ms + 1]));
    // Before the heal has settled its turn may come much later.
    let faulty = |ms| History {
        healed_ms: Some(140_000 - SETTLE_MS),
        ..gate("b1", &[], &[ms])
    };
    let waited_ms = 100_000 + FAULTY_SUBMIT_WAITS_MS - 1;
    accepts(jobs_wait_for_open_gates, &faulty(waited_ms));
    refused_batch(&faulty(waited_ms + 2));
}

#[test]
fn passes_cut_short_by_a_fault_do_not_count() {
    let mut history = deleted_topic(Vec::new(), 1);
    history.job_faults = vec![JobFault {
        node: NodeId(1),
        from_ms: 5_000,
        until_ms: Some(1_000 + DELAY_MS + 500),
        ended_its_run: false,
    }];
    accepts(topic_deletes_complete, &history);
    history.job_faults[0].until_ms = Some(1_000 + DELAY_MS);
    refuses(topic_deletes_complete, &history, "topic_deletes_complete");
}
