//! Small hand-made histories that each group checker must accept or refuse. A group `g` has the
//! number 1; node 1 holds it as run 7 and node 2 as run 8, and its members are `a`, `b` and `c`.
use bytes::Bytes;
use manifester_cluster_sim::world::{GROUP_RETENTION_INTERVAL_MS, group_config};
use manifester_cluster_sim::{
    AbortedSubmit, Answer, Commit, CommitOffset, DescribedGroup, Event, Fetched, FetchedBatch,
    FetchedOffset, History, Op, RunRecord, Sender, TopicRecord, Violation, Write,
    aborts_at_the_fence_are_justified, assignments_are_the_stored_ones,
    commits_land_only_where_allowed, deleted_groups_leave_nothing, empty_groups_have_no_members,
    empty_groups_without_offsets_are_deleted, generations_never_fall,
    groups_are_written_only_when_asked, groups_commit_only_what_they_read,
    join_phases_end_as_timers_say, leaders_sync_after_the_heal, offset_fetches_show_stored_offsets,
    old_generations_leave_no_member_keys, one_leader_per_generation, one_member_set_per_generation,
    parked_requests_are_answered, replaced_owners_write_no_offsets,
    replaced_owners_write_no_records, replaced_static_ids_are_fenced,
    retention_keeps_what_the_rules_keep, sessions_are_kept, silent_members_are_not_stored,
    stored_leaders_and_instances_are_sound, stored_members_are_the_leaders_sync,
};
use mds_kafka_broker_core::group::{CommittedOffset, GroupRecord, MemberRecord};
use mds_kafka_broker_core::ids::{GroupNum, MemberId, NodeId, RunId, TopicNum, TopicPartition};

const G: &str = "g";
const NUM: GroupNum = GroupNum(1);
const NONE: i16 = 0;
const UNKNOWN_MEMBER_ID: i16 = 25;
const REBALANCE_IN_PROGRESS: i16 = 27;
const FENCED_INSTANCE_ID: i16 = 82;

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

fn node(run: u64) -> NodeId {
    NodeId(if run == 7 { 1 } else { 2 })
}

fn sender(run: u64) -> Sender {
    Sender {
        node: node(run),
        run: Some(RunId(run)),
    }
}

/// A commit of the `groups` table sent by `run` and committed by `sent_ms + 5`.
fn commit(pos: u64, sent_ms: u64, run: u64, writes: Vec<Write>) -> Commit {
    Commit {
        pos,
        sent_ms,
        seen_ms: Some(sent_ms + 5),
        writes,
        sender: Some(sender(run)),
    }
}

fn fence(run: u64) -> Write {
    Write::GroupFence {
        num: NUM,
        owner: Some((node(run), RunId(run))),
    }
}

fn record(generation: i32, stable: bool, leader: &str) -> Write {
    record_at(generation, stable, leader, 0)
}

fn record_at(generation: i32, stable: bool, leader: &str, state_ms: u64) -> Write {
    Write::Group {
        num: NUM,
        group: Some((
            G.to_owned(),
            GroupRecord {
                stable,
                generation,
                protocol_type: "consumer".to_owned(),
                protocol: "range".to_owned(),
                leader: leader.to_owned(),
                state_ms,
            },
        )),
    }
}

fn member_record(id: &str, instance: Option<&str>, assignment: &[u8]) -> MemberRecord {
    MemberRecord {
        id: MemberId(id.to_owned()),
        instance_id: instance.map(|i| mds_kafka_broker_core::ids::InstanceId(i.to_owned())),
        client_id: "client".to_owned(),
        host: "host".to_owned(),
        session_ms: 3_000,
        rebalance_ms: 6_000,
        subscription: Bytes::new(),
        assignment: Bytes::copy_from_slice(assignment),
    }
}

fn member(generation: i32, id: &str, assignment: &[u8]) -> Write {
    Write::GroupMember {
        num: NUM,
        generation,
        id: MemberId(id.to_owned()),
        member: Some(member_record(id, None, assignment)),
    }
}

fn static_member(generation: i32, id: &str, instance: &str) -> Write {
    Write::GroupMember {
        num: NUM,
        generation,
        id: MemberId(id.to_owned()),
        member: Some(member_record(id, Some(instance), b"")),
    }
}

fn without(generation: i32, id: &str) -> Write {
    Write::GroupMember {
        num: NUM,
        generation,
        id: MemberId(id.to_owned()),
        member: None,
    }
}

fn tp(topic: u64, partition: u32) -> TopicPartition {
    TopicPartition {
        topic: TopicNum(topic),
        partition,
    }
}

fn offset(topic: u64, partition: u32, value: i64, commit_ms: u64) -> Write {
    Write::GroupOffset {
        num: NUM,
        at: tp(topic, partition),
        offset: Some(CommittedOffset {
            offset: value,
            leader_epoch: None,
            metadata: String::new(),
            commit_ms,
            expire_ms: None,
        }),
    }
}

fn offset_gone(topic: u64, partition: u32) -> Write {
    Write::GroupOffset {
        num: NUM,
        at: tp(topic, partition),
        offset: None,
    }
}

fn history(group_commits: Vec<Commit>, events: Vec<Event>) -> History {
    History {
        group_commits,
        events,
        group_config: group_config(),
        group_retention_interval_ms: GROUP_RETENTION_INTERVAL_MS,
        ..History::default()
    }
}

fn event(start_ms: u64, end_ms: u64, run: Option<u64>, op: Op, answer: Answer) -> Event {
    Event {
        client: 1,
        broker: NodeId(1),
        run: run.map(RunId),
        zone: None,
        start_ms,
        end_ms,
        op,
        answer,
    }
}

/// A `JoinGroup` of `sent` answered by `run` with `member`, who is in `generation` led by `leader`.
#[allow(clippy::too_many_arguments)]
fn joined(
    (start, end): (u64, u64),
    run: u64,
    (sent, instance): (&str, Option<&str>),
    generation: i32,
    leader: &str,
    member: &str,
    members: &[&str],
) -> Event {
    let op = Op::JoinGroup {
        group: G.to_owned(),
        member_id: sent.to_owned(),
        instance_id: instance.map(str::to_owned),
        protocols: vec!["range".to_owned()],
        session_ms: 3_000,
        rebalance_ms: 6_000,
    };
    let answer = Answer::Joined {
        error_code: NONE,
        generation,
        protocol: "range".to_owned(),
        leader: leader.to_owned(),
        member_id: member.to_owned(),
        members: members.iter().map(|m| ((*m).to_owned(), None)).collect(),
        skip_assignment: false,
    };
    event(start, end, Some(run), op, answer)
}

fn join_unanswered(start: u64, end: u64, why: &str) -> Event {
    let op = Op::JoinGroup {
        group: G.to_owned(),
        member_id: "a".to_owned(),
        instance_id: None,
        protocols: vec!["range".to_owned()],
        session_ms: 3_000,
        rebalance_ms: 6_000,
    };
    event(start, end, None, op, Answer::None(why.to_owned()))
}

/// A `SyncGroup` of `member` at `generation`, naming `assignments`, answered by `run` with `code`.
fn synced(
    (start, end): (u64, u64),
    run: u64,
    (member, generation): (&str, i32),
    assignments: &[(&str, &[u8])],
    (code, assignment): (i16, &[u8]),
) -> Event {
    let op = Op::SyncGroup {
        group: G.to_owned(),
        member_id: member.to_owned(),
        instance_id: None,
        generation,
        assignments: assignments
            .iter()
            .map(|(m, bytes)| ((*m).to_owned(), bytes.to_vec()))
            .collect(),
    };
    let answer = Answer::Synced {
        error_code: code,
        assignment: assignment.to_vec(),
    };
    event(start, end, Some(run), op, answer)
}

fn beat((start, end): (u64, u64), run: u64, member: &str, generation: i32, code: i16) -> Event {
    let op = Op::Heartbeat {
        group: G.to_owned(),
        member_id: member.to_owned(),
        instance_id: None,
        generation,
    };
    event(start, end, Some(run), op, Answer::Beat { error_code: code })
}

fn commit_call(
    (start, end): (u64, u64),
    run: u64,
    (member, generation): (&str, i32),
    (partition, value): (i32, i64),
    code: i16,
) -> Event {
    let op = Op::OffsetCommit {
        group: G.to_owned(),
        member_id: member.to_owned(),
        instance_id: None,
        generation,
        offsets: vec![CommitOffset {
            topic: "t".to_owned(),
            partition,
            offset: value,
        }],
    };
    let answer = Answer::GroupCodes {
        error_code: NONE,
        codes: vec![code],
    };
    event(start, end, Some(run), op, answer)
}

fn leave(start: u64, member: &str) -> Event {
    let op = Op::LeaveGroup {
        group: G.to_owned(),
        members: vec![(member.to_owned(), None)],
    };
    let answer = Answer::GroupCodes {
        error_code: NONE,
        codes: vec![NONE],
    };
    event(start, start + 10, Some(7), op, answer)
}

/// An event that only marks the end of the run, late enough for the keys of the log to be judged.
fn late() -> Event {
    let op = Op::DescribeCluster;
    event(60_000, 60_001, None, op, Answer::None(String::new()))
}

fn run_record(run: u64, clock_offset_ms: i64) -> RunRecord {
    RunRecord {
        run: RunId(run),
        node: node(run),
        clock_offset_ms,
        last_answer_ms: None,
        last_write_ms: None,
    }
}

/// The first generation of `g`: the leader `a` syncs, and a record of two members lands.
fn first_generation() -> Vec<Commit> {
    vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(
            2,
            200,
            7,
            vec![
                member(1, "a", b"xa"),
                member(1, "b", b"xb"),
                record(1, true, "a"),
            ],
        ),
    ]
}

fn leader_syncs(at: u64, generation: i32, members: &[&str]) -> Event {
    let assignments: Vec<(&str, &[u8])> = members.iter().map(|m| (*m, &b"x"[..])).collect();
    synced(
        (at, at + 20),
        7,
        ("a", generation),
        &assignments,
        (NONE, b"xa"),
    )
}

#[test]
fn a_generation_that_rises_is_accepted() {
    let mut commits = first_generation();
    commits.push(commit(
        3,
        300,
        7,
        vec![
            member(2, "a", b""),
            record(2, true, "a"),
            without(1, "a"),
            without(1, "b"),
        ],
    ));
    accepts(generations_never_fall, &history(commits, vec![]));
}

#[test]
fn a_generation_that_falls_is_refused() {
    let mut commits = first_generation();
    commits.push(commit(3, 300, 7, vec![record(3, true, "a")]));
    commits.push(commit(4, 400, 7, vec![record(2, true, "a")]));
    refuses(
        generations_never_fall,
        &history(commits, vec![]),
        "generations_never_fall",
    );
}

#[test]
fn an_empty_record_written_twice_at_one_generation_is_refused() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(2, 200, 7, vec![record(0, false, "")]),
    ];
    refuses(
        generations_never_fall,
        &history(commits, vec![]),
        "generations_never_fall",
    );
}

#[test]
fn members_a_leader_named_are_the_members_stored() {
    let events = vec![leader_syncs(150, 1, &["a", "b"])];
    accepts(
        stored_members_are_the_leaders_sync,
        &history(first_generation(), events),
    );
}

#[test]
fn a_member_the_leader_named_that_is_not_stored_is_refused() {
    let events = vec![leader_syncs(150, 1, &["a", "b", "c"])];
    refuses(
        stored_members_are_the_leaders_sync,
        &history(first_generation(), events),
        "stored_members_are_the_leaders_sync",
    );
}

#[test]
fn a_record_whose_leader_sent_no_sync_is_refused() {
    refuses(
        stored_members_are_the_leaders_sync,
        &history(first_generation(), vec![]),
        "stored_members_are_the_leaders_sync",
    );
}

#[test]
fn a_stable_generation_with_members_and_an_empty_one_without_are_accepted() {
    let mut commits = first_generation();
    commits.push(commit(
        3,
        300,
        7,
        vec![record(2, false, ""), without(1, "a"), without(1, "b")],
    ));
    accepts(empty_groups_have_no_members, &history(commits, vec![]));
}

#[test]
fn a_stable_record_with_no_members_is_refused() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(2, 200, 7, vec![record(1, true, "a")]),
    ];
    refuses(
        empty_groups_have_no_members,
        &history(commits, vec![]),
        "empty_groups_have_no_members",
    );
}

#[test]
fn an_empty_record_with_a_member_under_its_generation_is_refused() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(2, 200, 7, vec![member(1, "a", b""), record(1, false, "")]),
    ];
    refuses(
        empty_groups_have_no_members,
        &history(commits, vec![]),
        "empty_groups_have_no_members",
    );
}

#[test]
fn a_description_of_an_empty_group_that_lists_members_is_refused() {
    let described = |state: &str, members: Vec<String>| {
        let group = DescribedGroup {
            group: G.to_owned(),
            error_code: NONE,
            state: state.to_owned(),
            protocol_type: String::new(),
            protocol: String::new(),
            members,
        };
        event(
            1,
            2,
            Some(7),
            Op::DescribeGroups {
                groups: vec![G.to_owned()],
            },
            Answer::Described(vec![group]),
        )
    };
    let good = history(vec![], vec![described("Empty", vec![])]);
    accepts(empty_groups_have_no_members, &good);
    let bad = history(vec![], vec![described("Empty", vec!["a".to_owned()])]);
    refuses(
        empty_groups_have_no_members,
        &bad,
        "empty_groups_have_no_members",
    );
}

#[test]
fn a_leader_that_is_stored_and_named_is_accepted() {
    let events = vec![joined((100, 150), 7, ("", None), 1, "a", "a", &["a", "b"])];
    accepts(
        stored_leaders_and_instances_are_sound,
        &history(first_generation(), events),
    );
}

#[test]
fn a_leader_that_is_not_a_stored_member_is_refused() {
    let mut commits = first_generation();
    commits[1].writes[2] = record(1, true, "nobody");
    refuses(
        stored_leaders_and_instances_are_sound,
        &history(commits, vec![]),
        "stored_leaders_and_instances_are_sound",
    );
}

#[test]
fn a_leader_other_than_the_one_the_answers_named_is_refused() {
    let mut commits = first_generation();
    commits[1].writes[2] = record(1, true, "b");
    let events = vec![joined((100, 150), 7, ("", None), 1, "a", "a", &["a", "b"])];
    refuses(
        stored_leaders_and_instances_are_sound,
        &history(commits, events),
        "stored_leaders_and_instances_are_sound",
    );
}

#[test]
fn two_members_with_one_instance_id_are_refused() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(
            2,
            200,
            7,
            vec![
                static_member(1, "a", "i"),
                static_member(1, "b", "i"),
                record(1, true, "a"),
            ],
        ),
    ];
    refuses(
        stored_leaders_and_instances_are_sound,
        &history(commits, vec![]),
        "stored_leaders_and_instances_are_sound",
    );
}

#[test]
fn member_keys_of_the_visible_generation_only_are_accepted() {
    let mut commits = first_generation();
    commits.push(commit(
        3,
        300,
        7,
        vec![
            member(2, "a", b""),
            record(2, true, "a"),
            without(1, "a"),
            without(1, "b"),
        ],
    ));
    accepts(
        old_generations_leave_no_member_keys,
        &history(commits, vec![late()]),
    );
}

#[test]
fn member_keys_of_an_older_generation_that_stay_are_refused() {
    let mut commits = first_generation();
    commits.push(commit(
        3,
        300,
        7,
        vec![member(2, "a", b""), record(2, true, "a")],
    ));
    refuses(
        old_generations_leave_no_member_keys,
        &history(commits, vec![late()]),
        "old_generations_leave_no_member_keys",
    );
}

fn deleted_group(keep_offset: bool) -> History {
    let mut writes = vec![
        Write::GroupName {
            name: G.to_owned(),
            num: None,
        },
        Write::Group {
            num: NUM,
            group: None,
        },
        Write::GroupFence {
            num: NUM,
            owner: None,
        },
    ];
    let mut cleared = vec![without(1, "a"), without(1, "b")];
    if !keep_offset {
        cleared.push(offset_gone(1, 0));
    }
    writes.push(Write::DeletedGroup {
        num: NUM,
        name: Some(G.to_owned()),
    });
    let mut commits = first_generation();
    commits[0].writes.push(Write::GroupName {
        name: G.to_owned(),
        num: Some(NUM),
    });
    commits.push(commit(3, 300, 7, vec![offset(1, 0, 5, 300)]));
    commits.push(commit(4, 400, 7, writes));
    cleared.push(Write::DeletedGroup {
        num: NUM,
        name: None,
    });
    commits.push(commit(5, 500, 7, cleared));
    history(commits, vec![late()])
}

#[test]
fn a_deleted_group_that_was_cleared_is_accepted() {
    accepts(deleted_groups_leave_nothing, &deleted_group(false));
}

#[test]
fn a_deleted_group_that_keeps_an_offset_is_refused() {
    refuses(
        deleted_groups_leave_nothing,
        &deleted_group(true),
        "deleted_groups_leave_nothing",
    );
}

#[test]
fn a_name_given_its_old_number_again_is_refused() {
    let mut deleted = deleted_group(false);
    deleted.group_commits.push(commit(
        6,
        600,
        7,
        vec![Write::GroupName {
            name: G.to_owned(),
            num: Some(NUM),
        }],
    ));
    refuses(
        deleted_groups_leave_nothing,
        &deleted,
        "deleted_groups_leave_nothing",
    );
}

#[test]
fn a_write_by_the_run_that_holds_the_fence_is_accepted() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(2, 200, 8, vec![fence(8)]),
        commit(3, 300, 8, vec![member(1, "a", b""), record(1, true, "a")]),
    ];
    accepts(replaced_owners_write_no_records, &history(commits, vec![]));
}

#[test]
fn a_write_by_a_replaced_owner_is_refused() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(2, 200, 8, vec![fence(8)]),
        commit(3, 300, 7, vec![member(1, "a", b""), record(1, true, "a")]),
    ];
    refuses(
        replaced_owners_write_no_records,
        &history(commits, vec![]),
        "replaced_owners_write_no_records",
    );
}

#[test]
fn a_record_written_for_a_group_with_no_fence_is_refused() {
    let commits = vec![commit(1, 100, 7, vec![record(1, true, "a")])];
    refuses(
        replaced_owners_write_no_records,
        &history(commits, vec![]),
        "replaced_owners_write_no_records",
    );
}

#[test]
fn the_clearing_of_a_deleted_group_is_accepted() {
    accepts(replaced_owners_write_no_records, &deleted_group(false));
    accepts(replaced_owners_write_no_offsets, &deleted_group(false));
}

#[test]
fn an_offset_written_by_the_owner_is_accepted() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(2, 200, 7, vec![offset(1, 0, 5, 200)]),
    ];
    accepts(replaced_owners_write_no_offsets, &history(commits, vec![]));
}

#[test]
fn an_offset_written_by_a_replaced_owner_is_refused() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(2, 200, 8, vec![fence(8)]),
        commit(3, 300, 7, vec![offset(1, 0, 5, 300)]),
    ];
    refuses(
        replaced_owners_write_no_offsets,
        &history(commits, vec![]),
        "replaced_owners_write_no_offsets",
    );
}

fn aborted(run: u64, answered_ms: u64) -> AbortedSubmit {
    AbortedSubmit {
        host: "b0",
        node: node(run),
        run: Some(RunId(run)),
        fence_first: true,
        sent_ms: answered_ms - 10,
        answered_ms,
        failed_op: 0,
        keys: vec![b"ge/1".to_vec(), b"go/1/1/0".to_vec()],
    }
}

#[test]
fn an_abort_after_another_run_wrote_the_fence_is_accepted() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(2, 200, 8, vec![fence(8)]),
    ];
    let mut history = history(commits, vec![]);
    history.group_aborts.push(aborted(7, 300));
    accepts(aborts_at_the_fence_are_justified, &history);
}

#[test]
fn an_abort_when_no_other_run_wrote_the_fence_is_refused() {
    let commits = vec![commit(1, 100, 7, vec![fence(7), record(0, false, "")])];
    let mut history = history(commits, vec![]);
    history.group_aborts.push(aborted(7, 300));
    refuses(
        aborts_at_the_fence_are_justified,
        &history,
        "aborts_at_the_fence_are_justified",
    );
}

#[test]
fn a_record_after_the_leader_synced_is_accepted() {
    let events = vec![leader_syncs(150, 1, &["a", "b"])];
    accepts(
        groups_are_written_only_when_asked,
        &history(first_generation(), events),
    );
}

#[test]
fn a_record_no_request_asked_for_is_refused() {
    refuses(
        groups_are_written_only_when_asked,
        &history(first_generation(), vec![]),
        "groups_are_written_only_when_asked",
    );
}

#[test]
fn a_stable_record_written_again_with_nothing_replaced_is_refused() {
    let mut commits = first_generation();
    commits.push(commit(
        3,
        300,
        7,
        vec![member(1, "a", b"xa"), record(1, true, "a")],
    ));
    let events = vec![leader_syncs(150, 1, &["a", "b"])];
    refuses(
        groups_are_written_only_when_asked,
        &history(commits, events),
        "groups_are_written_only_when_asked",
    );
}

#[test]
fn an_offset_written_once_for_one_request_is_accepted_and_twice_is_refused() {
    let commit_event = commit_call((250, 280), 7, ("a", 1), (0, 5), NONE);
    let mut commits = first_generation();
    commits.push(commit(3, 300, 7, vec![offset(1, 0, 5, 300)]));
    let mut history = history(
        commits,
        vec![leader_syncs(150, 1, &["a", "b"]), commit_event],
    );
    history.commits.push(Commit {
        pos: 1,
        sent_ms: 0,
        seen_ms: Some(1),
        writes: vec![Write::Topic {
            num: TopicNum(1),
            topic: Some(TopicRecord {
                name: "t".to_owned(),
                topic_id: [1; 16],
                partitions: 2,
                retention: None,
            }),
        }],
        sender: None,
    });
    accepts(groups_are_written_only_when_asked, &history);
    history
        .group_commits
        .push(commit(4, 400, 7, vec![offset(1, 0, 5, 400)]));
    refuses(
        groups_are_written_only_when_asked,
        &history,
        "groups_are_written_only_when_asked",
    );
}

#[test]
fn a_commit_at_a_generation_the_member_was_answered_is_accepted() {
    let events = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a", "b"]),
        leader_syncs(150, 1, &["a", "b"]),
        commit_call((300, 320), 7, ("a", 1), (0, 5), NONE),
    ];
    accepts(commits_land_only_where_allowed, &history(vec![], events));
}

#[test]
fn a_commit_at_a_generation_nobody_was_answered_is_refused() {
    let events = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a", "b"]),
        commit_call((300, 320), 7, ("a", 2), (0, 5), NONE),
    ];
    refuses(
        commits_land_only_where_allowed,
        &history(vec![], events),
        "commits_land_only_where_allowed",
    );
}

#[test]
fn a_commit_at_an_older_generation_after_a_newer_was_answered_is_refused() {
    let events = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a"]),
        joined((200, 250), 7, ("a", None), 2, "a", "a", &["a"]),
        commit_call((300, 320), 7, ("a", 1), (0, 5), NONE),
    ];
    refuses(
        commits_land_only_where_allowed,
        &history(vec![], events),
        "commits_land_only_where_allowed",
    );
}

#[test]
fn a_commit_before_the_leader_synced_is_refused() {
    let events = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a", "b"]),
        commit_call((200, 220), 7, ("a", 1), (0, 5), NONE),
        leader_syncs(600, 1, &["a", "b"]),
    ];
    refuses(
        commits_land_only_where_allowed,
        &history(vec![], events),
        "commits_land_only_where_allowed",
    );
}

#[test]
fn a_commit_before_the_leader_synced_is_accepted_when_another_member_joined() {
    let events = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a", "b"]),
        join_unanswered(180, 190, "timed out"),
        commit_call((200, 220), 7, ("a", 1), (0, 5), NONE),
        leader_syncs(600, 1, &["a", "b"]),
    ];
    accepts(commits_land_only_where_allowed, &history(vec![], events));
}

#[test]
fn a_simple_commit_to_a_group_with_a_member_is_refused() {
    let events = vec![
        beat((100, 110), 7, "a", 1, NONE),
        commit_call((200, 210), 7, ("", -1), (0, 5), NONE),
        beat((300, 310), 7, "a", 1, NONE),
    ];
    refuses(
        commits_land_only_where_allowed,
        &history(vec![], events),
        "commits_land_only_where_allowed",
    );
}

#[test]
fn a_simple_commit_to_a_group_whose_member_left_is_accepted() {
    let events = vec![
        beat((100, 110), 7, "a", 1, NONE),
        leave(150, "a"),
        commit_call((200, 210), 7, ("", -1), (0, 5), NONE),
        beat((300, 310), 7, "a", 1, NONE),
    ];
    accepts(commits_land_only_where_allowed, &history(vec![], events));
}

fn replacement(old_answer: i16) -> History {
    let events = vec![
        joined((100, 150), 7, ("", Some("i")), 1, "old", "old", &["old"]),
        joined((400, 450), 7, ("", Some("i")), 1, "new", "new", &["new"]),
        beat((500, 510), 7, "old", 1, old_answer),
    ];
    history(vec![], events)
}

#[test]
fn a_replaced_static_member_that_is_fenced_is_accepted() {
    accepts(
        replaced_static_ids_are_fenced,
        &replacement(FENCED_INSTANCE_ID),
    );
}

#[test]
fn a_replaced_static_member_that_is_still_answered_is_refused() {
    refuses(
        replaced_static_ids_are_fenced,
        &replacement(NONE),
        "replaced_static_ids_are_fenced",
    );
}

#[test]
fn one_leader_in_a_generation_is_accepted_and_two_are_refused() {
    let one = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a", "b"]),
        joined((100, 150), 7, ("", None), 1, "a", "b", &[]),
    ];
    accepts(one_leader_per_generation, &history(vec![], one));
    let two = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a", "b"]),
        joined((100, 150), 7, ("", None), 1, "b", "b", &[]),
    ];
    refuses(
        one_leader_per_generation,
        &history(vec![], two),
        "one_leader_per_generation",
    );
}

#[test]
fn a_leader_missing_from_its_own_member_list_is_refused() {
    let events = vec![joined((100, 150), 7, ("", None), 1, "a", "a", &["b"])];
    refuses(
        one_leader_per_generation,
        &history(vec![], events),
        "one_leader_per_generation",
    );
}

#[test]
fn a_run_that_loaded_the_group_again_may_give_a_generation_again() {
    let commits = vec![
        commit(1, 50, 7, vec![fence(7)]),
        commit(2, 120, 7, vec![fence(7)]),
    ];
    let events = vec![
        joined((20, 40), 7, ("", None), 1, "a", "a", &["a", "b"]),
        joined((130, 150), 7, ("", None), 1, "b", "b", &["b"]),
    ];
    let mut history = history(commits, events);
    history.group_commits[0].writes.push(record(0, false, ""));
    accepts(one_leader_per_generation, &history);
    accepts(one_member_set_per_generation, &history);
}

#[test]
fn an_assignment_that_is_the_stored_one_is_accepted() {
    let events = vec![synced((250, 260), 7, ("a", 1), &[], (NONE, b"xa"))];
    accepts(
        assignments_are_the_stored_ones,
        &history(first_generation(), events),
    );
}

#[test]
fn an_assignment_that_is_not_the_stored_one_is_refused() {
    let events = vec![synced((250, 260), 7, ("a", 1), &[], (NONE, b"xb"))];
    refuses(
        assignments_are_the_stored_ones,
        &history(first_generation(), events),
        "assignments_are_the_stored_ones",
    );
}

#[test]
fn an_assignment_of_a_generation_that_was_never_stored_is_refused() {
    let events = vec![synced((250, 260), 7, ("a", 2), &[], (NONE, b"xa"))];
    refuses(
        assignments_are_the_stored_ones,
        &history(first_generation(), events),
        "assignments_are_the_stored_ones",
    );
}

#[test]
fn one_set_of_members_in_a_generation_is_accepted_and_two_are_refused() {
    let one = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a", "b"]),
        joined((160, 170), 7, ("a", None), 1, "a", "a", &["a", "b"]),
    ];
    accepts(one_member_set_per_generation, &history(vec![], one));
    let two = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a", "b"]),
        joined((160, 170), 7, ("a", None), 1, "a", "a", &["a", "c"]),
    ];
    refuses(
        one_member_set_per_generation,
        &history(vec![], two),
        "one_member_set_per_generation",
    );
}

fn unknown_after_a_beat(unknown_at: u64, fenced_at: Option<u64>) -> History {
    let mut events = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a"]),
        beat((1_000, 1_010), 7, "a", 1, NONE),
        beat((unknown_at, unknown_at + 10), 7, "a", 1, UNKNOWN_MEMBER_ID),
    ];
    events.push(synced((200, 250), 7, ("a", 1), &[], (NONE, b"x")));
    let mut commits = vec![commit(1, 90, 7, vec![fence(7), record(0, false, "")])];
    if let Some(at) = fenced_at {
        commits.push(commit(2, at, 7, vec![fence(7)]));
    }
    history(commits, events)
}

#[test]
fn a_member_dropped_after_its_session_is_accepted() {
    accepts(sessions_are_kept, &unknown_after_a_beat(4_500, None));
}

#[test]
fn a_member_dropped_within_its_session_is_refused() {
    refuses(
        sessions_are_kept,
        &unknown_after_a_beat(1_500, None),
        "sessions_are_kept",
    );
}

#[test]
fn a_member_that_never_synced_may_be_dropped_when_the_sync_timer_ends() {
    let events = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a"]),
        beat((1_000, 1_010), 7, "a", 1, NONE),
        beat((1_500, 1_510), 7, "a", 1, UNKNOWN_MEMBER_ID),
    ];
    accepts(sessions_are_kept, &history(vec![], events));
}

#[test]
fn a_member_dropped_after_the_owner_loaded_the_group_again_is_accepted() {
    accepts(sessions_are_kept, &unknown_after_a_beat(1_500, Some(1_200)));
}

#[test]
fn a_member_a_new_owner_dropped_before_its_session_had_gone_is_refused() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(2, 200, 7, vec![member(1, "a", b""), record(1, true, "a")]),
        commit(3, 5_000, 8, vec![fence(8)]),
    ];
    let events = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a"]),
        beat((5_500, 5_510), 8, "a", 1, UNKNOWN_MEMBER_ID),
    ];
    refuses(
        sessions_are_kept,
        &history(commits, events),
        "sessions_are_kept",
    );
}

#[test]
fn a_member_stored_after_it_was_heard_is_accepted_and_one_never_heard_is_refused() {
    let commits = first_generation();
    let heard = vec![
        beat((100, 110), 7, "a", 1, NONE),
        beat((150, 160), 7, "b", 1, NONE),
    ];
    accepts(
        silent_members_are_not_stored,
        &history(commits.clone(), heard),
    );
    let silent = vec![beat((100, 110), 7, "a", 1, NONE)];
    refuses(
        silent_members_are_not_stored,
        &history(commits, silent),
        "silent_members_are_not_stored",
    );
}

#[test]
fn a_join_that_timed_out_after_the_heal_settled_is_refused() {
    let mut history = history(vec![], vec![join_unanswered(50_000, 60_000, "timed out")]);
    history.healed_ms = Some(40_000);
    refuses(
        parked_requests_are_answered,
        &history,
        "parked_requests_are_answered",
    );
}

#[test]
fn a_join_cut_by_a_lost_connection_or_sent_before_the_heal_settled_is_accepted() {
    let events = vec![
        join_unanswered(50_000, 51_000, "connection: reset"),
        join_unanswered(41_000, 51_000, "timed out"),
    ];
    let mut history = history(vec![], events);
    history.healed_ms = Some(40_000);
    accepts(parked_requests_are_answered, &history);
}

fn first_join(answered_at: u64) -> History {
    let commits = vec![Commit {
        pos: 1,
        sent_ms: 0,
        seen_ms: Some(1),
        writes: vec![Write::Run {
            run: RunId(7),
            node: NodeId(1),
            reserved: 0,
            collected: 0,
            swept: false,
        }],
        sender: None,
    }];
    let events = vec![joined(
        (1_000, answered_at),
        7,
        ("", None),
        1,
        "a",
        "a",
        &["a"],
    )];
    let mut history = history(vec![], events);
    history.commits = commits;
    history.runs = vec![run_record(7, 0)];
    history.events[0].broker = NodeId(1);
    history
}

#[test]
fn a_first_generation_answered_after_the_initial_delay_is_accepted() {
    accepts(join_phases_end_as_timers_say, &first_join(1_600));
}

#[test]
fn a_first_generation_answered_before_the_initial_delay_is_refused() {
    refuses(
        join_phases_end_as_timers_say,
        &first_join(1_100),
        "join_phases_end_as_timers_say",
    );
}

fn early_second_phase(answered_at: u64) -> History {
    let events = vec![
        joined((100, 160), 7, ("", None), 1, "a", "a", &["a", "b"]),
        joined((100, 160), 7, ("", None), 1, "a", "b", &[]),
        beat((300, 310), 7, "b", 1, REBALANCE_IN_PROGRESS),
        joined((2_000, answered_at), 7, ("a", None), 2, "a", "a", &["a"]),
    ];
    history(vec![], events)
}

#[test]
fn a_phase_that_waited_for_a_member_that_was_alive_is_accepted() {
    accepts(join_phases_end_as_timers_say, &early_second_phase(7_000));
}

#[test]
fn a_phase_that_left_out_a_member_that_was_alive_is_refused() {
    refuses(
        join_phases_end_as_timers_say,
        &early_second_phase(2_100),
        "join_phases_end_as_timers_say",
    );
}

fn leader_sync_after_the_heal(code: i16, waited: u64) -> History {
    let events = vec![synced(
        (50_000, 50_000 + waited),
        7,
        ("a", 3),
        &[("a", b"x")],
        (code, b""),
    )];
    let mut history = history(vec![], events);
    history.healed_ms = Some(40_000);
    history
}

#[test]
fn a_leader_whose_sync_succeeded_after_the_heal_is_accepted() {
    accepts(
        leaders_sync_after_the_heal,
        &leader_sync_after_the_heal(NONE, 60),
    );
}

#[test]
fn a_leader_whose_write_timed_out_after_the_heal_is_refused() {
    refuses(
        leaders_sync_after_the_heal,
        &leader_sync_after_the_heal(REBALANCE_IN_PROGRESS, 5_100),
        "leaders_sync_after_the_heal",
    );
}

#[test]
fn a_leader_told_of_a_new_rebalance_at_once_is_accepted() {
    accepts(
        leaders_sync_after_the_heal,
        &leader_sync_after_the_heal(REBALANCE_IN_PROGRESS, 60),
    );
}

/// An Empty group whose state began at wall time 1,000 ms, with an offset, and a delete of the
/// offset sent at `deleted_ms`; the run's wall clock is 1 ms ahead of simulated time and the
/// retention is 28 s.
fn retained(deleted_ms: u64) -> History {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record_at(1, false, "", 1_000)]),
        commit(2, 200, 7, vec![offset(1, 0, 5, 200)]),
        commit(3, deleted_ms, 7, vec![offset_gone(1, 0)]),
    ];
    let mut history = history(commits, vec![]);
    history.runs = vec![run_record(7, 1)];
    history
}

#[test]
fn an_offset_deleted_after_the_retention_is_accepted() {
    accepts(retention_keeps_what_the_rules_keep, &retained(30_000));
}

#[test]
fn an_offset_deleted_before_the_retention_is_refused() {
    refuses(
        retention_keeps_what_the_rules_keep,
        &retained(10_000),
        "retention_keeps_what_the_rules_keep",
    );
}

#[test]
fn an_offset_of_a_deleted_topic_may_be_deleted_at_any_time() {
    let mut history = retained(10_000);
    history.commits.push(Commit {
        pos: 1,
        sent_ms: 0,
        seen_ms: Some(1),
        writes: vec![Write::Topic {
            num: TopicNum(1),
            topic: None,
        }],
        sender: None,
    });
    accepts(retention_keeps_what_the_rules_keep, &history);
}

#[test]
fn an_empty_group_with_no_offsets_that_a_run_loaded_twice_and_kept_is_refused() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(1, false, "")]),
        commit(2, 2_100, 7, vec![fence(7)]),
        commit(3, 4_100, 7, vec![fence(7)]),
    ];
    refuses(
        empty_groups_without_offsets_are_deleted,
        &history(commits, vec![late()]),
        "empty_groups_without_offsets_are_deleted",
    );
}

#[test]
fn an_empty_group_that_a_run_loaded_twice_at_once_is_accepted() {
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(1, false, "")]),
        commit(2, 2_100, 7, vec![fence(7)]),
        commit(3, 2_200, 7, vec![fence(7)]),
    ];
    accepts(
        empty_groups_without_offsets_are_deleted,
        &history(commits, vec![late()]),
    );
}

#[test]
fn an_empty_group_that_nobody_loaded_or_that_holds_an_offset_is_accepted() {
    let commits = vec![commit(1, 100, 7, vec![fence(7), record(1, false, "")])];
    accepts(
        empty_groups_without_offsets_are_deleted,
        &history(commits.clone(), vec![late()]),
    );
    let mut with_offset = commits;
    with_offset.push(commit(2, 200, 7, vec![offset(1, 0, 5, 200)]));
    with_offset.push(commit(3, 2_100, 7, vec![fence(7)]));
    with_offset.push(commit(4, 4_100, 7, vec![fence(7)]));
    accepts(
        empty_groups_without_offsets_are_deleted,
        &history(with_offset, vec![late()]),
    );
}

fn fetch_after_commit(shown: i64) -> History {
    let mut commits = first_generation();
    commits.push(commit(3, 300, 7, vec![offset(1, 0, 5, 300)]));
    commits.push(commit(4, 4_000, 7, vec![offset(1, 0, 9, 4_000)]));
    let op = Op::OffsetFetch {
        group: G.to_owned(),
        partitions: Some(vec![("t".to_owned(), 0)]),
        require_stable: false,
    };
    let answer = Answer::OffsetsFetched {
        error_code: NONE,
        offsets: vec![FetchedOffset {
            topic: "t".to_owned(),
            partition: 0,
            offset: shown,
            error_code: NONE,
        }],
    };
    let mut history = history(commits, vec![event(8_000, 8_050, Some(7), op, answer)]);
    history.commits = vec![Commit {
        pos: 1,
        sent_ms: 0,
        seen_ms: Some(1),
        writes: vec![Write::Topic {
            num: TopicNum(1),
            topic: Some(TopicRecord {
                name: "t".to_owned(),
                topic_id: [1; 16],
                partitions: 2,
                retention: None,
            }),
        }],
        sender: None,
    }];
    history.group_commits[0].writes.push(Write::GroupName {
        name: G.to_owned(),
        num: Some(NUM),
    });
    history
}

#[test]
fn an_offset_fetch_that_shows_the_newest_offset_is_accepted() {
    accepts(offset_fetches_show_stored_offsets, &fetch_after_commit(9));
}

#[test]
fn an_offset_fetch_that_shows_an_older_offset_is_refused() {
    refuses(
        offset_fetches_show_stored_offsets,
        &fetch_after_commit(5),
        "offset_fetches_show_stored_offsets",
    );
}

fn read_then_commit(stored: i64) -> History {
    let fetch = |end: u64, from: i64, batch_at: i64, records: u32| {
        let op = Op::Fetch(manifester_cluster_sim::Fetch {
            version: 12,
            topic: "t".to_owned(),
            topic_id: None,
            partition: 0,
            offset: from,
            max_wait_ms: 0,
            min_bytes: 1,
            max_bytes: 1_000,
            partition_max_bytes: 1_000,
        });
        let answer = Answer::Fetched(Fetched {
            error_code: NONE,
            high_watermark: 10,
            log_start: 0,
            batches: vec![FetchedBatch {
                base_offset: batch_at,
                records,
                crc: 0,
                crc_holds: true,
                tags: vec![],
            }],
        });
        event(end - 5, end, Some(7), op, answer)
    };
    let events = vec![
        joined((100, 150), 7, ("", None), 1, "a", "a", &["a"]),
        fetch(200, 0, 0, 5),
        fetch(250, 5, 5, 5),
    ];
    let commits = vec![
        commit(1, 100, 7, vec![fence(7), record(0, false, "")]),
        commit(2, 300, 7, vec![offset(1, 0, stored, 300)]),
    ];
    let mut history = history(commits, events);
    history.group_commits[0].writes.push(Write::GroupName {
        name: G.to_owned(),
        num: Some(NUM),
    });
    history.commits = vec![Commit {
        pos: 1,
        sent_ms: 0,
        seen_ms: Some(1),
        writes: vec![Write::Topic {
            num: TopicNum(1),
            topic: Some(TopicRecord {
                name: "t".to_owned(),
                topic_id: [1; 16],
                partitions: 2,
                retention: None,
            }),
        }],
        sender: None,
    }];
    history
}

#[test]
fn an_offset_up_to_the_records_read_is_accepted() {
    accepts(groups_commit_only_what_they_read, &read_then_commit(10));
}

#[test]
fn an_offset_past_the_records_read_is_refused() {
    refuses(
        groups_commit_only_what_they_read,
        &read_then_commit(11),
        "groups_commit_only_what_they_read",
    );
}

/// The members read offsets 0 to 4 and 8 to 9, the log started at `start` from 220 ms on, and the
/// group committed 10 at 300 ms.
fn read_past_a_gap(start: u64) -> History {
    let mut history = read_then_commit(10);
    let last = history.events.last_mut().unwrap();
    if let (Op::Fetch(ask), Answer::Fetched(read)) = (&mut last.op, &mut last.answer) {
        ask.offset = 8;
        (read.batches[0].base_offset, read.batches[0].records) = (8, 2);
    }
    let moved = Write::LogStart {
        at: tp(1, 0),
        value: Some(start),
    };
    history.commits.push(commit(2, 220, 7, vec![moved]));
    history
}

#[test]
fn an_offset_past_records_that_were_deleted_unread_is_accepted() {
    accepts(groups_commit_only_what_they_read, &read_past_a_gap(8));
}

#[test]
fn an_offset_past_a_live_record_that_was_not_read_is_refused() {
    refuses(
        groups_commit_only_what_they_read,
        &read_past_a_gap(7),
        "groups_commit_only_what_they_read",
    );
    let mut later = read_past_a_gap(8);
    later.commits.last_mut().unwrap().sent_ms = 301;
    refuses(
        groups_commit_only_what_they_read,
        &later,
        "groups_commit_only_what_they_read",
    );
}
