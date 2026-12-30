//! Each planted bug is caught by the checker of the invariant it breaks.
use crate::common::{first, replay, run};
use manifester_cluster_sim::{Bugs, check_all};

/// How many seeds a planted bug may take to be caught. Some are caught at only one seed in ten.
const BUG_SEEDS: u64 = 48;

/// The first seed from the sweep's first one at which `invariant` catches `bugs`.
#[track_caller]
fn caught(name: &str, bugs: Bugs, invariant: &str) {
    let mut seen = Vec::new();
    for seed in first()..first() + BUG_SEEDS {
        match run(seed, bugs) {
            Ok(run) => {
                let found = check_all(&run.history);
                if let Some(v) = found.iter().find(|v| v.invariant == invariant) {
                    println!("{name}: caught by {invariant} at seed {seed}: {}", v.detail);
                    return;
                }
                seen.extend(found.into_iter().map(|v| v.invariant));
            }
            Err(error) => seen.push(Box::leak(
                format!("seed {seed} failed: {error}; {}", replay(seed)).into_boxed_str(),
            )),
        }
    }
    seen.dedup();
    panic!("{name}: {invariant} caught nothing in {BUG_SEEDS} seeds; other findings: {seen:?}");
}

#[test]
fn stale_reads_are_caught_by_the_catalog_checker() {
    let bugs = Bugs {
        stale_reads: true,
        ..Bugs::default()
    };
    caught("stale reads", bugs, "catalog_consistent");
}

#[test]
fn a_fetch_by_name_served_for_a_deleted_topic_is_caught() {
    let bugs = Bugs {
        late_topic_reads: true,
        ..Bugs::default()
    };
    caught(
        "late topic reads",
        bugs,
        "fetched_batches_are_the_stored_ones",
    );
}

#[test]
fn a_reused_topic_number_is_caught() {
    let bugs = Bugs {
        reuse_topic_number: true,
        ..Bugs::default()
    };
    caught("reused topic number", bugs, "topic_numbers_never_reused");
}

#[test]
fn a_create_over_an_existing_name_is_caught() {
    let bugs = Bugs {
        create_ignores_existing_name: true,
        ..Bugs::default()
    };
    caught("create over an existing name", bugs, "one_create_wins");
}

#[test]
fn a_shrunk_partition_count_is_caught() {
    let bugs = Bugs {
        shrink_partitions: true,
        ..Bugs::default()
    };
    caught("shrunk partitions", bugs, "partitions_only_grow");
}

#[test]
fn a_name_kept_after_delete_is_caught() {
    let bugs = Bugs {
        delete_keeps_name: true,
        ..Bugs::default()
    };
    caught(
        "name kept after delete",
        bugs,
        "deleted_topics_stay_deleted",
    );
}

#[test]
fn a_registration_without_its_fence_is_caught() {
    let bugs = Bugs {
        register_skips_fence: true,
        ..Bugs::default()
    };
    caught(
        "registration without fence",
        bugs,
        "one_unfenced_run_per_node",
    );
}

#[test]
fn brokers_in_the_wrong_zone_are_caught() {
    let bugs = Bugs {
        answer_other_zone: true,
        ..Bugs::default()
    };
    caught("wrong zones", bugs, "metadata_answers_the_clients_zone");
}

#[test]
fn a_dead_broker_that_looks_live_is_caught() {
    let bugs = Bugs {
        fresh_heartbeats: true,
        ..Bugs::default()
    };
    caught("fresh heartbeats", bugs, "dead_brokers_are_left_out");
}

#[test]
fn brokers_that_disagree_about_group_owners_are_caught() {
    let bugs = Bugs {
        hide_broker: true,
        ..Bugs::default()
    };
    caught("hidden broker", bugs, "metadata_answers_the_clients_zone");
}

#[test]
fn a_producer_id_block_given_out_twice_is_caught() {
    let bugs = Bugs {
        reuse_producer_ids: true,
        ..Bugs::default()
    };
    caught("producer ids given twice", bugs, "producer_ids_are_unique");
}

#[test]
fn a_catalog_call_refused_by_pulicat_is_caught() {
    let bugs = Bugs {
        refuse_catalog_submits: true,
        ..Bugs::default()
    };
    caught("refused catalog Submits", bugs, "no_unknown_server_errors");
}

#[test]
fn a_high_watermark_one_too_high_is_caught() {
    let bugs = Bugs {
        count_one_more: true,
        ..Bugs::default()
    };
    caught("one record counted more", bugs, "offsets_are_dense");
}

#[test]
fn a_commit_that_ignores_a_taken_producer_is_caught() {
    let bugs = Bugs {
        skip_taken_check: true,
        ..Bugs::default()
    };
    caught("taken check skipped", bugs, "no_batch_is_stored_twice");
}

#[test]
fn a_broker_that_cannot_see_who_owns_a_producer_is_caught() {
    let bugs = Bugs {
        hide_producer_owners: true,
        ..Bugs::default()
    };
    caught("owners hidden", bugs, "no_batch_is_stored_twice");
}

#[test]
fn a_commit_answered_without_being_sent_is_caught() {
    let bugs = Bugs {
        answer_unsent_commits: true,
        ..Bugs::default()
    };
    caught(
        "commits answered unsent",
        bugs,
        "acknowledged_batches_are_stored",
    );
}

#[test]
fn a_put_that_stores_nothing_is_caught() {
    let bugs = Bugs {
        lose_puts: true,
        ..Bugs::default()
    };
    caught("puts lost", bugs, "records_point_at_stored_bytes");
}

#[test]
fn a_high_watermark_reset_is_caught() {
    let bugs = Bugs {
        reset_high_watermark: true,
        ..Bugs::default()
    };
    caught("high watermark reset", bugs, "high_watermarks_never_fall");
}

/// Random seeds seldom have a fenced run whose late commit holds no batch of a producer taken
/// from it, so this bug is planted in the scenario that has one.
#[test]
fn a_commit_that_ignores_the_fence_is_caught() {
    let bugs = Bugs {
        skip_fence_check: true,
        ..Bugs::default()
    };
    let run = crate::scenarios::heartbeats_lost(bugs);
    let found = check_all(&run.history);
    let Some(violation) = found
        .iter()
        .find(|v| v.invariant == "fenced_runs_commit_nothing")
    else {
        panic!(
            "fence check skipped: fenced_runs_commit_nothing caught nothing; other findings: {found:#?}"
        );
    };
    println!("fence check skipped: caught: {}", violation.detail);
}

#[test]
fn a_file_committed_twice_is_caught() {
    let bugs = Bugs {
        commit_twice: true,
        ..Bugs::default()
    };
    caught("commits sent twice", bugs, "files_commit_once");
}

#[test]
fn a_commit_that_ignores_deleted_topics_is_caught() {
    let bugs = Bugs {
        skip_topic_checks: true,
        ..Bugs::default()
    };
    caught(
        "topic checks skipped",
        bugs,
        "deleted_topics_take_no_batches",
    );
}

#[test]
fn a_broker_that_holds_too_much_is_caught() {
    let bugs = Bugs {
        oversized_gate: true,
        ..Bugs::default()
    };
    caught("oversized gate", bugs, "held_bytes_stay_within_the_limit");
}

#[test]
fn a_put_that_never_answers_after_the_heal_is_caught() {
    let bugs = Bugs {
        hang_after_heal: true,
        ..Bugs::default()
    };
    caught(
        "put hung after the heal",
        bugs,
        "produces_are_answered_after_the_heal",
    );
}

#[test]
fn batches_stored_out_of_order_are_caught() {
    let bugs = Bugs {
        swap_batches: true,
        ..Bugs::default()
    };
    caught(
        "batches swapped",
        bugs,
        "producers_find_their_batches_in_order",
    );
}

#[test]
fn a_producer_rebuilt_one_file_short_is_caught() {
    let bugs = Bugs {
        rebuild_one_file_short: true,
        ..Bugs::default()
    };
    caught(
        "rebuilt one file short",
        bugs,
        "out_of_order_refusals_are_true",
    );
}

// No test plants an entry that begins past the offset asked: a broker reads the entries of a
// partition only for an offset before the file records it holds, and a broker that starts reads
// every file record that is left, so an entry is looked for only once the offset was trimmed. The
// refuse cases of the checkers on written histories cover what such an answer would do.
#[test]
fn a_get_that_answers_another_file_is_caught() {
    let bugs = Bugs {
        get_other_file: true,
        ..Bugs::default()
    };
    caught("another file", bugs, "fetched_batches_are_the_stored_ones");
}

#[test]
fn a_get_that_answers_a_file_cut_short_is_caught() {
    let bugs = Bugs {
        get_cut_file: true,
        ..Bugs::default()
    };
    caught(
        "file cut short",
        bugs,
        "storage_errors_come_from_failed_reads",
    );
}

#[test]
fn a_get_that_answers_a_damaged_batch_is_caught() {
    let bugs = Bugs {
        get_rotten_file: true,
        ..Bugs::default()
    };
    caught(
        "damaged batch",
        bugs,
        "fetches_stay_below_the_high_watermark",
    );
}

#[test]
fn stale_bounds_are_caught_by_the_wake_checker() {
    let bugs = Bugs {
        stale_bounds: true,
        ..Bugs::default()
    };
    caught(
        "stale bounds",
        bugs,
        "records_are_fetched_soon_after_their_commit",
    );
}

#[test]
fn stale_bounds_are_caught_by_the_completeness_checker() {
    let bugs = Bugs {
        stale_bounds: true,
        ..Bugs::default()
    };
    caught("stale bounds", bugs, "acknowledged_records_are_fetched");
}

#[test]
fn counters_behind_the_file_records_are_caught() {
    let bugs = Bugs {
        bounds_behind_files: true,
        ..Bugs::default()
    };
    caught(
        "counters behind the file records",
        bugs,
        "fetched_batches_are_the_stored_ones",
    );
}

#[test]
fn a_file_record_hidden_from_a_scan_is_caught() {
    let bugs = Bugs {
        hide_file_record: true,
        ..Bugs::default()
    };
    caught(
        "file record hidden",
        bugs,
        "acknowledged_records_are_fetched",
    );
}

#[test]
fn a_latest_offset_from_an_old_read_is_caught_by_the_fall_checker() {
    let bugs = Bugs {
        old_latest: true,
        ..Bugs::default()
    };
    caught("old latest offset", bugs, "latest_offsets_never_fall");
}

#[test]
fn a_latest_offset_from_an_old_read_is_caught_by_the_coverage_checker() {
    let bugs = Bugs {
        old_latest: true,
        ..Bugs::default()
    };
    caught(
        "old latest offset",
        bugs,
        "latest_offsets_cover_answered_produces",
    );
}

#[test]
fn an_out_of_range_answer_from_an_old_read_is_caught() {
    let bugs = Bugs {
        old_latest: true,
        ..Bugs::default()
    };
    caught("old end", bugs, "out_of_range_answers_are_true");
}

#[test]
fn a_bucket_whose_reads_never_finish_is_caught() {
    let bugs = Bugs {
        hang_gets_after_heal: true,
        ..Bugs::default()
    };
    caught(
        "GETs hung after the heal",
        bugs,
        "waiting_fetches_answer_in_time",
    );
}

#[test]
fn a_broker_that_holds_too_many_fetched_bytes_is_caught() {
    let bugs = Bugs {
        oversized_fetch_gate: true,
        ..Bugs::default()
    };
    let run = crate::scenarios::reading_stopped(bugs);
    let found = check_all(&run.history);
    let Some(violation) = found
        .iter()
        .find(|v| v.invariant == "held_fetch_bytes_stay_within_the_limit")
    else {
        panic!(
            "oversized fetch gate: held_fetch_bytes_stay_within_the_limit caught nothing; other findings: {found:#?}"
        );
    };
    println!("oversized fetch gate: caught: {}", violation.detail);
}

#[test]
fn member_keys_of_old_generations_that_stay_are_caught() {
    let bugs = Bugs {
        keep_old_member_keys: true,
        ..Bugs::default()
    };
    caught(
        "old member keys",
        bugs,
        "old_generations_leave_no_member_keys",
    );
}

#[test]
fn a_generation_written_lower_is_caught() {
    let bugs = Bugs {
        write_lower_generation: true,
        ..Bugs::default()
    };
    caught("a lower generation", bugs, "generations_never_fall");
}

#[test]
fn an_empty_record_with_members_is_caught() {
    let bugs = Bugs {
        write_lower_generation: true,
        ..Bugs::default()
    };
    caught("a lower generation", bugs, "empty_groups_have_no_members");
}

#[test]
fn writes_of_a_replaced_owner_that_skip_the_fence_are_caught() {
    let bugs = Bugs {
        skip_fence_checks: true,
        ..Bugs::default()
    };
    caught(
        "writes without the fence",
        bugs,
        "replaced_owners_write_no_records",
    );
}

#[test]
fn offsets_of_a_replaced_owner_that_skip_the_fence_are_caught() {
    let bugs = Bugs {
        unfenced_offset_commits: true,
        ..Bugs::default()
    };
    caught(
        "offsets without the fence",
        bugs,
        "replaced_owners_write_no_offsets",
    );
}

#[test]
fn an_abort_at_the_fence_that_was_never_sent_is_caught() {
    let bugs = Bugs {
        abort_unsent_group_submits: true,
        ..Bugs::default()
    };
    caught("unsent aborts", bugs, "aborts_at_the_fence_are_justified");
}

#[test]
fn an_old_group_record_that_a_new_owner_reads_is_caught() {
    let bugs = Bugs {
        old_group_records: true,
        ..Bugs::default()
    };
    caught("old records", bugs, "generations_never_fall");
}

#[test]
fn members_that_a_new_owner_drops_early_are_caught() {
    let bugs = Bugs {
        short_loaded_sessions: true,
        ..Bugs::default()
    };
    caught("short sessions", bugs, "sessions_are_kept");
}

#[test]
fn another_member_stored_as_leader_is_caught() {
    let bugs = Bugs {
        write_another_leader: true,
        ..Bugs::default()
    };
    caught(
        "another leader",
        bugs,
        "stored_leaders_and_instances_are_sound",
    );
}

#[test]
fn swapped_assignments_are_caught() {
    let bugs = Bugs {
        swap_assignments: true,
        ..Bugs::default()
    };
    caught(
        "swapped assignments",
        bugs,
        "assignments_are_the_stored_ones",
    );
}

#[test]
fn a_record_written_again_for_nothing_is_caught() {
    let bugs = Bugs {
        repeat_group_writes: true,
        ..Bugs::default()
    };
    caught(
        "a record written again",
        bugs,
        "groups_are_written_only_when_asked",
    );
}

#[test]
fn a_first_generation_without_the_initial_delay_is_caught() {
    let bugs = Bugs {
        no_initial_rebalance_delay: true,
        ..Bugs::default()
    };
    caught("no initial delay", bugs, "join_phases_end_as_timers_say");
}

#[test]
fn a_write_that_is_never_answered_after_the_heal_is_caught() {
    let bugs = Bugs {
        hang_group_writes_after_heal: true,
        ..Bugs::default()
    };
    caught("writes never answered", bugs, "leaders_sync_after_the_heal");
}

#[test]
fn old_offsets_that_an_offset_fetch_reads_are_caught() {
    let bugs = Bugs {
        old_offset_reads: true,
        ..Bugs::default()
    };
    caught(
        "old offset reads",
        bugs,
        "offset_fetches_show_stored_offsets",
    );
}

#[test]
fn offsets_deleted_before_the_retention_are_caught() {
    let bugs = Bugs {
        short_retention: true,
        ..Bugs::default()
    };
    caught(
        "short retention",
        bugs,
        "retention_keeps_what_the_rules_keep",
    );
}

#[test]
fn the_keys_of_a_deleted_group_that_stay_are_caught() {
    let bugs = Bugs {
        drop_deleted_group_marks: true,
        ..Bugs::default()
    };
    caught("no delete marks", bugs, "deleted_groups_leave_nothing");
}

#[test]
fn offsets_past_what_the_members_read_are_caught() {
    let bugs = Bugs {
        commit_unread_offsets: true,
        ..Bugs::default()
    };
    caught("unread offsets", bugs, "groups_commit_only_what_they_read");
}

#[test]
fn a_member_stored_that_nobody_named_is_caught() {
    let bugs = Bugs {
        store_a_ghost_member: true,
        ..Bugs::default()
    };
    caught(
        "a ghost member",
        bugs,
        "stored_members_are_the_leaders_sync",
    );
}

#[test]
fn a_member_stored_that_nobody_heard_from_is_caught() {
    let bugs = Bugs {
        store_a_ghost_member: true,
        ..Bugs::default()
    };
    caught("a ghost member", bugs, "silent_members_are_not_stored");
}

#[test]
fn a_member_the_leader_named_that_is_not_stored_is_caught() {
    let bugs = Bugs {
        drop_a_stored_member: true,
        ..Bugs::default()
    };
    caught(
        "a dropped member",
        bugs,
        "stored_members_are_the_leaders_sync",
    );
}

#[test]
fn an_empty_group_that_is_never_deleted_is_caught() {
    let bugs = Bugs {
        ignore_group_deletes: true,
        ..Bugs::default()
    };
    caught(
        "deletes that are not sent",
        bugs,
        "empty_groups_without_offsets_are_deleted",
    );
}

#[test]
fn objects_swept_too_early_are_caught() {
    let bugs = Bugs {
        fences_look_old: true,
        ..Bugs::default()
    };
    caught("old fences", bugs, "objects_are_deleted_only_when_dead");
}

#[test]
fn dead_files_that_no_queue_holds_are_caught() {
    let bugs = Bugs {
        forget_dead_files: true,
        ..Bugs::default()
    };
    caught("dead files forgotten", bugs, "no_object_is_leaked");
}

#[test]
fn records_that_go_before_their_retention_are_caught() {
    let bugs = Bugs {
        short_log_retention: true,
        ..Bugs::default()
    };
    caught(
        "short retention of records",
        bugs,
        "log_starts_move_only_as_allowed",
    );
}

#[test]
fn a_new_log_start_that_other_brokers_never_see_is_caught() {
    let bugs = Bugs {
        hide_log_starts: true,
        ..Bugs::default()
    };
    caught("log starts hidden", bugs, "deleted_records_stay_deleted");
}

#[test]
fn the_counters_of_a_deleted_topic_that_stay_are_caught() {
    let bugs = Bugs {
        drop_deleted_topic_marks: true,
        ..Bugs::default()
    };
    caught("no topic marks", bugs, "topic_deletes_complete");
}

#[test]
fn deletes_sent_while_a_gate_is_closed_are_caught() {
    let bugs = Bugs {
        repeat_deletes: true,
        ..Bugs::default()
    };
    caught("deletes repeated", bugs, "jobs_wait_for_open_gates");
}
