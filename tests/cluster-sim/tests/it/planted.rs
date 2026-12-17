//! Each planted bug is caught by the checker of the invariant it breaks.
use crate::common::{first, replay, run};
use manifester_cluster_sim::{Bugs, check_all};

/// How many seeds a planted bug may take to be caught.
const BUG_SEEDS: u64 = 24;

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
