//! Every seed of the sweep runs clean, does real work and, together, takes every path.
use crate::common::{clean, replay, run, seeds, sweep};
use manifester_cluster_sim::coverage::REQUIRED;
use manifester_cluster_sim::{Answer, Bugs, Op, Run, Write, check_all};
use std::collections::BTreeMap;
use std::sync::OnceLock;

/// What every seed removes at the least: log starts moved by a `DeleteRecords` and by retention,
/// file records trimmed, objects deleted and deleted topics cleared. And how often, at the least,
/// a closed gate held a batch of the jobs back, and a log start was listed after a
/// `DeleteRecords`: without these the checkers of the gates and of deleted records judge nothing.
const REMOVED: [(&str, u64); 7] = [
    ("removal.starts_moved_by_call", 20),
    ("removal.starts_moved_by_retention", 15),
    ("removal.records_trimmed", 100),
    ("removal.objects_deleted", 100),
    ("removal.topics_cleared", 2),
    ("removal.gates_that_held_a_batch", 2),
    ("removal.starts_listed_after_a_delete", 20),
];

/// What no seed counts: fenced runs never cleaned up though there was time to, and fenced runs and
/// deleted topics that no checker judges, as the run ended too soon after them.
const NONE_OF: [&str; 2] = ["removal.runs_left_behind", "removal.not_judged"];

/// Of 100 batches that were answered as stored, how many a consumer must have read, at the least,
/// in every seed: the others are not judged, as their topic or they were deleted, or they came
/// late.
const JUDGED_PERCENT: u64 = 10;

/// The faults of the background jobs: what a run counts when its plan has one, and what it counts
/// when the fault changed what a job did.
const JOB_FAULTS: [(&str, &[&str]); 3] = [
    (
        "jobs.flaky_deletes",
        &[
            "s3.refused_deletes",
            "s3.hung_deletes",
            "s3.late_deletes",
            "s3.unanswered_deletes",
        ],
    ),
    ("jobs.crash_armed", &["jobs.crashed_after_delete"]),
    (
        "jobs.replace_armed",
        &["jobs.late_submit_applied", "jobs.late_submit_aborted"],
    ),
];

#[test]
fn one_seed() {
    let Some(seed) = std::env::var("CLUSTER_SIM_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
    else {
        return;
    };
    let run = match run(seed, Bugs::default()) {
        Ok(run) => run,
        Err(error) => panic!("seed {seed}: the run failed: {error}"),
    };
    let history = &run.history;
    for event in &history.events {
        println!("{event:?}");
    }
    for commit in &history.commits {
        println!("{commit:?}");
    }
    for commit in &history.group_commits {
        println!("group {commit:?}");
    }
    for aborted in &history.group_aborts {
        println!("aborted {aborted:?}");
    }
    println!("{:#?}", history.runs);
    println!("{:#?}", history.membership);
    println!("{:#?}", run.counters);
    println!("trace {:016x}", run.trace_hash);
    let violations = check_all(history);
    assert!(violations.is_empty(), "seed {seed}: {violations:#?}");
}

/// What the tests below ask of one seed. Its run is dropped, as a thousand of them do not fit in
/// memory.
struct Outcome {
    /// What the checkers found, or why the run failed.
    failures: Vec<String>,
    /// What it did, if that is too little.
    too_little: Option<String>,
    counters: BTreeMap<&'static str, u64>,
}

/// The outcome of every seed of the sweep, found once.
fn outcomes() -> &'static [(u64, Outcome)] {
    static OUTCOMES: OnceLock<Vec<(u64, Outcome)>> = OnceLock::new();
    OUTCOMES.get_or_init(|| sweep(|seed| outcome(seed, &clean(seed))))
}

fn outcome(seed: u64, run: &Result<Run, String>) -> Outcome {
    let again = replay(seed);
    match run {
        Ok(run) => Outcome {
            failures: check_all(&run.history)
                .iter()
                .map(|v| format!("seed {seed}: {}: {}\n  {again}", v.invariant, v.detail))
                .collect(),
            too_little: too_little_work(run),
            counters: run.counters.clone(),
        },
        Err(error) => Outcome {
            failures: vec![format!("seed {seed}: the run failed: {error}\n  {again}")],
            too_little: None,
            counters: BTreeMap::new(),
        },
    }
}

fn too_little_work(run: &Run) -> Option<String> {
    let events = &run.history.events;
    let count =
        |f: &dyn Fn(&Op, &Answer) -> bool| events.iter().filter(|e| f(&e.op, &e.answer)).count();
    let created = count(&|op, a| {
        matches!(
            (op, a),
            (Op::Create { .. }, Answer::Topic { error_code: 0, .. })
        )
    });
    let listed = count(&|_, a| matches!(a, Answer::Metadata { topics, .. } if !topics.is_empty()));
    let owners = count(&|_, a| matches!(a, Answer::Coordinator { error_code: 0, .. }));
    let read = count(&|op, a| {
        matches!(
            (op, a),
            (Op::Fetch(_), Answer::Fetched(f)) if f.error_code == 0 && !f.batches.is_empty()
        )
    });
    let lists = count(&|op, a| {
        matches!(
            (op, a),
            (Op::ListOffsets { .. }, Answer::Listed(l)) if l.error_code == 0
        )
    });
    let joined = count(&|_, a| matches!(a, Answer::Joined { error_code: 0, .. }));
    let synced = count(
        &|_, a| matches!(a, Answer::Synced { error_code: 0, assignment } if !assignment.is_empty()),
    );
    let written = run
        .history
        .group_commits
        .iter()
        .flat_map(|c| &c.writes)
        .filter(|w| {
            matches!(
                w,
                Write::GroupOffset {
                    offset: Some(_),
                    ..
                }
            )
        });
    let offsets = written.count();
    let counted = |name: &str| run.counters.get(name).copied().unwrap_or(0);
    let stable = counted("groups.reached_stable");
    let removed = REMOVED.map(|(name, least)| (name, counted(name), least));
    let too_few = removed.iter().any(|(_, count, least)| count < least);
    let none_of = NONE_OF.map(|name| (name, counted(name)));
    let acknowledged = counted("fetch.batches_acknowledged");
    let judged = counted("fetch.batches_judged");
    (created < 3
        || listed < 10
        || owners < 5
        || read < 1
        || lists < 1
        || joined < 2
        || synced < 1
        || offsets < 1
        || stable < 1
        || too_few
        || none_of.iter().any(|(_, count)| *count > 0)
        || judged * 100 < acknowledged * JUDGED_PERCENT)
        .then(|| {
            format!(
                "{created} creates, {listed} Metadata answers with topics, {owners} owners, \
             {read} fetches that returned records, {lists} offsets listed, {joined} joins and \
             {synced} assignments of groups, {offsets} offsets written, {stable} groups stable, \
             {removed:?} by name, count and floor, {none_of:?} that must be 0, and {judged} \
             of {acknowledged} stored batches that a consumer should have read"
            )
        })
}

#[test]
fn every_seed_is_clean() {
    let failures = outcomes().iter().flat_map(|(_, o)| &o.failures);
    let failures: Vec<&str> = failures.map(String::as_str).collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn every_run_does_real_work() {
    for (seed, outcome) in outcomes() {
        assert!(
            outcome.too_little.is_none(),
            "seed {seed}: too little work: {:?}; {}",
            outcome.too_little,
            replay(*seed)
        );
    }
    // A planned fault finds no work now and then, as in a run whose broker has nothing to delete.
    for (planned, acted) in JOB_FAULTS {
        let runs = outcomes().iter().map(|(_, outcome)| &outcome.counters);
        let runs = runs.filter(|counters| counters.contains_key(planned));
        let runs: Vec<bool> = runs
            .map(|counters| acted.iter().any(|name| counters.contains_key(name)))
            .collect();
        let acted = runs.iter().filter(|acted| **acted).count();
        println!(
            "{planned}: acted in {acted} of the {} runs that plan it",
            runs.len()
        );
        assert!(2 * acted >= runs.len(), "{planned} acted in too few runs");
    }
}

#[test]
fn every_path_is_reached() {
    let mut total: BTreeMap<&'static str, (u64, u64)> = BTreeMap::new();
    for (_, outcome) in outcomes() {
        for (name, count) in &outcome.counters {
            let entry = total.entry(name).or_default();
            entry.0 += count;
            entry.1 += u64::from(*count > 0);
        }
    }
    let n = seeds();
    println!("coverage over {n} seeds (total, seeds that reached it):");
    for (name, (count, reached)) in &total {
        println!("  {name:<36} {count:>8} {reached:>6}");
    }
    let missing: Vec<&&str> = REQUIRED
        .iter()
        .filter(|name| total.get(**name).is_none_or(|(count, _)| *count == 0))
        .collect();
    assert!(
        missing.is_empty(),
        "never reached in {n} seeds: {missing:?}"
    );
}
