//! Every seed of the sweep runs clean, does real work and, together, takes every path.
use crate::common::{clean, replay, run, seeds, sweep};
use manifester_cluster_sim::coverage::REQUIRED;
use manifester_cluster_sim::{Answer, Bugs, Op, Write, check_all};
use std::collections::BTreeMap;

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

#[test]
fn every_seed_is_clean() {
    let failures: Vec<String> = sweep(|seed| match &*clean(seed) {
        Ok(run) => check_all(&run.history)
            .iter()
            .map(|v| {
                format!(
                    "seed {seed}: {}: {}\n  {}",
                    v.invariant,
                    v.detail,
                    replay(seed)
                )
            })
            .collect(),
        Err(error) => vec![format!(
            "seed {seed}: the run failed: {error}\n  {}",
            replay(seed)
        )],
    })
    .into_iter()
    .flat_map(|(_, found)| found)
    .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn every_run_does_real_work() {
    for (seed, problem) in sweep(|seed| {
        let run = clean(seed);
        let Ok(run) = &*run else {
            return None;
        };
        let events = &run.history.events;
        let count = |f: &dyn Fn(&Op, &Answer) -> bool| {
            events.iter().filter(|e| f(&e.op, &e.answer)).count()
        };
        let created = count(&|op, a| {
            matches!(
                (op, a),
                (Op::Create { .. }, Answer::Topic { error_code: 0, .. })
            )
        });
        let listed =
            count(&|_, a| matches!(a, Answer::Metadata { topics, .. } if !topics.is_empty()));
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
        (created < 3
            || listed < 10
            || owners < 5
            || read < 1
            || lists < 1
            || joined < 2
            || synced < 1
            || offsets < 1
            || stable < 1)
            .then(|| {
                format!(
                    "{created} creates, {listed} Metadata answers with topics, {owners} owners, \
                 {read} fetches that returned records, {lists} offsets listed, {joined} joins and \
                 {synced} assignments of groups, {offsets} offsets written and {stable} groups stable"
                )
            })
    }) {
        assert!(
            problem.is_none(),
            "seed {seed}: too little work: {problem:?}; {}",
            replay(seed)
        );
    }
}

#[test]
fn every_path_is_reached() {
    let mut total: BTreeMap<&'static str, (u64, u64)> = BTreeMap::new();
    for (_, counters) in sweep(|seed| {
        clean(seed)
            .as_ref()
            .as_ref()
            .map(|r| r.counters.clone())
            .ok()
    }) {
        for (name, count) in counters.unwrap_or_default() {
            let entry = total.entry(name).or_default();
            entry.0 += count;
            entry.1 += u64::from(count > 0);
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
