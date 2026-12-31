//! The conformance suite's runner. Every file declared here exports `cases()`; the runner turns
//! each case into a test of `libtest-mimic`, so `cargo test` filters work.
//!
//! - `KAFKA_TARGET=reference` (with `KAFKA_BOOTSTRAP`) runs every case, and any failure fails.
//! - `KAFKA_TARGET=manifester`, the default, runs the cases named in `manifester.allow` and
//!   reports the others as ignored. Without `KAFKA_BOOTSTRAP` it runs them on a broker and a
//!   pulicat server it starts itself (`common::local`).
//! - `KAFKA_TLS_BOOTSTRAP` and `KAFKA_TLS_CA` name the target's TLS listener and the certificate to
//!   trust. The run of `common::local` starts its own.
//! - `CONFORMANCE_REPORT=1` also runs the other cases on `manifester`, prints the ones that pass
//!   but are not allow-listed, and never fails because of them.
//! - `CONFORMANCE_SEED` repeats the random names of an earlier run.

// A test binary has no public API: its helpers need no `# Errors` or `#[must_use]`.
#![allow(
    clippy::missing_errors_doc,
    clippy::must_use_candidate,
    clippy::doc_markdown
)]

pub mod alter_configs;
pub mod api_versions;
pub mod common;
pub mod create_partitions;
pub mod create_topics;
pub mod declared;
pub mod delete_groups;
pub mod delete_records;
pub mod delete_topics;
pub mod describe_cluster;
pub mod describe_configs;
pub mod describe_groups;
pub mod fetch;
pub mod find_coordinator;
pub mod heartbeat;
pub mod incremental_alter_configs;
pub mod init_producer_id;
pub mod join_group;
pub mod leave_group;
pub mod list_groups;
pub mod list_offsets;
pub mod lists;
pub mod metadata;
pub mod offset_commit;
pub mod offset_delete;
pub mod offset_fetch;
pub mod produce;
pub mod rebalance;
pub mod sync_group;
pub mod tls;

use std::{
    env, process,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

use libtest_mimic::{Arguments, Failed, Trial};
use mds_kafka_conformance::{Case, Ctx, Names, Target, TargetKind, allow};

/// The names of the cases that passed on `manifester` without being allow-listed.
static NOT_LISTED: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());

fn files() -> Vec<(&'static str, Vec<Case>)> {
    vec![
        ("api_versions", api_versions::cases()),
        ("create_partitions", create_partitions::cases()),
        ("create_topics", create_topics::cases()),
        ("delete_topics", delete_topics::cases()),
        ("fetch", fetch::cases()),
        ("find_coordinator", find_coordinator::cases()),
        ("init_producer_id", init_producer_id::cases()),
        ("list_offsets", list_offsets::cases()),
        ("metadata", metadata::cases()),
        ("produce", produce::cases()),
        ("alter_configs", alter_configs::cases()),
        ("delete_groups", delete_groups::cases()),
        ("delete_records", delete_records::cases()),
        ("describe_cluster", describe_cluster::cases()),
        ("describe_configs", describe_configs::cases()),
        ("describe_groups", describe_groups::cases()),
        ("heartbeat", heartbeat::cases()),
        (
            "incremental_alter_configs",
            incremental_alter_configs::cases(),
        ),
        ("join_group", join_group::cases()),
        ("leave_group", leave_group::cases()),
        ("list_groups", list_groups::cases()),
        ("offset_commit", offset_commit::cases()),
        ("offset_delete", offset_delete::cases()),
        ("offset_fetch", offset_fetch::cases()),
        ("rebalance", rebalance::cases()),
        ("sync_group", sync_group::cases()),
        ("tls", tls::cases()),
    ]
}

fn seed() -> u64 {
    if let Ok(text) = env::var("CONFORMANCE_SEED") {
        return text
            .parse()
            .unwrap_or_else(|_| fail(&format!("CONFORMANCE_SEED is not a number: {text}")));
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |d| d.as_nanos());
    u64::try_from(nanos & u128::from(u64::MAX)).unwrap_or(1)
}

fn fail(message: &str) -> ! {
    eprintln!("conformance: {message}");
    process::exit(2)
}

/// A number for a name, so that each case draws its own names from the run's seed.
fn hash(name: &str) -> u64 {
    name.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn trial(
    case: &Case,
    ctx: &Ctx,
    runtime: &tokio::runtime::Handle,
    run: bool,
    report: bool,
) -> Trial {
    let run_seed = ctx.names.seed();
    let (name, run_case) = (case.name, case.run);
    let ctx = Ctx {
        names: Names::new(ctx.names.seed() ^ hash(name)),
        ..ctx.clone()
    };
    let runtime = runtime.clone();
    Trial::test(name, move || {
        let outcome = runtime.block_on(run_case(ctx));
        match outcome {
            Ok(()) if report => {
                NOT_LISTED
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(name);
                Ok(())
            }
            Err(_) if report => Ok(()),
            Ok(()) => Ok(()),
            Err(failure) => Err(Failed::from(format!(
                "{failure}\nrepeat with CONFORMANCE_SEED={run_seed}"
            ))),
        }
    })
    .with_ignored_flag(!run)
}

fn main() {
    let args = Arguments::from_args();
    let mut target = Target::from_env().unwrap_or_else(|e| fail(&e));
    let allowed = allow::manifester().unwrap_or_else(|e| fail(&e));
    let passing = allow::reference().unwrap_or_else(|e| fail(&e));
    let report = env::var("CONFORMANCE_REPORT").is_ok_and(|v| v == "1");
    let seed = seed();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap_or_else(|e| fail(&format!("cannot start the runtime: {e}")));
    let local =
        target.kind == TargetKind::Manifester && !allowed.is_empty() && target.bootstrap.is_empty();
    let _local = local.then(|| {
        let local = common::local::start(&runtime)
            .unwrap_or_else(|e| fail(&format!("cannot start a broker and pulicat: {e}")));
        target.bootstrap.clone_from(&local.bootstrap);
        target.tls.clone_from(&local.tls);
        local
    });

    let files = files();
    let ctx = Ctx {
        target: target.clone(),
        names: Names::new(seed),
    };
    let mut trials = Vec::new();
    for case in files.iter().flat_map(|(_, cases)| cases) {
        let listed = allowed.iter().any(|name| name == case.name);
        let run = target.kind == TargetKind::Reference || listed || report;
        let report_only = report && !listed && target.kind == TargetKind::Manifester;
        trials.push(trial(case, &ctx, runtime.handle(), run, report_only));
    }
    trials.push(declared::trial());
    trials.extend(lists::trials(&files, &allowed, &passing));

    println!(
        "conformance: target {:?} at {:?}, seed {seed}",
        target.kind, target.bootstrap
    );
    let conclusion = libtest_mimic::run(&args, trials);
    let not_listed = NOT_LISTED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !not_listed.is_empty() {
        let mut names = not_listed.clone();
        names.sort_unstable();
        println!("\ncases that pass but are not in manifester.allow:");
        for name in names {
            println!("  {name}");
        }
    }
    conclusion.exit();
}
