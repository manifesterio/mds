//! Replicas over one shared virtual log, with writers that retry through other replicas, readers
//! in every mode, and an admin that extends the log during traffic, under every fault.
#![allow(
    clippy::too_many_lines,
    clippy::type_complexity,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::too_many_arguments
)]

mod admin;
mod check;
mod client;
mod cluster;
mod plan;
mod run;

use admin::AdminBug;
use admin::TRIM_STEPS;
use cluster::{Counts, Planted};
use plan::{GRACE_MS, SNAP_STEPS, takes_snapshots};
use pulicat_core::{Bug, MAX_ENTRY_BYTES, ReplicaBug, VirtualBug};
use pulicat_sim::{FaultCounts, RefCase as C, RefStats, Stop};
use run::{Outcome, run_seed, seed_count};

/// Runs each seed of one parity twice and requires the same trace hash, event count, final
/// time, fault counts, client counts and log length. The two halves are separate tests so the
/// test runner can run them side by side.
fn deterministic_seeds(parity: u64) {
    for seed in (parity..seed_count()).step_by(2) {
        let (a, b) = (run_seed(seed, Planted::None), run_seed(seed, Planted::None));
        let key = |o: &Outcome| {
            (
                o.report.hash,
                o.report.event_count,
                o.report.final_time,
                o.report.faults,
                format!("{:?}", o.counts),
                o.entries,
            )
        };
        assert_eq!(key(&a), key(&b), "seed {seed}");
    }
}

#[test]
fn faulty_runs_are_deterministic_even_seeds() {
    deterministic_seeds(0);
}

#[test]
fn faulty_runs_are_deterministic_odd_seeds() {
    deterministic_seeds(1);
}

#[test]
fn correct_replicas_hold_and_complete() {
    let n = seed_count();
    let mut faults = FaultCounts::default();
    let (mut counts, mut model) = (Counts::default(), RefStats::default());
    let (mut entries, mut txns, mut multi, mut events) = (0u64, 0u64, 0u64, 0u64);
    let (mut largest, mut big, mut short_pages) = (0usize, 0u64, 0u64);
    let (mut superseded, mut lost, mut crash_seeds, mut replay_seeds) = (0u64, 0u64, 0u64, 0u64);
    let (mut segments2, mut extends, mut planned) = (0u64, 0usize, 0usize);
    for seed in 0..n {
        let o = run_seed(seed, Planted::None);
        assert!(
            o.report.failure.is_none(),
            "seed {seed}: {:?}",
            o.report.failure
        );
        assert!(o.late.is_none(), "seed {seed}: {:?}", o.late);
        assert_eq!(o.report.stop, Stop::MaxTime, "seed {seed}");
        assert_eq!(
            o.unanswered, 0,
            "seed {seed}: calls left unanswered {:#?}",
            o.detail
        );
        assert_eq!(o.unanswered_quiet, 0, "seed {seed}");
        assert_eq!(
            o.extends_done, o.planned,
            "seed {seed}: extend did not finish"
        );
        assert!(
            o.converged,
            "seed {seed}: replicas did not reach the end of the log"
        );
        assert!(o.drained, "seed {seed}: queues or waiting reads left");
        faults.dropped += o.report.faults.dropped;
        faults.duplicated += o.report.faults.duplicated;
        faults.crashed += o.report.faults.crashed;
        faults.delayed += o.report.faults.delayed;
        faults.lost_while_down += o.report.faults.lost_while_down;
        let c = &o.counts;
        counts.submitted += c.submitted;
        counts.retargets += c.retargets;
        counts.reads_issued += c.reads_issued;
        counts.read_retargets += c.read_retargets;
        counts.dedup_immediate += c.dedup_immediate;
        counts.retry_dedup += c.retry_dedup;
        counts.too_large += c.too_large;
        counts.refused_overlap += c.refused_overlap;
        counts.refused_duplicate += c.refused_duplicate;
        counts.unavailable_txn += c.unavailable_txn;
        counts.unavailable_read += c.unavailable_read;
        counts.committed += c.committed;
        counts.aborted += c.aborted;
        counts.stale += c.stale;
        counts.linearizable += c.linearizable;
        counts.at_least += c.at_least;
        counts.at_least_waited += c.at_least_waited;
        counts.extended += c.extended;
        counts.already += c.already;
        counts.ignored_calls += c.ignored_calls;
        counts.busy_retries += c.busy_retries;
        counts.paged_on += c.paged_on;
        short_pages += o.short_pages;
        model.add(&o.model);
        entries += o.entries;
        txns += o.txns_in_entries;
        multi += o.multi;
        largest = largest.max(o.largest);
        big += u64::from(o.largest > 180_000);
        events += o.report.event_count;
        superseded += o.superseded;
        lost += o.lost;
        crash_seeds += u64::from(o.replicas_crashed > 0);
        replay_seeds += u64::from(o.replayed > 0);
        segments2 += u64::from(o.segments >= 2);
        extends += o.extends_done;
        planned += o.planned;
    }
    eprintln!("seeds {n}: events {events}, faults {faults:?}");
    eprintln!("counts {counts:?}");
    eprintln!(
        "short pages returned {short_pages}; listings that went on because a page was not exhausted {}",
        counts.paged_on
    );
    assert!(short_pages > 0 && counts.paged_on > 0);
    eprintln!("reference model {model:?}");
    let c = |case: C| (case.label(), model.get(case));
    eprintln!(
        "entries {entries}, txns in entries {txns} (avg {:.2} per entry), entries with 2+ txns {multi}",
        txns as f64 / entries.max(1) as f64
    );
    eprintln!(
        "largest entry {largest} bytes (limit {MAX_ENTRY_BYTES}); seeds with an entry over 180000 bytes {big}"
    );
    eprintln!(
        "calls superseded by a retarget {superseded}; lost to a client crash {lost}; unanswered 0"
    );
    eprintln!(
        "seeds with a replica crash {crash_seeds}; of those, a crashed replica replayed to the end of the log {replay_seeds}; seeds with 2+ segments {segments2}; extends {extends}/{planned}"
    );
    for (name, v) in [
        ("multi-txn entries", multi),
        ("too large", counts.too_large),
        ("retargets", counts.retargets),
        ("dedup immediate", counts.dedup_immediate),
        ("retry dedup", counts.retry_dedup),
        c(C::KeyExists),
        c(C::KeyMissing),
        c(C::VersionMismatch),
        ("committed", counts.committed),
        c(C::AlsoCommits),
        c(C::PutIfCommits),
        ("linearizable", counts.linearizable),
        ("at least waited", counts.at_least_waited),
        ("stale", counts.stale),
        ("extended", counts.extended),
        ("ignored duplicate calls", counts.ignored_calls),
        ("crash then replay", replay_seeds),
    ] {
        assert!(v > 0, "no coverage: {name}");
    }
    if n >= 200 {
        let rare = [
            c(C::Appends),
            c(C::MultiAppend),
            c(C::SameEntryAppends),
            c(C::AppendRetry),
            c(C::NotACounter),
            c(C::DigitsAboveMax),
            c(C::CounterOverflow),
            c(C::CounterAtMax),
            c(C::EntryExists),
            c(C::EntryExistsNoCounter),
            c(C::AlsoAborts),
            c(C::PutIfAborts),
            ("refused overlap", counts.refused_overlap),
            ("refused duplicate", counts.refused_duplicate),
            c(C::ScansStale),
            c(C::ScansLinearizable),
            c(C::ScansAtLeast),
            c(C::ScanEmptyPrefix),
            c(C::ScanFrom),
            c(C::ScanAfter),
            c(C::ScanCursor),
            c(C::ScanLimitExact),
            c(C::ScanByteCut),
            c(C::ScanEmpty),
        ];
        for (name, v) in rare {
            assert!(v > 0, "no coverage: {name}");
        }
    }
}

fn planted_sweep(name: &str, bug: Planted) {
    planted_sweep_until(name, bug, usize::MAX);
}

/// Like `planted_sweep`, but stops scanning seeds once `enough` of them caught the bug, for
/// the bugs that only the runs with snapshots can show.
fn planted_sweep_until(name: &str, bug: Planted, enough: usize) {
    planted_sweep_over(name, bug, enough, seed_count());
}

fn planted_sweep_over(name: &str, bug: Planted, enough: usize, n: u64) {
    let mut hits = Vec::new();
    let mut scanned = 0;
    for seed in 0..n {
        scanned += 1;
        let o = run_seed(seed, bug);
        if o.report.failure.is_some() || o.late.is_some() {
            hits.push(o);
            if hits.len() >= enough {
                break;
            }
        }
    }
    eprintln!(
        "{name}: violation in {} of {scanned} seeds ({}/10000)",
        hits.len(),
        hits.len() as u64 * 10_000 / scanned
    );
    let first = hits.first().expect("bug not caught");
    let what = first
        .report
        .failure
        .clone()
        .map(|f| format!("event_index={} {}", f.event_index, f.message))
        .or(first.late.clone());
    eprintln!("{name}: first seed={} {what:?}", first.report.seed);
    let again = run_seed(first.report.seed, bug);
    assert_eq!(
        (
            again.report.failure.clone(),
            again.report.hash,
            again.late.clone()
        ),
        (
            first.report.failure.clone(),
            first.report.hash,
            first.late.clone()
        )
    );
}

#[test]
fn early_commit_is_caught() {
    planted_sweep("early-commit", Planted::Replica(ReplicaBug::EarlyCommit));
}

#[test]
fn unsynced_linearizable_read_is_caught() {
    planted_sweep(
        "skip-tail-check",
        Planted::Replica(ReplicaBug::SkipTailCheck),
    );
}

#[test]
fn at_least_off_by_one_is_caught() {
    planted_sweep(
        "at-least-off-by-one",
        Planted::Replica(ReplicaBug::AtLeastOffByOne),
    );
}

#[test]
fn short_page_is_end_is_caught() {
    planted_sweep("short-page-is-end", Planted::Loglet(Bug::ShortPageIsEnd));
}

#[test]
fn bypassed_chain_age_guard_is_caught() {
    planted_sweep_until(
        "no-chain-guard",
        Planted::Virtual(VirtualBug::NoChainGuard),
        20,
    );
}

/// Only a run with snapshots in which a replica's clock stops can show this one, and few of those
/// do, so this looks at more seeds and stops at the first.
#[test]
fn using_late_replies_is_caught() {
    let bug = Planted::Virtual(VirtualBug::UseLateReplies);
    planted_sweep_over("use-late-replies", bug, 1, seed_count().max(2000));
}

#[test]
fn trim_ignoring_the_grace_is_caught() {
    planted_sweep_until(
        "trim-ignores-grace",
        Planted::Admin(AdminBug::TrimIgnoresGrace),
        20,
    );
}

#[test]
fn publishing_before_the_upload_completes_is_caught() {
    planted_sweep_until(
        "publish-before-complete",
        Planted::Admin(AdminBug::PublishBeforeComplete),
        20,
    );
}

#[test]
fn trimming_without_marking_is_caught() {
    planted_sweep_until(
        "trim-without-mark",
        Planted::Admin(AdminBug::TrimWithoutMark),
        20,
    );
}

/// With snapshots, trims, reloads and long stalls in the mix, every run stays correct and every
/// planned snapshot ends, every replica reaches the end of the log and no garbage is left
/// overdue.
#[test]
fn snapshots_and_trims_hold_under_faults() {
    for seed in (0..seed_count()).filter(|s| takes_snapshots(*s)) {
        let o = run_seed(seed, Planted::None);
        assert!(
            o.report.failure.is_none(),
            "seed {seed}: {:?}",
            o.report.failure
        );
        assert!(o.late.is_none(), "seed {seed}: {:?}", o.late);
        assert_eq!(o.report.stop, Stop::MaxTime, "seed {seed}");
        assert_eq!(o.unanswered, 0, "seed {seed}: {:#?}", o.detail);
        assert_eq!(o.extends_done, o.planned, "seed {seed}: extend unfinished");
        assert_eq!(
            o.snaps_done, o.snaps_planned,
            "seed {seed}: snapshots unfinished"
        );
        assert_eq!(o.stale_garbage, 0, "seed {seed}: garbage never trimmed");
        assert!(o.converged, "seed {seed}: a replica did not reach the end");
        assert!(o.drained, "seed {seed}: queues or waiting reads left");
    }
}

/// What the runs of a set of seeds reached.
#[derive(Default)]
struct Reached {
    counts: Counts,
    stalls: u64,
    long_stall_seeds: u64,
    garbage_kinds: u64,
    orphans: usize,
}

impl Reached {
    fn run(seed: u64) -> Self {
        let o = run_seed(seed, Planted::None);
        assert!(
            o.report.failure.is_none() && o.late.is_none(),
            "seed {seed}: {:?} {:?}",
            o.report.failure,
            o.late
        );
        assert_eq!(
            o.snaps_done, o.snaps_planned,
            "seed {seed}: snapshots unfinished"
        );
        let c = o.counts;
        Self {
            counts: Counts {
                snapshots_published: c.snapshots_published,
                snapshots_abandoned: c.snapshots_abandoned,
                snapshots_superseded: c.snapshots_superseded,
                loglets_trimmed: c.loglets_trimmed,
                snapshot_objects_trimmed: c.snapshot_objects_trimmed,
                loads_from_snapshot: c.loads_from_snapshot,
                lagging_reloads: c.lagging_reloads,
                replica_crash_mid_snapshot: c.replica_crash_mid_snapshot,
                admin_crash_snap: c.admin_crash_snap,
                janitor_crash_trim: c.janitor_crash_trim,
                late: c.late,
                stamped: c.stamped,
                ..Counts::default()
            },
            stalls: o.report.faults.stalled,
            long_stall_seeds: u64::from(o.report.faults.longest_stall > GRACE_MS * 1_000_000),
            garbage_kinds: u64::from(c.loglets_trimmed > 0 && c.snapshot_objects_trimmed > 0),
            orphans: o.orphans,
        }
    }

    fn add(&mut self, o: &Self) {
        let (a, b) = (&mut self.counts, &o.counts);
        a.snapshots_published += b.snapshots_published;
        a.snapshots_abandoned += b.snapshots_abandoned;
        a.snapshots_superseded += b.snapshots_superseded;
        a.loglets_trimmed += b.loglets_trimmed;
        a.snapshot_objects_trimmed += b.snapshot_objects_trimmed;
        a.loads_from_snapshot += b.loads_from_snapshot;
        a.lagging_reloads += b.lagging_reloads;
        a.replica_crash_mid_snapshot += b.replica_crash_mid_snapshot;
        a.late += b.late;
        a.stamped += b.stamped;
        for i in 0..SNAP_STEPS {
            a.admin_crash_snap[i] += b.admin_crash_snap[i];
        }
        for i in 0..TRIM_STEPS {
            a.janitor_crash_trim[i] += b.janitor_crash_trim[i];
        }
        self.stalls += o.stalls;
        self.long_stall_seeds += o.long_stall_seeds;
        self.garbage_kinds += o.garbage_kinds;
        self.orphans += o.orphans;
    }
}

/// Every path of snapshots and trims is reached by some run of the seed set. Snapshot objects
/// that nothing lists are counted and printed: an object completed after its attempt was
/// trimmed stays.
#[test]
fn snapshot_and_trim_paths_are_all_reached() {
    const THREADS: u64 = 4;
    let n = seed_count().clamp(1000, 2000);
    let mut total = Reached::default();
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..THREADS)
            .map(|t| {
                scope.spawn(move || {
                    let mut sum = Reached::default();
                    for seed in (t..n).step_by(THREADS as usize) {
                        sum.add(&Reached::run(seed));
                    }
                    sum
                })
            })
            .collect();
        for worker in workers {
            total.add(&worker.join().unwrap());
        }
    });
    let Reached {
        counts,
        stalls,
        long_stall_seeds,
        garbage_kinds,
        orphans,
    } = total;
    eprintln!("seeds {n}: {counts:?}");
    eprintln!("stalls {stalls}, seeds with a stall longer than the grace {long_stall_seeds}");
    eprintln!(
        "seeds that trimmed both kinds of garbage {garbage_kinds}; orphan snapshot objects at the end {orphans}"
    );
    for (name, v) in [
        ("snapshot published", counts.snapshots_published),
        ("snapshot abandoned", counts.snapshots_abandoned),
        ("loglet trimmed", counts.loglets_trimmed),
        ("snapshot object trimmed", counts.snapshot_objects_trimmed),
        (
            "replica started from a snapshot",
            counts.loads_from_snapshot,
        ),
        ("lagging replica reloaded", counts.lagging_reloads),
        (
            "replica crashed mid-snapshot",
            counts.replica_crash_mid_snapshot,
        ),
        ("late loglet reply not used", counts.late),
        ("garbage's wait started", counts.stamped),
        ("stall longer than the grace", long_stall_seeds),
        ("trim of both kinds in one run", garbage_kinds),
    ] {
        assert!(v > 0, "no coverage: {name}");
    }
    for (step, crashes) in counts.admin_crash_snap.iter().enumerate() {
        assert!(
            *crashes > 0,
            "no coverage: admin crash in snapshot step {step}"
        );
    }
    for (step, crashes) in counts.janitor_crash_trim.iter().enumerate() {
        assert!(
            *crashes > 0,
            "no coverage: janitor crash in trim step {step}"
        );
    }
}

/// Prints the trace hash of seeds 0 and 1 when `PIN_HASH=1`. The split plan compares these
/// hashes before and after a structural change.
#[test]
fn pin_prints_seed_hashes() {
    if std::env::var("PIN_HASH").ok().as_deref() != Some("1") {
        return;
    }
    for seed in 0..2 {
        let outcome = run_seed(seed, Planted::None);
        eprintln!("pin replica_world seed {seed} {:016x}", outcome.report.hash);
    }
}
