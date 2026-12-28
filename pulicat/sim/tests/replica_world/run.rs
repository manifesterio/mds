//! Seed runner and Outcome.
use super::check::Invariants;
use super::cluster::{Cluster, Counts, Planted};
use super::plan::{
    GRACE_MS, Horizon, STALE_SLACK_MS, config, extend_plan, snapshot_plan, takes_snapshots,
};
use pulicat_core::{GarbageItem, LogPos, VirtualDest};
use pulicat_sim::{RefStats, RunReport, run};

pub(crate) fn seed_count() -> u64 {
    std::env::var("SIM_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(150)
}

pub(crate) struct Outcome {
    pub(crate) report: RunReport,
    pub(crate) late: Option<String>,
    pub(crate) counts: Counts,
    pub(crate) short_pages: u64,
    pub(crate) model: RefStats,
    pub(crate) entries: u64,
    pub(crate) txns_in_entries: u64,
    pub(crate) multi: u64,
    pub(crate) largest: usize,
    pub(crate) unanswered: u64,
    pub(crate) detail: Vec<String>,
    pub(crate) superseded: u64,
    pub(crate) lost: u64,
    pub(crate) unanswered_quiet: u64,
    pub(crate) planned: usize,
    pub(crate) extends_done: usize,
    pub(crate) snaps_planned: usize,
    pub(crate) snaps_done: usize,
    /// Pieces of garbage still in the chain long after they were due, or whose wait never started.
    pub(crate) stale_garbage: usize,
    /// Snapshot objects in the store that the chain neither publishes nor lists as garbage.
    pub(crate) orphans: usize,
    pub(crate) segments: usize,
    pub(crate) replicas_crashed: u32,
    pub(crate) replayed: u32,
    pub(crate) converged: bool,
    pub(crate) drained: bool,
}

pub(crate) fn run_seed(seed: u64, bug: Planted) -> Outcome {
    let replicas = 3 + u8::try_from(seed % 3).unwrap_or(0);
    let writers = 4 + u8::try_from(seed / 3 % 3).unwrap_or(0);
    let readers = 2 + u8::try_from(seed / 9 % 2).unwrap_or(0);
    let horizon = Horizon::of(takes_snapshots(seed));
    let plan = extend_plan(seed, horizon);
    let planned = plan.len();
    let snaps = snapshot_plan(seed, horizon);
    let snaps_planned = snaps.len();
    let mut world = Cluster::new(seed, replicas, writers, readers, plan, snaps, horizon, bug);
    world.set_faults(true);
    let mut checker = Invariants::new();
    let report = run(seed, &config(horizon), &mut world, &mut checker);
    world.add_replica_end_counts();
    let late = if report.failure.is_none() {
        checker
            .full(&world)
            .err()
            .map(|v| format!("{:?} at {:?} pos {:?}", v.kind, v.replica, v.pos))
    } else {
        None
    };
    let end = LogPos::new(u64::try_from(checker.log_len()).unwrap_or(0));
    let unanswered = |quiet: bool| world.unanswered(quiet);
    Outcome {
        late,
        counts: world.counts(),
        short_pages: world.short_pages(),
        model: checker.watch_stats(),
        entries: checker.log_len() as u64,
        txns_in_entries: checker
            .log()
            .iter()
            .map(|(_, e)| e.txns().len() as u64)
            .sum(),
        multi: checker
            .log()
            .iter()
            .filter(|(_, e)| e.txns().len() > 1)
            .count() as u64,
        largest: checker.largest(),
        unanswered: unanswered(false),
        detail: world.unanswered_detail(),
        unanswered_quiet: unanswered(true),
        superseded: world.superseded_unanswered(),
        lost: world.lost_calls(),
        planned,
        extends_done: world.plan().done(),
        snaps_planned,
        snaps_done: world.plan().snaps_done(),
        stale_garbage: checker.latest().map_or(0, |c| {
            let end = world.store_time(&VirtualDest::Meta, report.final_time);
            let stale = |g: &&pulicat_core::Garbage| {
                g.since().get() + GRACE_MS + STALE_SLACK_MS <= end.get() || g.since() > end
            };
            c.chain().garbage().iter().filter(stale).count()
        }),
        orphans: checker.latest().map_or(0, |c| {
            let chain = c.chain();
            let listed = |id| {
                chain.snapshot().is_some_and(|m| m.id() == id)
                    || chain.garbage().iter().any(
                        |g| matches!(g.item(), GarbageItem::Snapshot { id: i, .. } if *i == id),
                    )
            };
            world.snapshot_ids().filter(|id| !listed(*id)).count()
        }),
        segments: checker.latest().map_or(0, |c| c.chain().sealed().len() + 1),
        replicas_crashed: world.replicas_crashed(),
        replayed: world.replayed(end),
        converged: world.converged(end),
        drained: world.drained(),
        report,
    }
}
