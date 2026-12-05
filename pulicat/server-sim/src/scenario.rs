//! A whole run from one seed: several servers on one virtual table, a few clients, and a plan of
//! faults. Everything the seed decides is drawn up front or from per-host streams, so the same
//! seed does the same thing.
use crate::harness::{Action, AdminCall, Harness, Timed, trim_grace};
use crate::history::{AbortKind, Cond, Event, Outcome, Violation};
use crate::hooks::CrashPoint;
use crate::invariants::{check_answered, check_serving, check_snapshot_contents};
use crate::lin::{LIN_OUT_OF_STEPS, LIN_TOO_LONG, check_linearizable};
use crate::reference::{check_reference, durable_log, landed};
use crate::stores::LinkFaults;
use pulicat_sim::{Rng, sub_seed};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

pub use crate::harness::{Bugs, World};

pub use crate::invariants::{PATIENCE_MS, SETTLE_MS};

const SERVERS: [&str; 3] = ["s0", "s1", "s2"];
const CLIENTS: [&str; 4] = ["c0", "c1", "c2", "c3"];

/// What a run did: the world it ran in, what the clients did and how it ended.
#[derive(Debug)]
pub struct Run {
    pub world: World,
    pub history: Vec<Event>,
    /// When the faults ended, in simulated milliseconds.
    pub heal_ms: u64,
    /// Why the simulation stopped early, if it did.
    pub error: Option<String>,
}

/// The mix of a client's calls.
async fn workload(
    mut client: crate::harness::Client,
    keys: Vec<String>,
    (calls, pace_ms): (u64, u64),
    healed: crate::harness::Signal,
    plan_done: crate::harness::Signal,
) {
    let me = client.index();
    for n in 0..calls {
        tokio::time::sleep(Duration::from_millis(client.below(pace_ms))).await;
        let key = keys
            .get(usize::try_from(client.below(keys.len() as u64)).unwrap_or(0))
            .cloned()
            .unwrap_or_default();
        let value = format!("c{me}-{n}");
        match client.below(100) {
            0..35 => {
                client.put(&key, value.as_bytes(), Cond::None).await;
            }
            35..60 => {
                let cond = match client.below(3) {
                    0 => Cond::NotExists,
                    1 => Cond::Exists,
                    _ => client.version_of(&key).unwrap_or(Cond::Exists),
                };
                client.put(&key, value.as_bytes(), cond).await;
            }
            60..85 => {
                client.get_linearizable(&key).await;
            }
            _ => {
                let floor = client.below(client.high().saturating_add(1));
                client.get_at_least(&key, floor).await;
            }
        }
    }
    healed.wait().await;
    for key in &keys {
        client.get_linearizable_patiently(key).await;
    }
    // Once everything the plan does is over, every server has to answer a read of its own:
    // those that restarted, reloaded or were trimmed past must serve from a snapshot.
    plan_done.wait().await;
    let key = keys.first().cloned().unwrap_or_default();
    for server in 0..SERVERS.len() {
        client.pin(Some(server));
        client.get_linearizable_patiently(&key).await;
    }
    client.pin(None);
}

/// `episodes` faults, each an action at a time in `from_ms..from_ms + span_ms`, and the action
/// that ends it a little later.
fn episodes(
    rng: &mut Rng,
    clients: usize,
    (from_ms, span_ms): (u64, u64),
    count: u64,
) -> Vec<Timed> {
    let mut plan = Vec::new();
    let at = |plan: &mut Vec<Timed>, at_ms: u64, action| plan.push(Timed { at_ms, action });
    for _ in 0..count {
        let start = from_ms + rng.below(span_ms);
        let length = rng.range(200, 2500);
        let server = usize::try_from(rng.below(SERVERS.len() as u64)).unwrap_or(0);
        let client = usize::try_from(rng.below(clients as u64)).unwrap_or(0);
        match rng.below(9) {
            0 => {
                at(&mut plan, start, Action::Partition(client, server));
                at(&mut plan, start + length, Action::Repair(client, server));
            }
            1 => {
                at(&mut plan, start, Action::Hold(client, server));
                at(&mut plan, start + length, Action::Release(client, server));
            }
            2 => {
                at(&mut plan, start, Action::Crash(server));
                at(&mut plan, start + length, Action::Restart(server));
            }
            3 => at(&mut plan, start, Action::Bounce(server)),
            4 => at(&mut plan, start, Action::Skew(rng.range(1, 300))),
            5 => {
                // One server loses the stores, or all of them do.
                let all = rng.chance(500_000);
                for s in (0..SERVERS.len()).filter(|s| all || *s == server) {
                    at(&mut plan, start, Action::CutOff(s, true));
                    at(&mut plan, start + length, Action::CutOff(s, false));
                }
            }
            6 => {
                // The snapshot store alone is out of reach.
                at(&mut plan, start, Action::CutOffSnapshots(server, true));
                at(
                    &mut plan,
                    start + length,
                    Action::CutOffSnapshots(server, false),
                );
            }
            _ => {
                let faults = LinkFaults {
                    delay_ppm: u32::try_from(rng.below(400_000)).unwrap_or(0),
                    error_ppm: u32::try_from(rng.below(80_000)).unwrap_or(0),
                    indeterminate_ppm: u32::try_from(rng.below(60_000)).unwrap_or(0),
                    lost_answer_ppm: u32::try_from(rng.below(10_000)).unwrap_or(0),
                    stall_ppm: u32::try_from(rng.below(3_000)).unwrap_or(0),
                };
                at(&mut plan, start, Action::Faults(server, faults));
                at(
                    &mut plan,
                    start + length,
                    Action::Faults(server, LinkFaults::default()),
                );
            }
        }
    }
    plan
}

/// When trim runs: a snapshot makes loglets garbage, and a server may still hold the chain it
/// read before and use the loglets it lists for as long as its copy is young (60 seconds), so
/// the loglets are not deleted before that time has passed.
pub const LATE_MS: u64 = 65_000;

/// What a run does: how many clients make how many calls over which keys, how long messages
/// take, when the faults end, and the actions of the faults.
#[derive(Clone, Debug)]
pub struct Setup {
    pub clients: usize,
    pub keys: u64,
    pub calls: u64,
    /// A client waits up to this long, in milliseconds, before each call.
    pub pace_ms: u64,
    /// The shortest and longest time a message takes, in milliseconds.
    pub latency: (u64, u64),
    pub heal_ms: u64,
    pub plan: Vec<Timed>,
}

/// How much longer than the default a run goes. `None` keeps what the seed draws.
#[derive(Clone, Copy, Debug, Default)]
pub struct Depth {
    /// Calls per client.
    pub calls: Option<u64>,
    /// Simulated milliseconds until the faults heal.
    pub duration_ms: Option<u64>,
}

/// How long one round of snapshots, trims and faults takes in a long run: a trim comes at
/// least a snapshot's loglet age (60 seconds) after the snapshot, with room to spare.
const ROUND_MS: u64 = 70_000;

impl Setup {
    /// A setup drawn from `seed`.
    pub fn random(seed: u64) -> Self {
        Self::random_with(seed, Depth::default())
    }

    /// A setup drawn from `seed`, with the calls and the time asked for in `depth`. The draws
    /// of the default setup come first and are the same; the extra rounds of a longer run
    /// draw from a stream of their own.
    pub fn random_with(seed: u64, depth: Depth) -> Self {
        let mut rng = Rng::new(sub_seed(seed ^ 0x5ce_11a));
        let clients = usize::try_from(rng.range(2, 4)).unwrap_or(2);
        let keys = rng.range(3, 5);
        let drawn_calls = rng.range(14, 22);
        let min_ms = rng.range(0, 3);
        let max_ms = min_ms + rng.range(2, 40);
        let early = rng.range(6_000, 12_000);
        let drawn_heal = LATE_MS + rng.range(4_000, 8_000);
        let count = rng.range(10, 20);
        let mut plan = episodes(&mut rng, clients, (0, early * 9 / 10), count);
        // Faults while trim runs.
        let count = rng.range(3, 6);
        plan.extend(episodes(&mut rng, clients, (LATE_MS, 4_500), count));
        let grace_ms = u64::try_from(trim_grace(seed).as_millis()).unwrap_or(u64::MAX);
        let calls = depth.calls.unwrap_or(drawn_calls);
        let heal_ms = depth
            .duration_ms
            .map_or(drawn_heal, |d| d.max(LATE_MS + 8_000));
        plan.extend(admin_plan(&mut rng, grace_ms, heal_ms));
        let mut pace_ms = 200;
        if depth.duration_ms.is_some() {
            plan.extend(more_rounds(seed, clients, grace_ms, heal_ms));
            // Spread the calls over most of the run.
            pace_ms = pace_ms.max(heal_ms * 8 / 5 / calls.max(1));
        }
        Self {
            clients,
            keys,
            calls,
            pace_ms,
            latency: (min_ms, max_ms),
            heal_ms,
            plan,
        }
    }
}

/// Rounds after the first 70 seconds: each has faults, a snapshot, sometimes extends, a clock
/// jump past the grace period and trims at least 62 seconds after the snapshot, and faults
/// while the trims run. Rounds stop early enough that their trims end before the heal.
fn more_rounds(seed: u64, clients: usize, grace_ms: u64, heal_ms: u64) -> Vec<Timed> {
    let mut rng = Rng::new(sub_seed(seed ^ 0x10_9e57));
    let server = |rng: &mut Rng| usize::try_from(rng.below(SERVERS.len() as u64)).unwrap_or(0);
    let mut plan = Vec::new();
    let mut start = LATE_MS + 5_000;
    while start + ROUND_MS + 2_000 <= heal_ms {
        let count = rng.range(8, 16);
        plan.extend(episodes(&mut rng, clients, (start, 55_000), count));
        for _ in 0..rng.below(3) {
            let call = AdminCall::Extend {
                table: u8::try_from(rng.below(4)).unwrap_or(0),
                stale: rng.chance(150_000),
            };
            let at = start + rng.range(100, 40_000);
            plan.push(timed(at, Action::Operator(server(&mut rng), call)));
        }
        let snapshot = start + rng.range(0, 1_500);
        if rng.chance(300_000) {
            let point = CrashPoint::AfterPart(0);
            plan.push(timed(snapshot - 1, Action::Arm(server(&mut rng), point)));
        }
        plan.push(timed(
            snapshot,
            Action::Operator(server(&mut rng), AdminCall::Snapshot),
        ));
        plan.push(timed(
            snapshot + 62_000,
            Action::Skew(grace_ms + rng.range(1_000, 20_000)),
        ));
        let trims = snapshot + 63_000;
        let count = rng.range(3, 6);
        plan.extend(episodes(&mut rng, clients, (trims, 3_000), count));
        for _ in 0..rng.range(1, 3) {
            let at = trims + rng.range(0, 3_000);
            plan.push(timed(
                at,
                Action::Operator(server(&mut rng), AdminCall::Trim),
            ));
        }
        start += ROUND_MS;
    }
    plan
}

/// Runs the seed: servers, clients and faults all drawn from it, with the defects in `bugs`.
pub fn run(seed: u64, bugs: Bugs) -> Run {
    run_with(seed, bugs, Depth::default())
}

/// Like `run`, with the calls and the time asked for in `depth`.
pub fn run_with(seed: u64, bugs: Bugs, depth: Depth) -> Run {
    let mut setup = Setup::random_with(seed, depth);
    if bugs.lone_clock_jump {
        // One server's clock runs an hour ahead; before the others' clocks jump, it asks for a
        // trim, which finds every item of the earlier snapshots ripe.
        let server = usize::try_from(sub_seed(seed ^ 0x10ae) % SERVERS.len() as u64).unwrap_or(0);
        let hour = 3_600_000;
        setup
            .plan
            .push(timed(300, Action::SkewServer(server, hour)));
        setup
            .plan
            .push(timed(3_400, Action::Admin(server, AdminCall::Trim)));
    }
    execute(seed, bugs, setup)
}

fn timed(at_ms: u64, action: Action) -> Timed {
    Timed { at_ms, action }
}

/// The admin calls of a run: a snapshot while one server is cut off from the stores, extends,
/// a second snapshot, a jump of the clocks past the grace period and trims, with crashes armed
/// at some of them; then, once the faults have ended, a snapshot, a trim and restarts.
fn admin_plan(rng: &mut Rng, grace_ms: u64, heal_ms: u64) -> Vec<Timed> {
    let mut plan = Vec::new();
    let server = |rng: &mut Rng| usize::try_from(rng.below(SERVERS.len() as u64)).unwrap_or(0);
    let lagger = server(rng);
    let cut = rng.range(100, 800);
    let snap1 = cut + rng.range(500, 1_500);
    let first = (lagger + 1 + usize::try_from(rng.below(2)).unwrap_or(0)) % SERVERS.len();
    if rng.chance(600_000) {
        plan.push(timed(cut, Action::CutOff(lagger, true)));
        let end = snap1 + rng.range(500, 2_500);
        plan.push(timed(end, Action::CutOff(lagger, false)));
    }
    if rng.chance(400_000) {
        let point = if rng.chance(500_000) {
            CrashPoint::AfterPart(0)
        } else {
            CrashPoint::AfterComplete
        };
        plan.push(timed(snap1 - 1, Action::Arm(first, point)));
    }
    plan.push(timed(snap1, Action::Operator(first, AdminCall::Snapshot)));
    for _ in 0..rng.below(3) {
        let call = AdminCall::Extend {
            table: u8::try_from(rng.below(4)).unwrap_or(0),
            stale: rng.chance(150_000),
        };
        plan.push(timed(
            rng.range(100, 2_500),
            Action::Operator(server(rng), call),
        ));
    }
    let snap2 = rng.range(snap1 + 300, 2_800);
    plan.push(timed(
        snap2,
        Action::Operator(server(rng), AdminCall::Snapshot),
    ));
    if rng.chance(350_000) {
        let loader = server(rng);
        plan.push(timed(
            snap2 + 500,
            Action::Arm(loader, CrashPoint::DuringLoad),
        ));
        plan.push(timed(snap2 + 520, Action::Bounce(loader)));
    }
    // The clocks jump past the grace period once the loglets the snapshots dropped are old
    // enough to delete.
    plan.push(timed(
        LATE_MS - 500,
        Action::Skew(grace_ms + rng.range(1_000, 20_000)),
    ));
    for _ in 0..rng.range(1, 3) {
        let (trimmer, at) = (server(rng), rng.range(LATE_MS, LATE_MS + 3_500));
        if rng.chance(400_000) {
            let point = CrashPoint::AfterDeletes(1 + u32::try_from(rng.below(2)).unwrap_or(0));
            plan.push(timed(at - 1, Action::Arm(trimmer, point)));
        }
        plan.push(timed(at, Action::Operator(trimmer, AdminCall::Trim)));
    }
    plan.push(timed(
        heal_ms + 300,
        Action::Operator(server(rng), AdminCall::Snapshot),
    ));
    plan.push(timed(heal_ms + 1_500, Action::Bounce(server(rng))));
    plan.push(timed(heal_ms + 2_500, Action::Bounce(server(rng))));
    plan
}

/// Runs `setup` with the defects in `bugs`.
pub fn execute(seed: u64, bugs: Bugs, setup: Setup) -> Run {
    let Setup {
        clients,
        keys,
        calls,
        pace_ms,
        latency,
        heal_ms,
        plan,
    } = setup;
    let mut plan = plan;
    plan.push(Timed {
        at_ms: heal_ms,
        action: Action::Heal,
    });
    let keys: Vec<String> = (0..keys).map(|k| format!("k{k}")).collect();
    let mut harness = Harness::configured(seed, bugs, latency.0, latency.1);
    for name in SERVERS {
        harness.server(name);
    }
    for name in CLIENTS.iter().take(clients) {
        let (keys, healed) = (keys.clone(), harness.healed.clone());
        let plan_done = harness.plan_done.clone();
        harness.client_of(name, SERVERS.to_vec(), move |client| {
            workload(client, keys, (calls, pace_ms), healed, plan_done)
        });
    }
    harness.admin_client("admin", SERVERS.to_vec());
    let error = harness.run_plan(plan).err().map(|e| e.to_string());
    let heal_ms = harness.healed_at().unwrap_or(heal_ms);
    let history = harness.world.history();
    Run {
        world: harness.world,
        history,
        heal_ms,
        error,
    }
}

/// Every invariant, each checked on its own, so a run that breaks several reports all of them.
pub fn check_all(run: &Run) -> Vec<Violation> {
    check_noting(run).0
}

/// `check_all`, and whether the linearizability search ran out of steps and so decided nothing.
pub fn check_noting(run: &Run) -> (Vec<Violation>, bool) {
    let mut lin_gave_up = false;
    let mut found = Vec::new();
    if let Some(error) = &run.error {
        found.push(Violation::new("simulation", error.clone()));
    }
    for event in &run.history {
        if let Outcome::Failed(why) = &event.outcome
            && matches!(why.as_str(), "Internal" | "InvalidArgument")
        {
            found.push(Violation::new("status", format!("{event:?}")));
        }
    }
    found.extend(check_answered(&run.history, run.heal_ms));
    found.extend(run.world.violations());
    if let Err(violation) = check_serving(&run.world.serving()) {
        found.push(violation);
    }
    if let Err(violation) = check_linearizable(&run.history) {
        if gave_up(&violation) {
            lin_gave_up = true;
        } else {
            found.push(violation);
        }
    }
    match durable_log(&run.world.meta, &run.world.loglets) {
        Ok(log) => {
            if let Err(violation) = check_reference(&run.history, &log) {
                found.push(violation);
            }
            match run.world.chain_history() {
                Ok(chains) => {
                    let objects = run.world.snapshots.completed();
                    if let Err(violation) = check_snapshot_contents(&chains, &objects, &log) {
                        found.push(violation);
                    }
                }
                Err(e) => found.push(Violation::new("reference", format!("chain: {e:?}"))),
            }
        }
        Err(violation) => found.push(violation),
    }
    (found, lin_gave_up)
}

/// Whether the linearizability search stopped for lack of steps or room and so says nothing. The
/// reference check, which needs no search, still covers every answer in such a history.
fn gave_up(violation: &Violation) -> bool {
    violation.detail == LIN_OUT_OF_STEPS || violation.detail == LIN_TOO_LONG
}

/// The counters `coverage` reports that a short sweep must all reach.
pub const COMMON: &[&str] = &[
    "commits",
    "aborts.key_exists",
    "aborts.key_missing",
    "aborts.version_mismatch",
    "reads.linearizable",
    "reads.at_least",
    "servers.committed",
    "unknown.committed",
    "unknown.not_committed",
    "log.duplicates_skipped",
    "client.timeouts",
    "client.retries",
    "client.unknown_outcomes",
    "net.partitions",
    "net.holds",
    "crashes",
    "restarts",
    "bounces",
    "clock.skew_bumps",
    "loglets.delay",
    "loglets.error",
    "loglets.indeterminate",
    "loglets.partitioned",
    "extends.done",
    "extends.failed",
    "snapshots.done",
    "snapshots.failed",
    "snapshots.reloads",
    "snapshots.startup_loads",
    "trims.done",
    "trims.failed",
    "trims.loglets_deleted",
    "trims.snapshots_deleted",
    "crash.mid_snapshot",
    "crash.mid_trim",
    "crash.mid_reload",
    "crash.mid_startup_load",
];

/// The counters that only a long sweep is sure to reach: faults that fire rarely, or on the
/// store a server touches seldom.
pub const RARE: &[&str] = &[
    "loglets.lost_answer",
    "loglets.stall",
    "meta.delay",
    "meta.error",
    "meta.indeterminate",
    "meta.lost_answer",
    "meta.stall",
    "meta.partitioned",
    "snapshots.delay",
    "snapshots.error",
    "snapshots.indeterminate",
    "snapshots.lost_answer",
    "snapshots.stall",
    "snapshots.partitioned",
];

/// How often each thing happened in the run: faults that fired, the client's retries, how calls
/// ended, which servers committed.
pub fn coverage(run: &Run) -> BTreeMap<&'static str, u64> {
    let mut counts: BTreeMap<&'static str, u64> =
        COMMON.iter().chain(RARE).map(|name| (*name, 0)).collect();
    for (name, count) in run.world.counters.all() {
        *counts.entry(name).or_default() += count;
    }
    let log = durable_log(&run.world.meta, &run.world.loglets).unwrap_or_default();
    let mut servers = BTreeSet::new();
    for event in &run.history {
        let name = match (&event.outcome, event.op) {
            (Outcome::Committed { .. }, _) => {
                servers.insert(event.server);
                "commits"
            }
            (Outcome::Aborted(info), _) => match info.kind {
                AbortKind::KeyExists => "aborts.key_exists",
                AbortKind::KeyMissing => "aborts.key_missing",
                AbortKind::VersionMismatch(_) => "aborts.version_mismatch",
            },
            (Outcome::Value { .. }, "get_at_least") => "reads.at_least",
            (Outcome::Value { .. }, _) => "reads.linearizable",
            (Outcome::Unknown, _) if landed(event, &log) => "unknown.committed",
            (Outcome::Unknown, _) => "unknown.not_committed",
            _ => continue,
        };
        *counts.entry(name).or_default() += 1;
    }
    *counts.entry("servers.committed").or_default() += servers.len() as u64;
    if check_linearizable(&run.history).is_err_and(|v| gave_up(&v)) {
        *counts.entry("lin.gave_up").or_default() += 1;
    }
    if let Ok(stats) = check_reference(&run.history, &log) {
        *counts.entry("log.duplicates_skipped").or_default() +=
            stats.dup_same_entry + stats.dup_earlier_entry;
    }
    counts
}
