//! A whole run from one seed: several servers on one virtual table, a few clients, and a plan of
//! faults. Everything the seed decides is drawn up front or from per-host streams, so the same
//! seed does the same thing.
use crate::harness::{Action, Harness, Timed};
use crate::history::{AbortKind, Cond, Event, Outcome, Violation};
use crate::lin::check_linearizable;
use crate::reference::{check_reference, durable_log, landed};
use crate::stores::LinkFaults;
use pulicat_sim::{Rng, sub_seed};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

pub use crate::harness::{Bugs, World};

/// How long after the faults end a submit has to find a server that takes it.
pub const SETTLE_MS: u64 = 3_000;

/// A call that is still unanswered this long after the faults ended is lost.
pub const PATIENCE_MS: u64 = 60_000;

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
    calls: u64,
    healed: crate::harness::Signal,
) {
    let me = client.index();
    for n in 0..calls {
        tokio::time::sleep(Duration::from_millis(client.below(200))).await;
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
}

/// The faults of a run, as actions at times, and the time they all end.
fn plan(rng: &mut Rng, clients: usize, heal_ms: u64) -> Vec<Timed> {
    let mut plan = Vec::new();
    let at = |plan: &mut Vec<Timed>, at_ms: u64, action| plan.push(Timed { at_ms, action });
    let episodes = rng.range(10, 20);
    for _ in 0..episodes {
        let start = rng.below(heal_ms.saturating_mul(9) / 10);
        let length = rng.range(200, 2500);
        let server = usize::try_from(rng.below(SERVERS.len() as u64)).unwrap_or(0);
        let client = usize::try_from(rng.below(clients as u64)).unwrap_or(0);
        match rng.below(8) {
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
    at(&mut plan, heal_ms, Action::Heal);
    plan
}

/// Runs the seed: servers, clients and faults all drawn from it, with the defects in `bugs`.
pub fn run(seed: u64, bugs: Bugs) -> Run {
    let mut rng = Rng::new(sub_seed(seed ^ 0x5ce_11a));
    let clients = usize::try_from(rng.range(2, 4)).unwrap_or(2);
    let key_count = rng.range(3, 5);
    let calls = rng.range(14, 22);
    let min_ms = rng.range(0, 3);
    let max_ms = min_ms + rng.range(2, 40);
    let heal_ms = rng.range(6_000, 12_000);
    let keys: Vec<String> = (0..key_count).map(|k| format!("k{k}")).collect();
    let plan = plan(&mut rng, clients, heal_ms);

    let mut harness = Harness::configured(seed, bugs, min_ms, max_ms);
    for name in SERVERS {
        harness.server(name);
    }
    for name in CLIENTS.iter().take(clients) {
        let (keys, healed) = (keys.clone(), harness.healed.clone());
        harness.client_of(name, SERVERS.to_vec(), move |client| {
            workload(client, keys, calls, healed)
        });
    }
    let error = harness.run_plan(plan).err().map(|e| e.to_string());
    let heal_ms = harness.healed_at().unwrap_or(0);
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
        let unanswered = match event.outcome {
            // A read that waits for an answer however long it takes and still has none, or a
            // call that began after the servers had time to settle and ended without one.
            Outcome::Failed(_) => {
                event.start_ms >= run.heal_ms.saturating_add(SETTLE_MS)
                    || event.end_ms >= run.heal_ms.saturating_add(PATIENCE_MS)
            }
            Outcome::Unknown => event.start_ms >= run.heal_ms.saturating_add(SETTLE_MS),
            _ => false,
        };
        if unanswered {
            found.push(Violation::new("answered", format!("{event:?}")));
        }
    }
    if let Err(violation) = check_linearizable(&run.history) {
        found.push(violation);
    }
    match durable_log(&run.world.meta, &run.world.loglets) {
        Ok(log) => {
            if let Err(violation) = check_reference(&run.history, &log) {
                found.push(violation);
            }
        }
        Err(violation) => found.push(violation),
    }
    found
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
    if let Ok(stats) = check_reference(&run.history, &log) {
        *counts.entry("log.duplicates_skipped").or_default() +=
            stats.dup_same_entry + stats.dup_earlier_entry;
    }
    counts
}
