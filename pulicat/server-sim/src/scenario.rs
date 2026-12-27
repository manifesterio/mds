//! A whole run from one seed: several servers on one virtual table, a few clients, and a plan of
//! faults. Everything the seed decides is drawn up front or from per-host streams, so the same
//! seed does the same thing.
use crate::harness::{Action, AdminCall, Client, Guard, Harness, Step, Timed, trim_grace};
use crate::history::{AbortKind, Cond, Event, Outcome, ScanAsk, ScanFrom, Sent, Violation};
use crate::hooks::CrashPoint;
use crate::invariants::{check_answered, check_serving, check_snapshot_contents};
use crate::lin::{LIN_OUT_OF_STEPS, LIN_TOO_LONG, check_linearizable};
use crate::reference::{check_reference, durable_log, landed};
use crate::stores::LinkFaults;
use pulicat_server::pb;
use pulicat_sim::{RefCase, Rng, sub_seed};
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

/// The counter keys of the append calls. They and the keys under them (`q0/…`) are kept apart
/// from the keys of the puts and reads, which are `k0`, `k1`, …, so the linearizability search,
/// which models single keys, never sees them.
const COUNTERS: [&str; 3] = ["q0", "q1", "q2"];
/// The keys the multi-op submits put or check next to an append: also apart from `k…`.
const SIDES: [&str; 3] = ["m0", "m1", "m2"];
/// The most pages one walk of a scan reads.
const MAX_PAGES: u64 = 6;

fn pick<'a>(client: &mut Client, from: &[&'a str]) -> &'a str {
    let at = usize::try_from(client.below(from.len() as u64)).unwrap_or(0);
    from.get(at).copied().unwrap_or_default()
}

/// The keys an append's `also` counters are drawn from: the counters of the appends, which the
/// entries sit under, and two that no append of its own uses.
const ALSO: [&str; 5] = ["q0", "q1", "q2", "a0", "a1"];

/// A key of `from` that is not in `taken`, if one is left.
fn pick_free<'a>(client: &mut Client, from: &[&'a str], taken: &[&str]) -> Option<&'a str> {
    let free: Vec<&str> = from
        .iter()
        .copied()
        .filter(|k| !taken.contains(k))
        .collect();
    (!free.is_empty()).then(|| pick(client, &free))
}

/// The `also` counters with their amounts, and the `put_if` keys with their guards.
type Extras = (Vec<(&'static str, u64)>, Vec<(&'static str, Guard)>);

/// The `also` counters and the `put_if` items for an append: often none, else a few, each key
/// named once and none in `taken`, so the submit is valid. A guard is one the key's state may
/// or may not meet.
fn extras(client: &mut Client, taken: &[&'static str]) -> Extras {
    let mut used = taken.to_vec();
    let mut also = Vec::new();
    let wanted = [0, 0, 0, 0, 0, 0, 1, 1, 2, 3][usize::try_from(client.below(10)).unwrap_or(0)];
    for _ in 0..wanted {
        let Some(key) = pick_free(client, &ALSO, &used) else {
            break;
        };
        used.push(key);
        also.push((
            key,
            [1, 2, 5][usize::try_from(client.below(3)).unwrap_or(0)],
        ));
    }
    let mut put_if = Vec::new();
    let wanted = [0, 0, 0, 0, 0, 0, 1, 1, 2, 3][usize::try_from(client.below(10)).unwrap_or(0)];
    for _ in 0..wanted {
        let Some(key) = pick_free(client, &SIDES, &used) else {
            break;
        };
        used.push(key);
        let guard = match client.below(10) {
            0..4 => Guard::NotExists,
            4..8 => Guard::Exists,
            _ => Guard::Version(client.below(8), u32::try_from(client.below(3)).unwrap_or(0)),
        };
        put_if.push((key, guard));
    }
    (also, put_if)
}

/// One submit that may hold appends: single and multiple appends, an append next to a put or a
/// check, a value on a counter key that is not a counter or is near the top, and a delete. An
/// append often carries `also` counters and `put_if` items.
async fn append_call(client: &mut Client, me: usize, n: u64) {
    let value = format!("c{me}-{n}");
    let value = value.as_bytes();
    let by = [1, 1, 1, 2, 3, 5, 10][usize::try_from(client.below(7)).unwrap_or(0)];
    let first = pick(client, &COUNTERS);
    let side = pick(client, &SIDES);
    match client.below(100) {
        0..40 => {
            let (also, put_if) = extras(client, &[first]);
            let steps = [Step::Append {
                key: first,
                value,
                n: by,
                also: &also,
                put_if: &put_if,
            }];
            client.submit(&steps).await;
        }
        40..55 => {
            let at = COUNTERS.iter().position(|c| *c == first).unwrap_or(0);
            let skip = 1 + usize::try_from(client.below(2)).unwrap_or(0);
            let other = COUNTERS.get((at + skip) % COUNTERS.len()).copied();
            let other = other.unwrap_or_default();
            let (also, put_if) = extras(client, &[first, other]);
            let steps = [
                Step::Append {
                    key: first,
                    value,
                    n: by,
                    also: &also,
                    put_if: &put_if,
                },
                Step::Append {
                    key: other,
                    value,
                    n: 1 + client.below(5),
                    also: &[],
                    put_if: &[],
                },
            ];
            client.submit(&steps).await;
        }
        55..70 => {
            let (also, put_if) = extras(client, &[first, side]);
            let steps = [
                Step::Put { key: side, value },
                Step::Append {
                    key: first,
                    value,
                    n: by,
                    also: &also,
                    put_if: &put_if,
                },
            ];
            client.submit(&steps).await;
        }
        70..78 => {
            let (also, put_if) = extras(client, &[first, side]);
            let steps = [
                Step::Check {
                    key: side,
                    exists: client.below(2) == 0,
                },
                Step::Append {
                    key: first,
                    value,
                    n: by,
                    also: &also,
                    put_if: &put_if,
                },
            ];
            client.submit(&steps).await;
        }
        78..86 => {
            let (key, poison) = match client.below(10) {
                0..2 => (pick(client, &["a0", "a1"]), "abc".to_owned()),
                2..4 => (first, "abc".to_owned()),
                4 => (first, "99999999999999999999".to_owned()),
                5..9 => (first, format!("{:020}", u64::MAX - client.below(6))),
                _ => (first, format!("{:020}", 100 + client.below(50))),
            };
            let steps = [Step::Put {
                key,
                value: poison.as_bytes(),
            }];
            client.submit(&steps).await;
        }
        _ => {
            let key = if client.below(4) == 0 {
                pick(client, &["a0", "a1"])
            } else {
                first
            };
            client.submit(&[Step::Delete { key }]).await;
        }
    }
}

/// The prefix of a scan: over the counter entries, a key itself, the empty prefix, the first
/// digits of the entries, the side keys, the keys of the puts, and one that holds nothing.
fn scan_prefix(client: &mut Client) -> Vec<u8> {
    let counter = pick(client, &COUNTERS);
    match client.below(100) {
        0..40 => format!("{counter}/"),
        40..50 => "q".to_owned(),
        50..60 => String::new(),
        60..70 => format!("{counter}/0000000000000000"),
        70..80 => "z/".to_owned(),
        80..90 => "m".to_owned(),
        _ => "k".to_owned(),
    }
    .into_bytes()
}

fn scan_limit(client: &mut Client) -> u32 {
    match client.below(100) {
        0..20 => 1,
        20..60 => 2 + u32::try_from(client.below(4)).unwrap_or(0),
        60..85 => 6 + u32::try_from(client.below(25)).unwrap_or(0),
        _ => 1000,
    }
}

/// Reads pages of one scan, each from the cursor of the one before, until the keys run out or
/// `pages` pages were read. Each page is read at the consistency `level` picks: with it left to
/// the client, a later page sometimes asks for no older state than the page before.
async fn scan_walk(client: &mut Client, ask: ScanAsk, pages: u64, patient: bool) {
    let mut ask = ask;
    let mut floor_from: Option<u64> = None;
    for _ in 0..pages {
        let level = match (patient, floor_from, client.below(100)) {
            (true, ..) | (false, _, 0..40) => {
                pb::read_consistency::Level::Linearizable(pb::Linearizable {})
            }
            (false, Some(at), 40..70) => pb::read_consistency::Level::AtLeast(at),
            (false, None, 40..70) => {
                pb::read_consistency::Level::AtLeast(client.below(client.high().saturating_add(1)))
            }
            _ => pb::read_consistency::Level::Stale(pb::Stale {}),
        };
        let outcome = client.scan(&ask, level, patient).await;
        let Outcome::Page { at, cursor, .. } = outcome else {
            return;
        };
        let Some(cursor) = cursor else { return };
        // The page read the entries before `at`, so the entry at `at - 1` is the newest one a
        // later page must still reflect.
        floor_from = at.checked_sub(1);
        ask.start = Some(ScanFrom::After(cursor));
    }
}

/// A scan: a prefix, a limit, a start, and often more than one page.
async fn scan_call(client: &mut Client) {
    let prefix = scan_prefix(client);
    let limit = scan_limit(client);
    // A start is a key, so it cannot be the empty prefix itself.
    let start = match client.below(100) {
        0..70 => None,
        _ if prefix.is_empty() => None,
        70..85 => Some(ScanFrom::From(prefix.clone())),
        _ => Some(ScanFrom::After(prefix.clone())),
    };
    let pages = if client.below(2) == 0 {
        1
    } else {
        2 + client.below(MAX_PAGES - 1)
    };
    let ask = ScanAsk {
        prefix,
        start,
        limit,
    };
    scan_walk(client, ask, pages, false).await;
}

/// The mix of a client's calls.
async fn workload(
    mut client: Client,
    keys: Vec<String>,
    (calls, pace_ms): (u64, u64),
    healed: crate::harness::Signal,
    plan_done: crate::harness::Signal,
) {
    let me = client.index();
    // One call in three is an append or a scan; the others are the puts and reads on the keys.
    for n in 0..calls + calls / 2 {
        tokio::time::sleep(Duration::from_millis(client.below(pace_ms))).await;
        if client.below(3) == 0 {
            if client.below(100) < 55 {
                append_call(&mut client, me, n).await;
            } else {
                scan_call(&mut client).await;
            }
            continue;
        }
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
    let whole = ScanAsk {
        prefix: Vec::new(),
        start: None,
        limit: 4,
    };
    scan_walk(&mut client, whole, MAX_PAGES, true).await;
    // Once everything the plan does is over, every server has to answer a read of its own:
    // those that restarted, reloaded or were trimmed past must serve from a snapshot.
    plan_done.wait().await;
    let key = keys.first().cloned().unwrap_or_default();
    for server in 0..SERVERS.len() {
        client.pin(Some(server));
        client.get_linearizable_patiently(&key).await;
        let entries = ScanAsk {
            prefix: b"q".to_vec(),
            start: None,
            limit: 3,
        };
        scan_walk(&mut client, entries, MAX_PAGES, true).await;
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
        // The clock of the meta store jumps an hour ahead of the true time once the earlier
        // snapshots have started the grace of their items, and a trim then finds every item ripe.
        let server = usize::try_from(sub_seed(seed ^ 0x10ae) % SERVERS.len() as u64).unwrap_or(0);
        let hour = 3_600_000;
        setup.plan.push(timed(3_300, Action::SkewMeta(hour)));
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
    // The clocks of the stores jump past the grace period once the loglets the snapshots dropped
    // are old enough to delete.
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
    let history = harness.world().history();
    Run {
        world: harness.into_world(),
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
    match durable_log(&run.world.meta(), &run.world.loglets()) {
        Ok(log) => {
            if let Err(violation) = check_reference(&run.history, &log) {
                found.push(violation);
            }
            match run.world.chain_history() {
                Ok(chains) => {
                    let objects = run.world.snapshots().completed();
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
    "appends.also_committed",
    "appends.put_if_committed",
    "appends.aborted.put_if",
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
    "appends.committed",
    "appends.aborted.also",
    "appends.multi",
    "appends.retried",
    "appends.aborted.key_exists",
    "appends.aborted.key_missing",
    "appends.aborted.not_a_counter",
    "appends.aborted.counter_overflow",
    "scans.stale",
    "scans.linearizable",
    "scans.at_least",
    "scans.continued",
    "scans.continued_at_least",
    "scans.empty_page",
    "scans.during_faults",
    "scans.after_restart",
    "scans.after_snapshot_load",
];

fn bump(counts: &mut BTreeMap<&'static str, u64>, name: &'static str) {
    *counts.entry(name).or_default() += 1;
}

/// Counts how a submit of appends ended.
fn note_txn(counts: &mut BTreeMap<&'static str, u64>, event: &Event) {
    let appends = event
        .sent
        .iter()
        .filter(|op| matches!(op, Sent::Append { .. }))
        .count();
    match &event.outcome {
        Outcome::Committed { .. } if appends > 0 => {
            bump(counts, "appends.committed");
            if appends > 1 {
                bump(counts, "appends.multi");
            }
            if event.attempts > 1 {
                bump(counts, "appends.retried");
            }
        }
        Outcome::Aborted(info) => match info.kind {
            AbortKind::KeyExists => bump(counts, "appends.aborted.key_exists"),
            AbortKind::KeyMissing => bump(counts, "appends.aborted.key_missing"),
            AbortKind::NotACounter => bump(counts, "appends.aborted.not_a_counter"),
            AbortKind::CounterOverflow => bump(counts, "appends.aborted.counter_overflow"),
            AbortKind::VersionMismatch(_) => {}
        },
        _ => {}
    }
}

/// Counts the scan pages that were answered, by consistency and kind.
fn note_scan(counts: &mut BTreeMap<&'static str, u64>, event: &Event, heal_ms: u64) {
    let Outcome::Page { items, .. } = &event.outcome else {
        return;
    };
    bump(
        counts,
        match event.op {
            "scan_stale" => "scans.stale",
            "scan_linearizable" => "scans.linearizable",
            _ => "scans.at_least",
        },
    );
    let continued = event
        .scan
        .as_ref()
        .is_some_and(|ask| matches!(ask.start, Some(ScanFrom::After(_))));
    if continued {
        bump(counts, "scans.continued");
        if event.op == "scan_at_least" {
            bump(counts, "scans.continued_at_least");
        }
    }
    if items.is_empty() {
        bump(counts, "scans.empty_page");
    }
    if event.end_ms < heal_ms {
        bump(counts, "scans.during_faults");
    }
}

/// How often each thing happened in the run: faults that fired, the client's retries, how calls
/// ended, which servers committed.
pub fn coverage(run: &Run) -> BTreeMap<&'static str, u64> {
    let mut counts: BTreeMap<&'static str, u64> =
        COMMON.iter().chain(RARE).map(|name| (*name, 0)).collect();
    for (name, count) in run.world.counters().all() {
        *counts.entry(name).or_default() += count;
    }
    let log = durable_log(&run.world.meta(), &run.world.loglets()).unwrap_or_default();
    let mut servers = BTreeSet::new();
    for event in &run.history {
        match event.op {
            "txn" => {
                note_txn(&mut counts, event);
                continue;
            }
            "scan_stale" | "scan_linearizable" | "scan_at_least" => {
                note_scan(&mut counts, event, run.heal_ms);
                continue;
            }
            _ => {}
        }
        let name = match (&event.outcome, event.op) {
            (Outcome::Committed { .. }, _) => {
                servers.insert(event.server);
                "commits"
            }
            (Outcome::Aborted(info), _) => match info.kind {
                AbortKind::KeyExists => "aborts.key_exists",
                AbortKind::KeyMissing => "aborts.key_missing",
                AbortKind::VersionMismatch(_) => "aborts.version_mismatch",
                AbortKind::NotACounter | AbortKind::CounterOverflow => continue,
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
            stats.get(RefCase::DupSameEntry) + stats.get(RefCase::DupEarlierEntry);
        *counts.entry("appends.also_committed").or_default() += stats.get(RefCase::AlsoCommits);
        *counts.entry("appends.put_if_committed").or_default() += stats.get(RefCase::PutIfCommits);
        *counts.entry("appends.aborted.also").or_default() += stats.get(RefCase::AlsoAborts);
        *counts.entry("appends.aborted.put_if").or_default() += stats.get(RefCase::PutIfAborts);
    }
    counts
}
