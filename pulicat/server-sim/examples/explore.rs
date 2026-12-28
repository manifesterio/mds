//! A playground for the whole-server simulation: run a seed and read what it did, replay it,
//! plant a defect, or sweep a range of seeds. Run it with `--list` for the names.
use pulicat_server_sim::hooks::CrashPoint;
use pulicat_server_sim::scenario::{Depth, Run, Setup, check_noting, coverage, execute, run_with};
use pulicat_server_sim::stores::LinkFaults;
use pulicat_server_sim::{Action, AdminCall, Bugs, Cond, Event, Outcome, Timed, Violation};
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::process::ExitCode;
use std::time::Instant;

/// The planted defects and how strong the tests make them.
const BUGS: &[(&str, &str)] = &[
    (
        "drop-acked",
        "a loglet slot write is acknowledged and dropped",
    ),
    (
        "overwrite",
        "a put-if-absent on a written slot overwrites it",
    ),
    ("hide-slot", "reads and listings do not see the newest slot"),
    (
        "retry-new-txn-id",
        "a retried submit goes out under a new transaction id",
    ),
    (
        "snapshot-drops-parts",
        "the snapshot store acknowledges a part and keeps nothing",
    ),
    (
        "snapshot-corrupt-read",
        "a read of a snapshot object returns a flipped byte",
    ),
    (
        "snapshot-delete-newest",
        "deleting a snapshot object removes the newest one",
    ),
    (
        "loglet-delete-overrun",
        "deleting loglet slots also deletes the next loglet",
    ),
    (
        "lone-clock-jump",
        "the clock of the chain record's store jumps an hour ahead before a trim",
    ),
];

const SCENARIOS: &[(&str, &str)] = &[(
    "stale-trim",
    "a server cut off from the stores writes into a loglet that trim deleted (checks fail if the grace is too short)",
)];

const SECTIONS: &[&str] = &["setup", "plan", "timeline", "checks", "coverage"];

/// Every checker, in the order the checks section lists them.
const CHECKERS: &[&str] = &[
    "simulation",
    "status",
    "answered",
    "available",
    "linearizability",
    "reference",
    "snapshot_contents",
    "snapshot_gate",
    "put_part_in_flight",
    "trim_referenced",
    "trim_grace",
];

fn bug(name: &str, bugs: &mut Bugs) -> bool {
    match name {
        "drop-acked" => bugs.drop_acked_ppm = 20_000,
        "overwrite" => bugs.overwrite_ppm = 300_000,
        "hide-slot" => bugs.hide_slot_ppm = 800_000,
        "retry-new-txn-id" => bugs.retry_new_txn_id = true,
        "snapshot-drops-parts" => bugs.snapshot_drops_parts_ppm = 1_000_000,
        "snapshot-corrupt-read" => bugs.snapshot_corrupt_read_ppm = 1_000_000,
        "snapshot-delete-newest" => bugs.snapshot_delete_newest_ppm = 1_000_000,
        "loglet-delete-overrun" => bugs.loglet_delete_overrun_ppm = 1_000_000,
        "lone-clock-jump" => bugs.lone_clock_jump = true,
        _ => return false,
    }
    true
}

fn secs(ms: u64) -> String {
    format!("{}.{:03}s", ms / 1000, ms % 1000)
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn crash_point(point: CrashPoint) -> String {
    match point {
        CrashPoint::AfterPart(n) => format!("after part {n} of a snapshot upload"),
        CrashPoint::AfterComplete => "after a snapshot upload, before it is published".to_owned(),
        CrashPoint::AfterDeletes(k) => format!("after {k} deletes of a trim"),
        CrashPoint::DuringLoad => "as it starts to load the snapshot".to_owned(),
    }
}

fn admin_call(call: AdminCall) -> String {
    match call {
        AdminCall::Snapshot => "Snapshot".to_owned(),
        AdminCall::Trim => "Trim".to_owned(),
        AdminCall::Extend { table, stale } => {
            let stale = if stale {
                ", naming the stale loglet"
            } else {
                ""
            };
            format!("Extend into table {table}{stale}")
        }
    }
}

fn link_faults(f: LinkFaults) -> String {
    let all = [
        ("delay", f.delay_ppm),
        ("error", f.error_ppm),
        ("indeterminate", f.indeterminate_ppm),
        ("lost answer", f.lost_answer_ppm),
        ("stall", f.stall_ppm),
    ];
    let parts: Vec<String> = all
        .iter()
        .filter(|(_, ppm)| *ppm > 0)
        .map(|(name, ppm)| format!("{name} {:.1}%", f64::from(*ppm) / 10_000.0))
        .collect();
    if parts.is_empty() {
        "no faults".to_owned()
    } else {
        parts.join(", ")
    }
}

fn action(a: Action) -> String {
    match a {
        Action::Partition(c, s) => format!("partition c{c} <-> s{s}"),
        Action::Repair(c, s) => format!("repair c{c} <-> s{s}"),
        Action::Hold(c, s) => format!("hold messages c{c} <-> s{s}"),
        Action::Release(c, s) => format!("release messages c{c} <-> s{s}"),
        Action::Crash(s) => format!("crash s{s}"),
        Action::Restart(s) => format!("restart s{s}"),
        Action::Bounce(s) => format!("bounce s{s} (stop and start at once)"),
        Action::Skew(ms) => format!("the stores' clocks jump forward {}", secs(ms)),
        Action::SkewMeta(ms) => format!("the meta store's clock jumps forward {}", secs(ms)),
        Action::Faults(s, f) => format!("store links of s{s}: {}", link_faults(f)),
        Action::CutOff(s, true) => format!("cut s{s} off from the stores"),
        Action::CutOff(s, false) => format!("reconnect s{s} to the stores"),
        Action::CutOffSnapshots(s, true) => format!("cut s{s} off from the snapshot store"),
        Action::CutOffSnapshots(s, false) => format!("reconnect s{s} to the snapshot store"),
        Action::Admin(s, call) => format!("admin s{s} {}", admin_call(call)),
        Action::Operator(s, call) => {
            format!(
                "operator s{s} {} (repeated on the next server if it fails)",
                admin_call(call)
            )
        }
        Action::Arm(s, point) => format!("arm s{s} to crash {}", crash_point(point)),
        Action::Heal => "heal: end every fault".to_owned(),
    }
}

fn cond(c: &Cond) -> String {
    match c {
        Cond::None => String::new(),
        Cond::NotExists => " if-absent".to_owned(),
        Cond::Exists => " if-present".to_owned(),
        Cond::Version { pos, idx, written } => {
            format!(" if-version @{pos}.{idx} ({})", text(written))
        }
    }
}

fn version(v: Option<(u64, u32)>) -> String {
    v.map_or_else(|| "none".to_owned(), |(pos, idx)| format!("@{pos}.{idx}"))
}

fn who(e: &Event) -> String {
    if matches!(e.op, "snapshot" | "trim" | "extend") {
        "admin".to_owned()
    } else {
        format!("c{}", e.client)
    }
}

fn operation(e: &Event) -> String {
    let key = e.keys.first().map_or("", String::as_str);
    match e.op {
        "put" => {
            let value = e
                .write
                .as_ref()
                .map_or_else(String::new, |w| text(&w.value));
            let c = e.write.as_ref().map_or_else(String::new, |w| cond(&w.cond));
            format!("put {key}={value}{c}")
        }
        "get_at_least" => format!("get {key} at_least @{}", e.floor.unwrap_or(0)),
        "get_linearizable" => format!("get {key} linearizable"),
        "txn" => format!("submit {:?} counters {:?}", e.sent, e.counters),
        "scan_stale" | "scan_linearizable" | "scan_at_least" => format!(
            "{} {:?}",
            e.op.replace('_', " "),
            e.scan.as_ref().map(|s| (text(&s.prefix), s.limit))
        ),
        "extend" => "admin Extend".to_owned(),
        "snapshot" => "admin Snapshot".to_owned(),
        "trim" => "admin Trim".to_owned(),
        other => format!("{other} {key}"),
    }
}

fn outcome(o: &Outcome) -> String {
    match o {
        Outcome::Committed { pos, idx } => format!("committed @{pos}.{idx}"),
        Outcome::Aborted(info) => {
            let why = match &info.kind {
                pulicat_server_sim::history::AbortKind::KeyExists => "key exists".to_owned(),
                pulicat_server_sim::history::AbortKind::KeyMissing => "key missing".to_owned(),
                pulicat_server_sim::history::AbortKind::VersionMismatch(v) => {
                    format!("version mismatch, key is at {}", version(*v))
                }
                pulicat_server_sim::history::AbortKind::NotACounter => "not a counter".to_owned(),
                pulicat_server_sim::history::AbortKind::CounterOverflow => {
                    "counter overflow".to_owned()
                }
            };
            format!("aborted: {why}")
        }
        Outcome::Unknown => "UNKNOWN (may or may not have committed)".to_owned(),
        Outcome::Value {
            at,
            version: v,
            value,
        } => match value {
            Some(value) => format!("read {} {} (log at @{at})", text(value), version(*v)),
            None => format!("read nothing (log at @{at})"),
        },
        Outcome::Page { at, items, cursor } => format!(
            "page of {} keys{} (log at @{at})",
            items.len(),
            if cursor.is_some() {
                ", more follow"
            } else {
                ""
            }
        ),
        Outcome::Done => "done".to_owned(),
        Outcome::Failed(why) => format!("error {why}"),
    }
}

fn print_setup(seed: u64, setup: &Setup, grace_ms: u64) {
    println!("== Setup (seed {seed})");
    println!("  servers        s0 s1 s2");
    let clients: Vec<String> = (0..setup.clients).map(|c| format!("c{c}")).collect();
    println!(
        "  clients        {} (plus the admin host)",
        clients.join(" ")
    );
    println!("  keys           {}", setup.keys);
    println!("  calls          {} per client", setup.calls);
    println!(
        "  message latency {}..{} ms",
        setup.latency.0, setup.latency.1
    );
    println!("  trim grace     {}", secs(grace_ms));
    println!("  heal at        {}", secs(setup.heal_ms));
    println!();
}

fn print_plan(setup: &Setup) {
    println!("== Fault plan ({} actions)", setup.plan.len() + 1);
    let mut plan: Vec<Timed> = setup.plan.clone();
    plan.push(Timed {
        at_ms: setup.heal_ms,
        action: Action::Heal,
    });
    plan.sort_by_key(|t| t.at_ms);
    for t in plan {
        println!("  {:>9}  {}", secs(t.at_ms), action(t.action));
    }
    println!();
}

fn print_timeline(r: &Run) {
    println!("== Timeline ({} calls)", r.history.len());
    let mut events: Vec<&Event> = r.history.iter().collect();
    events.sort_by_key(|e| e.start_ms);
    for e in events {
        let span = format!("{}..{}", secs(e.start_ms), secs(e.end_ms));
        let server = if e.server.is_empty() { "-" } else { e.server };
        println!(
            "  {span:<20} {:<6} {server:<3} {:<44} {}",
            who(e),
            operation(e),
            outcome(&e.outcome)
        );
    }
    println!();
}

/// The first part of a long detail; the full text is in the violation itself.
fn shorten(detail: &str) -> String {
    const LIMIT: usize = 240;
    if detail.chars().count() <= LIMIT {
        return detail.to_owned();
    }
    let head: String = detail.chars().take(LIMIT).collect();
    format!("{head} ...")
}

fn print_checks(r: &Run, violations: &[Violation], lin_gave_up: bool) {
    println!("== Checks");
    let mut names: Vec<&str> = CHECKERS.to_vec();
    for v in violations {
        if !names.contains(&v.checker) {
            names.push(v.checker);
        }
    }
    for name in names {
        let found: Vec<&Violation> = violations.iter().filter(|v| v.checker == name).collect();
        if found.is_empty() && name == "linearizability" && lin_gave_up {
            println!("  {name:<20} INCONCLUSIVE (history too long for the search)");
        } else if found.is_empty() {
            println!("  {name:<20} PASS");
        }
        for v in found {
            println!("  {name:<20} FAIL  {}", shorten(&v.detail));
        }
    }
    if let Some(error) = &r.error {
        println!("  run error: {error}");
    }
    println!();
}

fn print_coverage(r: &Run) {
    println!("== Coverage (counters above zero)");
    let mut groups: BTreeMap<&str, Vec<(&str, u64)>> = BTreeMap::new();
    for (name, count) in coverage(r) {
        if count > 0 {
            let prefix = name.split_once('.').map_or(name, |(p, _)| p);
            groups.entry(prefix).or_default().push((name, count));
        }
    }
    for (prefix, items) in groups {
        let line: Vec<String> = items.iter().map(|(n, c)| format!("{n}={c}")).collect();
        println!("  {prefix:<10} {}", line.join("  "));
    }
    println!();
}

fn history_hash(r: &Run) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    format!("{:?}", r.history).hash(&mut hasher);
    hasher.finish()
}

struct Options {
    bugs: Bugs,
    bug_names: Vec<String>,
    sections: Vec<String>,
    scenario: Option<String>,
    depth: Depth,
    rest: Vec<String>,
}

fn parse(args: &[String]) -> Result<Options, String> {
    let mut o = Options {
        bugs: Bugs::default(),
        bug_names: Vec::new(),
        sections: SECTIONS.iter().map(|s| (*s).to_owned()).collect(),
        scenario: None,
        depth: Depth::default(),
        rest: Vec::new(),
    };
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--bug" => {
                let name = it.next().ok_or("--bug needs a name")?;
                if !bug(name, &mut o.bugs) {
                    return Err(format!("unknown bug {name}; see --list"));
                }
                o.bug_names.push(name.clone());
            }
            "--section" => {
                let list = it.next().ok_or("--section needs a list")?;
                o.sections = list.split(',').map(str::to_owned).collect();
                if let Some(bad) = o.sections.iter().find(|s| !SECTIONS.contains(&s.as_str())) {
                    return Err(format!(
                        "unknown section {bad}; one of {}",
                        SECTIONS.join(",")
                    ));
                }
            }
            "--scenario" => {
                let name = it.next().ok_or("--scenario needs a name")?;
                if !SCENARIOS.iter().any(|(n, _)| n == name) {
                    return Err(format!("unknown scenario {name}; see --list"));
                }
                o.scenario = Some(name.clone());
            }
            "--calls" => {
                let n = number(it.next(), "--calls")?;
                if n == 0 {
                    return Err("--calls must be at least 1".to_owned());
                }
                o.depth.calls = Some(n);
            }
            "--duration" => {
                let secs = number(it.next(), "--duration")?;
                o.depth.duration_ms = Some(secs.saturating_mul(1000));
            }
            other => o.rest.push(other.to_owned()),
        }
    }
    Ok(o)
}

fn number(text: Option<&String>, what: &str) -> Result<u64, String> {
    text.ok_or_else(|| format!("missing {what}"))?
        .parse()
        .map_err(|_| format!("{what} must be a number"))
}

/// The plan of the cached-chain scenario: a server cut off from the stores, a snapshot of the
/// others, a jump of the stores' clocks past the grace period and a trim, then the server
/// reconnects.
fn stale_trim(seed: u64) -> Setup {
    let grace = u64::try_from(pulicat_server_sim::trim_grace(seed).as_millis()).unwrap_or(0);
    let at = |at_ms, action| Timed { at_ms, action };
    Setup {
        clients: 2,
        keys: 3,
        calls: 16,
        pace_ms: 200,
        latency: (1, 5),
        heal_ms: 70_000,
        plan: vec![
            at(200, Action::CutOff(2, true)),
            at(1_800, Action::Admin(0, AdminCall::Snapshot)),
            at(2_300, Action::Skew(grace + 1_000)),
            at(2_500, Action::Admin(1, AdminCall::Trim)),
            at(3_000, Action::CutOff(2, false)),
        ],
    }
}

fn show(seed: u64, o: &Options) -> bool {
    let (run, setup, label) = if o.scenario.is_some() {
        let setup = stale_trim(seed);
        (
            execute(seed, o.bugs, setup.clone()),
            setup,
            "scenario stale-trim",
        )
    } else {
        // The planted clock jump adds to the plan inside `run`, so show the plan it ran.
        let mut setup = Setup::random_with(seed, o.depth);
        let r = run_with(seed, o.bugs, o.depth);
        if o.bugs.lone_clock_jump {
            setup = lone_clock_plan(seed, setup);
        }
        (r, setup, "random plan")
    };
    let grace_ms = u64::try_from(pulicat_server_sim::trim_grace(seed).as_millis()).unwrap_or(0);
    let (violations, lin_gave_up) = check_noting(&run);
    let bugs = if o.bug_names.is_empty() {
        "none".to_owned()
    } else {
        o.bug_names.join(", ")
    };
    println!("# seed {seed}, {label}, bugs: {bugs}");
    if o.scenario.is_some() {
        println!("# the checks are expected to fail only if the grace is under a minute");
    }
    println!();
    let want = |s: &str| o.sections.iter().any(|x| x == s);
    if want("setup") {
        print_setup(seed, &setup, grace_ms);
    }
    if want("plan") {
        print_plan(&setup);
    }
    if want("timeline") {
        print_timeline(&run);
    }
    if want("checks") {
        print_checks(&run, &violations, lin_gave_up);
    }
    if want("coverage") {
        print_coverage(&run);
    }
    if let Some(error) = &run.error {
        println!("run error: {error}");
    }
    violations.is_empty()
}

/// The two actions `run` adds to the plan for the lone clock jump.
fn lone_clock_plan(seed: u64, mut setup: Setup) -> Setup {
    let server = usize::try_from(pulicat_sim::sub_seed(seed ^ 0x10ae) % 3).unwrap_or(0);
    let at = |at_ms, action| Timed { at_ms, action };
    setup.plan.push(at(3_300, Action::SkewMeta(3_600_000)));
    setup
        .plan
        .push(at(3_400, Action::Admin(server, AdminCall::Trim)));
    setup
}

fn list() {
    println!("bugs (--bug <name>):");
    for (name, what) in BUGS {
        println!("  {name:<24} {what}");
    }
    println!("\nscenarios (--scenario <name>):");
    for (name, what) in SCENARIOS {
        println!("  {name:<24} {what}");
    }
    println!("\nsections (--section a,b): {}", SECTIONS.join(","));
    println!("\ndepth (run, replay and sweep):");
    println!("  --calls <n>              calls per client (default: drawn from the seed, 14..22)");
    println!(
        "  --duration <secs>        simulated seconds until the faults heal (default: about 70);\n  \
         {:<24} longer runs get more fault rounds, snapshots and trims, and calls spread out",
        ""
    );
}

fn usage() {
    println!(
        "usage:\n  explore <seed> [--bug name]... [--section list] [--scenario name] [--calls n] [--duration secs]\n  \
         explore replay <seed> [--calls n] [--duration secs]\n  \
         explore sweep <from> <to> [--bug name]... [--calls n] [--duration secs]\n  explore --list"
    );
}

fn go(args: &[String]) -> Result<bool, String> {
    if args.iter().any(|a| a == "--list") {
        list();
        return Ok(true);
    }
    let o = parse(args)?;
    match o.rest.first().map(String::as_str) {
        None | Some("help") => {
            usage();
            Ok(true)
        }
        Some("replay") => {
            let seed = number(o.rest.get(1), "seed")?;
            let (a, b) = (
                run_with(seed, o.bugs, o.depth),
                run_with(seed, o.bugs, o.depth),
            );
            let same = a.history == b.history;
            println!("seed {seed}: {} calls each", a.history.len());
            println!("  first run   {:016x}", history_hash(&a));
            println!("  second run  {:016x}", history_hash(&b));
            println!(
                "  histories (with timings) {}",
                if same { "IDENTICAL" } else { "DIFFER" }
            );
            Ok(same)
        }
        Some("sweep") => {
            let (from, to) = (number(o.rest.get(1), "from")?, number(o.rest.get(2), "to")?);
            let started = Instant::now();
            let (mut total, mut failed) = (0, 0);
            for seed in from..=to {
                total += 1;
                let (violations, _) = check_noting(&run_with(seed, o.bugs, o.depth));
                if !violations.is_empty() {
                    failed += 1;
                    let mut names: Vec<&str> = violations.iter().map(|v| v.checker).collect();
                    names.dedup();
                    println!("seed {seed}: FAIL {}", names.join(", "));
                }
            }
            println!(
                "{total} seeds run, {failed} failed, {:.1}s",
                started.elapsed().as_secs_f64()
            );
            Ok(failed == 0)
        }
        Some(seed) => {
            let seed = seed
                .parse()
                .map_err(|_| format!("unknown command {seed}"))?;
            let ok = show(seed, &o);
            // The stale-trim scenario fails its checks in some seeds, by design.
            Ok(ok || o.scenario.is_some())
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match go(&args) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(message) => {
            eprintln!("error: {message}");
            ExitCode::from(2)
        }
    }
}
