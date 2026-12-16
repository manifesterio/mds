//! Load generator for the pulicat `Kv` service: submits transactions of unconditional puts and
//! writes one JSON report. See tools/stress/README.md.
//!
//! Open mode: transaction i of a phase is scheduled at `phase start + i / rate` whatever the
//! server does, and its latency is measured from that scheduled time. Closed mode: one sender
//! per connection, each scheduled at `rate` per second but with at most `--inflight` commits in
//! flight; a sender that waits for a slot falls behind its schedule.
// Counts, rates and durations here are far below the ranges where these casts lose anything.
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss
)]

use pb::kv_client::KvClient;
use pulicat_proto::v1 as pb;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::transport::{Channel, Endpoint};

/// A commit counts as goodput when it is answered within this time of its scheduled time.
const GOOD: Duration = Duration::from_secs(2);
/// Bytes of each put's value.
const VALUE_BYTES: usize = 64;
/// How long the report waits for outstanding transactions after the last one is scheduled.
const DRAIN: Duration = Duration::from_secs(60);
/// Keys are drawn from `k/00000000` to `k/{KEYSPACE - 1}`.
const KEYSPACE: u64 = 200_000;
/// The deadline of each attempt.
const TIMEOUT: Duration = Duration::from_secs(2);
/// Attempts per transaction, all with the same `txn_id`.
const ATTEMPTS_PER_TXN: u32 = 5;
/// The first retry waits about this long; each later one twice as long as the one before.
const BACKOFF_MS: f64 = 20.0;
/// The first seconds of a run are not counted.
const WARMUP: Duration = Duration::from_secs(5);
/// Transactions outstanding at most; one scheduled over it is dropped and counted.
const MAX_OUTSTANDING: i64 = 20_000;
/// Acknowledged transactions read back at the end.
const VERIFY: usize = 1000;
const USAGE: &str = "usage: pulicat-stress --out <file.json> [--endpoint URL] [--mode open|closed] \
[--phases rate:secs,...] [--connections N] [--inflight N] [--puts N] [--marker FILE]";

#[derive(Clone)]
struct Args {
    endpoint: String,
    out: String,
    marker: Option<String>,
    closed: bool,
    phases: Vec<(f64, f64)>,
    connections: usize,
    inflight: usize,
    puts: usize,
}

fn parse_args() -> Result<Args, String> {
    let mut a = Args {
        endpoint: "http://127.0.0.1:50051".into(),
        out: String::new(),
        marker: None,
        closed: false,
        phases: vec![(120.0, 30.0)],
        connections: 4,
        inflight: 1,
        puts: 50,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let v = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let num = |v: &str| v.parse::<u64>().map_err(|e| format!("{flag}: {e}"));
        match flag.as_str() {
            "--endpoint" => a.endpoint = v,
            "--out" => a.out = v,
            "--marker" => a.marker = Some(v),
            "--mode" => a.closed = v == "closed",
            "--phases" => {
                a.phases = v
                    .split(',')
                    .map(|p| {
                        let (r, s) = p.split_once(':')?;
                        Some((r.parse().ok()?, s.parse().ok()?))
                    })
                    .collect::<Option<_>>()
                    .ok_or("--phases: expected rate:secs,...")?;
            }
            "--connections" => a.connections = num(&v)? as usize,
            "--inflight" => a.inflight = num(&v)? as usize,
            "--puts" => a.puts = num(&v)? as usize,
            _ => return Err(format!("unknown flag {flag}")),
        }
    }
    if a.out.is_empty() || a.puts == 0 || a.puts as u64 > KEYSPACE {
        return Err(format!(
            "--out is required, and --puts must be 1..={KEYSPACE}"
        ));
    }
    Ok(a)
}

/// Final outcome and attempt classes.
const CLASSES: [&str; 6] = [
    "ok",
    "resource_exhausted",
    "unavailable",
    "deadline_exceeded",
    "cancelled",
    "other",
];
const OK: usize = 0;
const RE: usize = 1;
const DE: usize = 3;
const OTHER: usize = 5;

fn class(code: tonic::Code) -> usize {
    match code {
        tonic::Code::Ok => OK,
        tonic::Code::ResourceExhausted => RE,
        tonic::Code::Unavailable => 2,
        tonic::Code::DeadlineExceeded => DE,
        tonic::Code::Cancelled => 4,
        _ => OTHER,
    }
}

// Per-second counters. By scheduled second: offered, good, late, failed by class and dropped at
// the generator's cap. By send second: attempts by class.
const OFFERED: usize = 0;
const GOOD_F: usize = 1;
const LATE: usize = 2;
const FAILED: usize = 3;
const CAP_DROP: usize = 9;
const ATTEMPTS: usize = 10;
const FIELDS: usize = 16;

/// Latency samples of one phase, in microseconds.
#[derive(Default)]
struct Samples {
    commit: Vec<u32>,
    refusal: Vec<u32>,
    lag: Vec<u32>,
}

struct Run {
    a: Args,
    chans: Vec<KvClient<Channel>>,
    t0: Instant,
    nonce: u64,
    per_sec: Vec<[AtomicU64; FIELDS]>,
    outstanding: AtomicI64,
    max_outstanding: AtomicI64,
    samples: Vec<Mutex<Samples>>,
    acked: Mutex<Vec<(u64, pb::Version)>>,
    errors: Mutex<std::collections::BTreeMap<String, u64>>,
}

impl Run {
    fn add(&self, at: Instant, field: usize) {
        let s =
            (at.saturating_duration_since(self.t0).as_secs() as usize).min(self.per_sec.len() - 1);
        self.per_sec[s][field].fetch_add(1, Relaxed);
    }
    fn phase(&self, at: Instant) -> usize {
        let s = at.saturating_duration_since(self.t0).as_secs_f64();
        let mut start = 0.0;
        for (i, (_, secs)) in self.a.phases.iter().enumerate() {
            start += secs;
            if s < start {
                return i;
            }
        }
        self.a.phases.len() - 1
    }
    fn note(&self, what: String) {
        let mut e = self.errors.lock().unwrap();
        if e.len() < 50 || e.contains_key(&what) {
            *e.entry(what).or_default() += 1;
        }
    }
}

fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The distinct keys transaction i writes, derived from i so the check can recompute them.
fn keys(i: u64, puts: usize, keyspace: u64) -> Vec<Vec<u8>> {
    let mut idx: Vec<u64> = Vec::with_capacity(puts);
    let mut s = i;
    while idx.len() < puts {
        s = mix(s);
        if !idx.contains(&(s % keyspace)) {
            idx.push(s % keyspace);
        }
    }
    idx.iter()
        .map(|k| format!("k/{k:08}").into_bytes())
        .collect()
}

fn value(nonce: u64, i: u64, j: usize) -> Vec<u8> {
    let mut v = format!("{nonce:016x}{i:016x}:{j:03}:").into_bytes();
    v.resize(VALUE_BYTES, b'x');
    v
}

fn micros(d: Duration) -> u32 {
    d.as_micros().min(u128::from(u32::MAX)) as u32
}

/// Submits transaction i with retries; records its outcome against its scheduled time.
async fn transaction(run: Arc<Run>, i: u64, sched: Instant, conn: usize) {
    let a = &run.a;
    let ops = keys(i, a.puts, KEYSPACE)
        .into_iter()
        .enumerate()
        .map(|(j, key)| pb::Op {
            op: Some(pb::op::Op::Put(pb::Put {
                key,
                value: value(run.nonce, i, j),
                cond: None,
            })),
        })
        .collect();
    let mut txn_id = run.nonce.to_be_bytes().to_vec();
    txn_id.extend_from_slice(&i.to_be_bytes());
    let req = pb::SubmitRequest { txn_id, ops };
    let measured = sched >= run.t0 + WARMUP;
    let phase = run.phase(sched);
    let mut last = OTHER;
    for attempt in 0..ATTEMPTS_PER_TXN {
        let send = Instant::now();
        if attempt == 0 && measured {
            run.samples[phase]
                .lock()
                .unwrap()
                .lag
                .push(micros(send.saturating_duration_since(sched)));
        }
        let mut r = tonic::Request::new(req.clone());
        r.set_timeout(TIMEOUT);
        let mut client = run.chans[conn].clone();
        let answer =
            tokio::time::timeout(TIMEOUT + Duration::from_millis(300), client.submit(r)).await;
        let now = Instant::now();
        let c = match answer {
            Err(_) => {
                run.note("client-side timeout".into());
                DE
            }
            Ok(Ok(resp)) => {
                if let Some(pb::submit_response::Outcome::Committed(c)) = resp.into_inner().outcome
                {
                    run.acked
                        .lock()
                        .unwrap()
                        .push((i, c.version.unwrap_or_default()));
                    OK
                } else {
                    run.note("aborted".into());
                    OTHER
                }
            }
            Ok(Err(s)) => {
                run.note(format!(
                    "{:?}: {}",
                    s.code(),
                    s.message().chars().take(80).collect::<String>()
                ));
                class(s.code())
            }
        };
        run.add(send, ATTEMPTS + c);
        if c == RE && send >= run.t0 + WARMUP {
            run.samples[run.phase(send)]
                .lock()
                .unwrap()
                .refusal
                .push(micros(now - send));
        }
        if c == OK {
            if measured {
                run.samples[phase]
                    .lock()
                    .unwrap()
                    .commit
                    .push(micros(now - sched));
            }
            if now - sched <= GOOD {
                run.add(sched, GOOD_F);
            } else {
                run.add(sched, LATE);
            }
            return;
        }
        last = c;
        if c == OTHER || attempt + 1 == ATTEMPTS_PER_TXN {
            break;
        }
        // Jittered exponential backoff: base * 2^attempt * [0.5, 1.5).
        let jitter = 0.5 + (mix(i ^ u64::from(attempt)) % 1000) as f64 / 1000.0;
        let ms = BACKOFF_MS * f64::powi(2.0, attempt as i32) * jitter;
        tokio::time::sleep(Duration::from_secs_f64(ms / 1000.0)).await;
    }
    run.add(sched, FAILED + last);
}

fn start(run: &Arc<Run>, i: u64, sched: Instant, conn: usize, slot: Option<OwnedSemaphorePermit>) {
    run.add(sched, OFFERED);
    if run.outstanding.load(Relaxed) >= MAX_OUTSTANDING {
        run.add(sched, CAP_DROP);
        return;
    }
    let n = run.outstanding.fetch_add(1, Relaxed) + 1;
    run.max_outstanding.fetch_max(n, Relaxed);
    let run = Arc::clone(run);
    tokio::spawn(async move {
        transaction(Arc::clone(&run), i, sched, conn).await;
        run.outstanding.fetch_sub(1, Relaxed);
        drop(slot);
    });
}

async fn open_loop(run: &Arc<Run>) {
    let (mut i, mut begin) = (0, run.t0);
    for &(rate, secs) in &run.a.phases {
        for k in 0..(rate * secs).round() as u64 {
            let sched = begin + Duration::from_secs_f64(k as f64 / rate);
            if sched > Instant::now() {
                tokio::time::sleep_until(sched.into()).await;
            }
            start(run, i, sched, i as usize % run.chans.len(), None);
            i += 1;
        }
        begin += Duration::from_secs_f64(secs);
    }
}

async fn closed_loop(run: &Arc<Run>) {
    let senders = run.chans.len();
    let tasks: Vec<_> = (0..senders)
        .map(|s| {
            let run = Arc::clone(run);
            tokio::spawn(async move {
                let slots = Arc::new(Semaphore::new(run.a.inflight));
                let (mut seq, mut begin) = (0, run.t0);
                for &(rate, secs) in &run.a.phases {
                    let period = Duration::from_secs_f64(1.0 / rate);
                    let end = begin + Duration::from_secs_f64(secs);
                    let mut next = begin + period.mul_f64(s as f64 / senders as f64);
                    while next < end {
                        tokio::time::sleep_until(next.into()).await;
                        let slot = Arc::clone(&slots).acquire_owned().await.unwrap();
                        start(&run, ((s as u64) << 40) | seq, next, s, Some(slot));
                        seq += 1;
                        next = (next + period).max(Instant::now());
                    }
                    begin = end;
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
}

/// Reads back a sample of acknowledged transactions: every key must hold this transaction's
/// value or a later write (a higher log position).
async fn verify(run: &Arc<Run>) -> Value {
    let acked = run.acked.lock().unwrap().clone();
    let count = VERIFY.min(acked.len());
    let (mut ok, mut missing, mut older, mut mismatch, mut unread) = (0, 0, 0, 0, 0);
    for k in 0..count {
        let (txn, written) = acked[k * acked.len() / count];
        let ks = keys(txn, run.a.puts, KEYSPACE);
        let linearizable = pb::read_consistency::Level::Linearizable(pb::Linearizable {});
        let req = pb::TransactGetRequest {
            keys: ks,
            consistency: Some(pb::ReadConsistency {
                level: Some(linearizable),
            }),
        };
        let mut states = None;
        for _ in 0..5 {
            if let Ok(r) = run.chans[0].clone().transact_get(req.clone()).await {
                states = Some(r.into_inner().states);
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let Some(states) = states else {
            unread += 1;
            continue;
        };
        let bad_before = missing + older + mismatch;
        for (j, st) in states.iter().enumerate() {
            match &st.found {
                None => missing += 1,
                Some(found) => {
                    let now = found.version.unwrap_or_default();
                    if (now.pos, now.idx) < (written.pos, written.idx) {
                        older += 1;
                    } else if now == written && found.value != value(run.nonce, txn, j) {
                        mismatch += 1;
                    }
                }
            }
        }
        ok += u64::from(missing + older + mismatch == bad_before);
    }
    json!({ "acked": acked.len(), "checked": count, "checked_ok": ok, "keys_missing": missing,
        "keys_older": older, "keys_other_value": mismatch, "unreadable": unread,
        "lost_acked_writes": missing + older + mismatch > 0 })
}

fn pct(v: &mut [u32], q: f64) -> Value {
    if v.is_empty() {
        return Value::Null;
    }
    v.sort_unstable();
    let i = ((v.len() as f64 * q).ceil() as usize).clamp(1, v.len()) - 1;
    json!(f64::from(v[i] / 100) / 10.0)
}

fn report(run: &Run, verified: &Value) -> Value {
    let sum = |f: usize, from: usize, to: usize| -> u64 {
        (from..to).map(|s| run.per_sec[s][f].load(Relaxed)).sum()
    };
    let mut phases = Vec::new();
    let mut begin = 0.0_f64;
    for (p, &(rate, secs)) in run.a.phases.iter().enumerate() {
        let from = begin.max(WARMUP.as_secs_f64()).ceil() as usize;
        let to = ((begin + secs) as usize).max(from + 1);
        begin += secs;
        let n = (to - from) as f64;
        let by = |base: usize| -> Value {
            CLASSES
                .iter()
                .enumerate()
                .map(|(c, name)| (name.to_string(), json!(sum(base + c, from, to))))
                .collect()
        };
        let attempts: u64 = (0..6).map(|c| sum(ATTEMPTS + c, from, to)).sum();
        let mut s = run.samples[p].lock().unwrap();
        phases.push(json!({
            "rate": rate, "seconds": [from, to],
            "offered_per_s": sum(OFFERED, from, to) as f64 / n,
            "goodput_per_s": sum(GOOD_F, from, to) as f64 / n,
            "committed_late": sum(LATE, from, to),
            "failed": by(FAILED), "generator_cap_drops": sum(CAP_DROP, from, to),
            "attempts_per_s": attempts as f64 / n, "attempts": by(ATTEMPTS),
            "commit_ms": { "p50": pct(&mut s.commit, 0.5), "p99": pct(&mut s.commit, 0.99), "p999": pct(&mut s.commit, 0.999), "max": pct(&mut s.commit, 1.0) },
            "refusal_ms_p99": pct(&mut s.refusal, 0.99),
            "schedule_lag_ms": { "p99": pct(&mut s.lag, 0.99), "max": pct(&mut s.lag, 1.0) },
        }));
    }
    let last = run
        .per_sec
        .iter()
        .rposition(|r| r.iter().any(|x| x.load(Relaxed) > 0))
        .unwrap_or(0);
    let col = |f: usize| -> Vec<u64> {
        run.per_sec[..=last]
            .iter()
            .map(|r| r[f].load(Relaxed))
            .collect()
    };
    let failed: Vec<u64> = (0..=last)
        .map(|s| {
            (1..6)
                .map(|c| run.per_sec[s][FAILED + c].load(Relaxed))
                .sum()
        })
        .collect();
    json!({
        "phases": phases,
        "per_second": { "offered": col(OFFERED), "good": col(GOOD_F), "late": col(LATE), "failed": failed,
            "attempts_refused": col(ATTEMPTS + RE), "attempts_unavailable": col(ATTEMPTS + 2) },
        "generator": { "max_outstanding": run.max_outstanding.load(Relaxed),
            "cap": MAX_OUTSTANDING, "left_after_drain": run.outstanding.load(Relaxed) },
        "errors": run.errors.lock().unwrap().clone(),
        "verify": verified,
    })
}

async fn connect(a: &Args) -> Result<Vec<KvClient<Channel>>, String> {
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut chans = Vec::new();
    for _ in 0..a.connections {
        // One Channel per connection: each is its own HTTP/2 connection. The large buffer keeps
        // the client from queueing requests before they reach the connection.
        let ep = Endpoint::from_shared(a.endpoint.clone())
            .map_err(|e| e.to_string())?
            .buffer_size(1 << 20)
            .tcp_nodelay(true);
        loop {
            let stale = pb::read_consistency::Level::Stale(pb::Stale {});
            let ready = pb::GetRequest {
                key: b"ready".to_vec(),
                consistency: Some(pb::ReadConsistency { level: Some(stale) }),
            };
            let tried = match ep.connect().await {
                Ok(ch) => {
                    let mut c = KvClient::new(ch);
                    c.get(ready).await.map(|_| c).map_err(|e| e.to_string())
                }
                Err(e) => Err(e.to_string()),
            };
            match tried {
                Ok(c) => break chans.push(c),
                Err(e) if Instant::now() > deadline => {
                    return Err(format!("server not ready: {e}"));
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
            }
        }
    }
    Ok(chans)
}

#[tokio::main]
async fn main() {
    let a = parse_args().unwrap_or_else(|e| {
        eprintln!("{e}\n{USAGE}");
        std::process::exit(2);
    });
    let chans = connect(&a).await.unwrap_or_else(|e| {
        eprintln!("{e}");
        std::process::exit(1);
    });
    let total: f64 = a.phases.iter().map(|p| p.1).sum();
    let run = Arc::new(Run {
        chans,
        t0: Instant::now() + Duration::from_millis(200),
        nonce: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64,
        per_sec: (0..total as usize + 200)
            .map(|_| std::array::from_fn(|_| AtomicU64::new(0)))
            .collect(),
        outstanding: AtomicI64::new(0),
        max_outstanding: AtomicI64::new(0),
        samples: a.phases.iter().map(|_| Mutex::default()).collect(),
        acked: Mutex::default(),
        errors: Mutex::default(),
        a: a.clone(),
    });
    if let Some(m) = &a.marker {
        std::fs::write(m, "").expect("write the marker file");
    }
    if a.closed {
        closed_loop(&run).await;
    } else {
        open_loop(&run).await;
    }
    let drained_by = Instant::now() + DRAIN;
    while run.outstanding.load(Relaxed) > 0 && Instant::now() < drained_by {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let verified = verify(&run).await;
    let out = serde_json::to_string_pretty(&report(&run, &verified)).expect("serialize the report");
    std::fs::write(&a.out, &out).expect("write the report");
    println!("{out}");
}
