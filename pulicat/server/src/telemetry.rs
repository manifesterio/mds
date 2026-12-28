//! What a server records about itself, through the `metrics` facade. The library installs no
//! recorder: until the process installs one, every handle here does nothing, as in tests and the
//! simulation. A process installs its recorder before it starts a server, because a handle made
//! earlier stays silent.
//!
//! Every metric of a server carries its `virtual_table` label; only the process's resident memory
//! has none. Only values the server already holds are recorded: nothing is decoded, scanned,
//! counted or locked for a metric. `docs/pulicat/operations.md` lists the metrics and the alarms
//! built on them.
use crate::MAX_REQUESTS_IN_PROGRESS;
use metrics::{Counter, Gauge, Histogram, SharedString, counter, gauge, histogram};
use pulicat_core::{
    PutIfAbsentOutcome, PutIfVersionOutcome, ReadError, Replica, ReplicaResult, StoreRequest,
    StoreResponse, TxnOutcome, VirtualTableId, WriteError,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;
use tonic::{Code, Status};

/// Upper bounds, in seconds, of the buckets of every `_seconds` histogram: fine steps over the
/// few milliseconds a store call takes, then around the callers' 2 s deadline and the 5 s store
/// timeout, up to the minutes a snapshot can take.
pub const SECONDS_BUCKETS: &[f64] = &[
    0.001, 0.002, 0.003, 0.005, 0.0075, 0.01, 0.015, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 1.5, 2.0,
    2.5, 5.0, 10.0, 30.0, 120.0,
];

/// The failure results `Snapshot` and `Trim` can end with. Their series exist at 0 from the
/// start, so an alarm on their increase sees the first one.
const ADMIN_FAILURES: [(&str, &[&str]); 2] = [
    (
        "snapshot",
        &[
            "failed_precondition",
            "unavailable",
            "internal",
            "aborted_status",
            "gave_up",
        ],
    ),
    (
        "trim",
        &[
            "failed_precondition",
            "unavailable",
            "internal",
            "permission_denied",
            "gave_up",
        ],
    ),
];

/// The metrics of one server that its services and the driver's handle record.
#[derive(Debug)]
pub struct Telemetry {
    virtual_table: SharedString,
    /// Client requests as they arrive, before any limit can refuse them.
    pub(crate) received: Counter,
    /// Requests refused because the server has the most requests in progress.
    pub(crate) server_limit: Counter,
    /// Calls refused because the driver's event queue is full.
    pub(crate) event_queue_full: Counter,
}

impl Telemetry {
    pub fn new(virtual_table: &VirtualTableId) -> Self {
        let virtual_table = SharedString::from(Arc::<str>::from(virtual_table.as_str()));
        let refused = |reason: &'static str| {
            counter!("pulicat_requests_refused_total",
                "virtual_table" => virtual_table.clone(), "reason" => reason)
        };
        for (method, results) in ADMIN_FAILURES {
            for &result in results {
                counter!("pulicat_requests_total",
                    "virtual_table" => virtual_table.clone(), "method" => method, "result" => result)
                .increment(0);
            }
        }
        Self {
            received: counter!("pulicat_requests_received_total",
                "virtual_table" => virtual_table.clone()),
            server_limit: refused("server_limit"),
            event_queue_full: refused("event_queue_full"),
            virtual_table,
        }
    }

    /// Runs `work`, the serving of one request of `method`, and records it in
    /// `pulicat_requests_total` and `pulicat_request_duration_seconds` with its result: the name
    /// `work` returns, the gRPC code it fails with, or `gave_up` when the future is dropped
    /// unfinished because the caller went away.
    pub async fn request<T>(
        &self,
        method: &'static str,
        work: impl Future<Output = Result<(&'static str, T), Status>>,
    ) -> Result<T, Status> {
        let mut request = Request {
            telemetry: self,
            method,
            result: "gave_up",
            started: tokio::time::Instant::now(),
        };
        let answer = work.await;
        request.result = match &answer {
            Ok((result, _)) => *result,
            Err(status) => code_name(status.code()),
        };
        answer.map(|(_, value)| value)
    }
}

/// One request being served; records it when dropped.
struct Request<'a> {
    telemetry: &'a Telemetry,
    method: &'static str,
    result: &'static str,
    started: tokio::time::Instant,
}

impl Drop for Request<'_> {
    fn drop(&mut self) {
        let (table, method, result) = (&self.telemetry.virtual_table, self.method, self.result);
        counter!("pulicat_requests_total",
            "virtual_table" => table.clone(), "method" => method, "result" => result)
        .increment(1);
        histogram!("pulicat_request_duration_seconds",
            "virtual_table" => table.clone(), "method" => method, "result" => result)
        .record(self.started.elapsed());
    }
}

/// The result of a request the replica answered with `result`: a transaction's outcome, else
/// `ok`.
pub fn result_name(result: &ReplicaResult) -> &'static str {
    match result {
        ReplicaResult::Txn(TxnOutcome::Committed { .. }) => "committed",
        ReplicaResult::Txn(TxnOutcome::Aborted { .. }) => "aborted",
        _ => "ok",
    }
}

/// The result of a request that failed with `code`, for the codes the server answers with.
fn code_name(code: Code) -> &'static str {
    match code {
        Code::InvalidArgument => "invalid_argument",
        Code::FailedPrecondition => "failed_precondition",
        Code::ResourceExhausted => "resource_exhausted",
        Code::Unavailable => "unavailable",
        Code::Aborted => "aborted_status",
        Code::PermissionDenied => "permission_denied",
        Code::Internal => "internal",
        _ => "other",
    }
}

/// How one store call went, measured by the task that made it.
#[derive(Debug)]
pub struct StoreCall {
    store: &'static str,
    operation: &'static str,
    result: &'static str,
    started: tokio::time::Instant,
    took: Duration,
    /// The length of the value of a put-if-absent.
    bytes: usize,
}

impl StoreCall {
    /// Starts measuring `req` on `store`, `meta` or `log`.
    pub fn start(store: &'static str, req: &StoreRequest) -> Self {
        let (operation, bytes) = match req {
            StoreRequest::PutIfAbsent { value, .. } => ("put_if_absent", value.as_bytes().len()),
            StoreRequest::PutIfVersion { .. } => ("put_if_version", 0),
            StoreRequest::Get { .. } => ("get", 0),
            StoreRequest::ListFrom { .. } => ("list_from", 0),
        };
        Self {
            store,
            operation,
            result: "",
            started: tokio::time::Instant::now(),
            took: Duration::ZERO,
            bytes,
        }
    }

    /// Ends the call with `resp`. A failure that took `timeout` or longer ended because the
    /// request timeout passed: its result is `timed_out`.
    pub fn end(&mut self, resp: &StoreResponse, timeout: Duration) {
        self.took = self.started.elapsed();
        self.result = match store_result(resp) {
            "unavailable" | "indeterminate" if self.took >= timeout => "timed_out",
            result => result,
        };
    }
}

fn store_result(resp: &StoreResponse) -> &'static str {
    let write = |e: &WriteError| match e {
        WriteError::Unavailable => "unavailable",
        WriteError::Throttled => "throttled",
        WriteError::Indeterminate => "indeterminate",
    };
    let read = |e: &ReadError| match e {
        ReadError::Unavailable => "unavailable",
        ReadError::Throttled => "throttled",
    };
    match resp {
        StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(_)))
        | StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_)))
        | StoreResponse::Get(Ok(_))
        | StoreResponse::ListFrom(Ok(_)) => "ok",
        StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::AlreadyExists)) => "already_exists",
        StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::VersionMismatch)) => "version_mismatch",
        StoreResponse::PutIfAbsent(Err(e)) | StoreResponse::PutIfVersion(Err(e)) => write(e),
        StoreResponse::Get(Err(e)) | StoreResponse::ListFrom(Err(e)) => read(e),
    }
}

/// The metrics the driver records: gauges on each tick, store calls as their answers arrive.
#[derive(Debug)]
pub struct DriverMetrics {
    virtual_table: SharedString,
    requests_in_progress: Gauge,
    txns_queued: Gauge,
    reads_waiting: Gauge,
    events_waiting: Gauge,
    busy: Counter,
    last_tick: Gauge,
    serving: Gauge,
    chain_age: Gauge,
    since_snapshot: Gauge,
    past_bound: Counter,
    /// The replica's count of refused entries that `past_bound` already holds.
    past_bound_seen: u64,
    late_replies: Counter,
    /// The log's count of late replies that `late_replies` already holds.
    late_replies_seen: u64,
    keys: Gauge,
    resident: Gauge,
    log_bytes: Counter,
    /// The handles of each store, operation and result seen so far.
    calls: BTreeMap<(&'static str, &'static str, &'static str), (Counter, Histogram)>,
}

impl DriverMetrics {
    pub fn new(telemetry: &Telemetry) -> Self {
        let table = &telemetry.virtual_table;
        let labelled = |name: &'static str| gauge!(name, "virtual_table" => table.clone());
        Self {
            requests_in_progress: labelled("pulicat_requests_in_progress"),
            txns_queued: labelled("pulicat_txns_queued"),
            reads_waiting: labelled("pulicat_reads_waiting"),
            events_waiting: labelled("pulicat_driver_events_waiting"),
            busy: counter!("pulicat_driver_busy_nanoseconds_total",
                "virtual_table" => table.clone()),
            last_tick: labelled("pulicat_last_tick_seconds"),
            serving: labelled("pulicat_serving"),
            chain_age: labelled("pulicat_chain_age_seconds"),
            since_snapshot: labelled("pulicat_entries_since_snapshot"),
            past_bound: counter!("pulicat_entries_past_bound_total",
                "virtual_table" => table.clone()),
            past_bound_seen: 0,
            late_replies: counter!("pulicat_log_replies_late_total",
                "virtual_table" => table.clone()),
            late_replies_seen: 0,
            keys: labelled("pulicat_keys"),
            resident: gauge!("pulicat_process_resident_bytes"),
            log_bytes: counter!("pulicat_log_bytes_written_total",
                "virtual_table" => table.clone()),
            calls: BTreeMap::new(),
            virtual_table: table.clone(),
        }
    }

    /// Sets the gauges from `replica` at `now`, the driver's clock, with the `events` in the
    /// driver's queue, the client service's `requests` slots when known, and the time `busy`
    /// spent handling events since the last tick.
    pub fn tick(
        &mut self,
        replica: &Replica,
        now: pulicat_core::Instant,
        events: usize,
        requests: Option<&Semaphore>,
        busy: Duration,
    ) {
        if let Some(slots) = requests {
            let taken = MAX_REQUESTS_IN_PROGRESS.saturating_sub(slots.available_permits());
            self.requests_in_progress.set(float(taken));
        }
        self.txns_queued.set(float(replica.queued()));
        self.reads_waiting.set(float(replica.waiting_reads()));
        self.events_waiting.set(float(events));
        self.busy
            .increment(u64::try_from(busy.as_nanos()).unwrap_or(u64::MAX));
        let unix = SystemTime::now().duration_since(UNIX_EPOCH);
        self.last_tick.set(unix.unwrap_or_default());
        self.serving
            .set(if replica.needs_reload() { 0.0 } else { 1.0 });
        self.chain_age
            .set(Duration::from_nanos(replica.chain_age(now)));
        self.since_snapshot
            .set(float(replica.applied_since_snapshot()));
        self.keys.set(float(replica.key_count()));
        self.count_log(replica);
    }

    /// Takes the last counts of `old`, a replica about to be replaced by one that counts from 0.
    pub fn replaced(&mut self, old: &Replica) {
        self.count_log(old);
        (self.past_bound_seen, self.late_replies_seen) = (0, 0);
    }

    fn count_log(&mut self, replica: &Replica) {
        let count = replica.past_bound();
        self.past_bound
            .increment(count.saturating_sub(self.past_bound_seen));
        self.past_bound_seen = count;
        let count = replica.log().stats().late;
        self.late_replies
            .increment(count.saturating_sub(self.late_replies_seen));
        self.late_replies_seen = count;
    }

    /// Sets the process's resident memory, read from `/proc/self/status` on Linux.
    pub fn memory(&self) {
        if let Some(bytes) = resident_bytes() {
            self.resident.set(bytes);
        }
    }

    /// Records one store call, and the bytes of a log write that was written.
    pub fn store_call(&mut self, call: &StoreCall) {
        let table = &self.virtual_table;
        let key = (call.store, call.operation, call.result);
        let (calls, took) = self.calls.entry(key).or_insert_with(|| {
            let (store, operation, result) = key;
            let labels = [
                ("virtual_table", table.clone()),
                ("store", store.into()),
                ("operation", operation.into()),
                ("result", result.into()),
            ];
            (
                counter!("pulicat_store_calls_total", &labels),
                histogram!("pulicat_store_call_duration_seconds", &labels),
            )
        });
        calls.increment(1);
        took.record(call.took);
        if call.store == "log" && call.result == "ok" && call.bytes > 0 {
            self.log_bytes
                .increment(u64::try_from(call.bytes).unwrap_or(u64::MAX));
        }
    }
}

/// `n` as a gauge value. Above 2^53 the value is rounded, which no gauge here reaches.
#[allow(clippy::cast_precision_loss)]
fn float(n: impl TryInto<u64>) -> f64 {
    n.try_into().unwrap_or(u64::MAX) as f64
}

/// The `VmRSS` line of `/proc/self/status`, in bytes. `None` outside Linux.
fn resident_bytes() -> Option<f64> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find_map(|l| l.strip_prefix("VmRSS:"))?;
    let kib: f64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    Some(kib * 1024.0)
}
