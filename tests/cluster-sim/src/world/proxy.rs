//! The gRPC proxy between one broker process and the pulicat replicas, on the broker's host.
//!
//! It forwards each call to one replica and moves to the next when that one fails, as a load
//! balancer in front of pulicat would; a failed or stuck connection is replaced, because the
//! simulated TCP never retransmits what a partition dropped. It is where messages between the
//! broker and pulicat are delayed, lost or refused as a busy pulicat refuses them, where the
//! planted bugs alter a Submit or an answer, and where the simulation watches what the broker
//! sends and what pulicat holds.
mod faults;
mod notes;
mod plant;

use super::Bugs;
use super::link::{Answers, Lag, Link, level_of, lock};
use super::record::{Ending, Recorder, now_ms};
use mds_kafka_broker_core::ids::{IngestSeq, NodeId, RunId};
use mds_kafka_broker_storage::keys::file_record;
use prost::Message as _;
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_proto::v1::kv_server::Kv;
use pulicat_proto::v1::{self as pb, op, read_consistency, submit_response};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::sleep;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

/// What a read of the logs reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LogRead {
    /// The end and the start of partitions, with the count of files committed.
    Bounds,
    /// The records of committed files.
    Files,
    /// The entries of a partition.
    Entries,
}

/// What a read of keys reads, if it is a read of the logs' bounds.
fn bounds_read(keys: &[&[u8]]) -> Option<LogRead> {
    let (first, counters) = keys.split_first()?;
    let counters = counters.iter().all(|k| k.starts_with(b"d/"));
    (*first == b"i" && counters).then_some(LogRead::Bounds)
}

/// What a scan of `prefix` reads, if it is a read of the logs.
fn scanned(prefix: &[u8]) -> Option<LogRead> {
    if prefix == b"i/" {
        Some(LogRead::Files)
    } else if prefix.starts_with(b"d/") {
        Some(LogRead::Entries)
    } else {
        None
    }
}

/// What the proxy knows of the process it serves.
#[derive(Debug, Default)]
pub struct Process {
    /// The run the process serves: the one whose registration answer last reached it.
    pub current: Option<RunId>,
    /// When the run's last successful heartbeat, or its registration, started.
    last_beat_ms: u64,
    /// When the latest read of the registry for a registration was received, and how many
    /// such reads the registration made; `None` while not registering.
    registering: Option<(u64, u32)>,
}

/// What kind of Submit a broker sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Registration(RunId),
    Deregistration,
    Heartbeat,
    Create,
    Delete,
    Grow,
    ProducerIds,
    /// The commit of a file: its first op puts `w/{run}/{seq}`.
    FileCommit,
    /// One that only a background job sends.
    Job,
    Other,
}

/// Who a proxy serves and how.
#[derive(Debug)]
pub struct Setup {
    pub host: &'static str,
    pub node: NodeId,
    pub duplicate: bool,
    pub bugs: Bugs,
    /// The zones of the layout, in order, for the bug that rewrites zones.
    pub zones: Vec<String>,
    /// The node whose broker record this proxy hides, for the bug that does.
    pub hides: Option<NodeId>,
    /// The replicas that are behind.
    pub lag: Arc<Lag>,
}

/// One broker process's proxy.
#[derive(Debug)]
pub struct Proxy {
    setup: Setup,
    recorder: Recorder,
    link: Link,
    process: Arc<Mutex<Process>>,
    /// The first answer to each read, for the bug that answers old reads.
    remembered: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
    /// The high watermarks file commits added to, for the bug that resets one.
    marks: Mutex<BTreeSet<Vec<u8>>>,
    /// Whether the last Submit of a job aborted: the next may be the same change made again at once.
    job_aborted: AtomicBool,
    /// The files whose commit aborted, by their `w/` key, with the path their next commit takes.
    aborted: Mutex<BTreeMap<Vec<u8>, &'static str>>,
    /// The answers to reads of the logs from the last seconds, for a replica that is behind, and
    /// to reads of the catalog, for the bug that answers them late.
    kept: Mutex<BTreeMap<Vec<u8>, Answers>>,
}

impl Proxy {
    pub fn new(setup: Setup, recorder: Recorder, link: Link, process: Arc<Mutex<Process>>) -> Self {
        Self {
            setup,
            recorder,
            link,
            process,
            remembered: Mutex::default(),
            marks: Mutex::default(),
            job_aborted: AtomicBool::default(),
            aborted: Mutex::default(),
            kept: Mutex::default(),
        }
    }

    fn chance(&self, percent: u64) -> bool {
        self.link.chance(percent)
    }

    fn millis(&self, lo: u64, hi: u64) -> Duration {
        self.link.millis(lo, hi)
    }

    fn bump(&self, name: &'static str) {
        self.recorder.bump(name);
    }

    /// Notes that a read of the logs was answered with what the replica held a while ago.
    fn note_old_read(&self) {
        self.bump("proxy.lagged_reads");
        let read = (self.setup.node, now_ms());
        self.recorder.lock().old_reads.push(read);
    }

    fn saw(&self, len: u64) {
        self.recorder.saw(len);
    }

    fn bugs(&self) -> Bugs {
        self.setup.bugs
    }

    fn duplicate(&self) -> bool {
        self.setup.duplicate
    }

    fn hides(&self) -> Option<NodeId> {
        self.setup.hides
    }

    fn zones(&self) -> Vec<String> {
        self.setup.zones.clone()
    }

    /// Notes a Submit of `kind`. One of a job is noted as the start of a batch, unless it was sent
    /// before or follows one that aborted.
    fn note_sent(&self, txn_id: &[u8], kind: Kind) {
        let is_new = self.recorder.sent(txn_id, self.setup.host);
        if kind == Kind::Job && is_new && !self.job_aborted.swap(false, Ordering::SeqCst) {
            let batch = (self.setup.host, now_ms());
            self.recorder.lock().job_submits.push(batch);
        }
    }

    fn sent_at(&self, txn_id: &[u8]) -> Option<u64> {
        <[u8; 16]>::try_from(txn_id)
            .ok()
            .and_then(|id| self.recorder.lock().sent.get(&id).map(|(at, _)| *at))
    }

    /// Notes that the node is registered: a fault that ended its run is over.
    fn note_registered(&self) {
        self.recorder
            .job_fault_over(self.setup.node, now_ms(), true);
    }

    fn note_run_write(&self, run: RunId, now: u64) {
        self.recorder
            .run(run, |facts| facts.last_write_ms = Some(now));
    }

    fn fire(&self, ending: Ending) {
        self.recorder.lock().fired.push((self.setup.node, ending));
    }

    fn with_process<R>(&self, change: impl FnOnce(&mut Process) -> R) -> R {
        change(&mut lock(&self.process))
    }

    fn take_abort_path(&self, file: &[u8]) -> Option<&'static str> {
        lock(&self.aborted).remove(file)
    }

    fn remember_abort(&self, file: Vec<u8>, path: &'static str) {
        lock(&self.aborted).insert(file, path);
    }

    fn reset_mark(&self, added: &BTreeSet<Vec<u8>>) -> Option<Vec<u8>> {
        let mut marks = lock(&self.marks);
        let other = marks.iter().find(|k| !added.contains(*k)).cloned();
        marks.extend(added.iter().cloned());
        other
    }

    fn first_answer(&self, request: &[u8]) -> Option<Vec<u8>> {
        lock(&self.remembered).get(request).cloned()
    }

    fn remember_first(&self, request: Vec<u8>, bytes: Vec<u8>) {
        lock(&self.remembered).entry(request).or_insert(bytes);
    }

    fn kept_from(&self, request: &[u8], since: u64) -> Option<Vec<u8>> {
        let kept = lock(&self.kept);
        kept.get(request)?
            .iter()
            .find(|(at, _)| *at >= since)
            .map(|(_, old)| old.clone())
    }

    fn kept_until(&self, request: &[u8], until: u64) -> Option<Vec<u8>> {
        let kept = lock(&self.kept);
        kept.get(request)?
            .iter()
            .rev()
            .find(|(at, _)| *at <= until)
            .map(|(_, old)| old.clone())
    }

    fn keep_answer(&self, request: Vec<u8>, bytes: Vec<u8>, ttl: u64) {
        let now = now_ms();
        let mut kept = lock(&self.kept);
        let answers = kept.entry(request).or_default();
        answers.push_back((now, bytes));
        while answers.front().is_some_and(|(at, _)| now > at + ttl) {
            answers.pop_front();
        }
    }

    fn next_u64(&self) -> u64 {
        self.link.rng().next_u64()
    }

    fn rng_range(&self, lo: u64, hi: u64) -> u64 {
        self.link.rng().range(lo, hi)
    }

    async fn forward<T, F, Fut>(&self, call: F) -> Result<T, Status>
    where
        F: FnOnce(KvClient<Channel>) -> Fut,
        Fut: Future<Output = Result<Response<T>, Status>>,
    {
        self.link.forward(call).await
    }

    fn failed(&self, at: usize, status: Status) -> Status {
        self.link.failed(at, status)
    }

    fn upstream_client(&self) -> (usize, KvClient<Channel>) {
        self.link.client()
    }

    fn lag_behind_current(&self) -> bool {
        self.setup.lag.behind(self.link.current())
    }

    fn any_lag(&self) -> bool {
        self.setup.lag.any()
    }

    fn take_crash_after_commit(&self) -> bool {
        self.link
            .faults()
            .crash_after_commit
            .swap(false, Ordering::SeqCst)
    }

    fn take_crash_after_delete(&self) -> bool {
        let faults = self.link.faults();
        faults.crash_after_delete.swap(false, Ordering::SeqCst)
    }

    fn take_replace_in_pass(&self) -> bool {
        let faults = self.link.faults();
        faults.replace_in_pass.swap(false, Ordering::SeqCst)
    }

    fn take_armed(&self) -> Option<Ending> {
        lock(&self.link.faults().armed).take()
    }
}

fn key(op: &pb::Op) -> &[u8] {
    match &op.op {
        Some(op::Op::Put(p)) => &p.key,
        Some(op::Op::Delete(d)) => &d.key,
        Some(op::Op::Check(c)) => &c.key,
        Some(op::Op::Append(a)) => &a.key,
        None => &[],
    }
}

fn put_of(op: &mut pb::Op) -> Option<&mut pb::Put> {
    match &mut op.op {
        Some(op::Op::Put(put)) => Some(put),
        _ => None,
    }
}

fn is_put(op: &pb::Op) -> bool {
    matches!(op.op, Some(op::Op::Put(_)))
}

fn keys_of(ops: &[pb::Op]) -> BTreeSet<Vec<u8>> {
    ops.iter().map(|op| key(op).to_vec()).collect()
}

fn number(key: &[u8], prefix: &str) -> Option<u64> {
    std::str::from_utf8(key.strip_prefix(prefix.as_bytes())?)
        .ok()?
        .parse()
        .ok()
}

fn kind(ops: &[pb::Op]) -> Kind {
    let keys: Vec<&[u8]> = ops.iter().map(key).collect();
    if ops.first().is_some_and(is_put) && keys.first().is_some_and(|k| k.starts_with(b"w/")) {
        return Kind::FileCommit;
    }
    // A registration raises `runs`, and a reservation of file numbers checks the fence. Other
    // writes of a run record are of the jobs, and may be of another run than the sender's.
    let of_own_run = |k: &&[u8]| *k == b"runs" || k.starts_with(b"f/");
    let mut puts = ops.iter().filter(|o| is_put(o));
    if keys.iter().any(of_own_run)
        && let Some(run) = puts.find_map(|o| number(key(o), "r/"))
    {
        return Kind::Registration(RunId(run));
    }
    match (keys.as_slice(), ops.first()) {
        ([b, f], Some(first)) if b.starts_with(b"b/") && f.starts_with(b"f/") && !is_put(first) => {
            Kind::Deregistration
        }
        ([b], Some(first)) if b.starts_with(b"b/") && is_put(first) => Kind::Heartbeat,
        ([t, ..], _) if *t == b"topics" => Kind::Create,
        // The clear of a deleted topic deletes the mark that its delete put.
        ([.., td], _) if td.starts_with(b"td/") && ops.last().is_some_and(is_put) => Kind::Delete,
        ([t], _) if t.starts_with(b"t/") => Kind::Grow,
        ([p], _) if *p == b"pid" => Kind::ProducerIds,
        _ if is_of_a_job(ops) => Kind::Job,
        _ => Kind::Other,
    }
}

/// Whether only a background job sends a Submit of `ops`: one that trims file records, takes files
/// off a queue, changes nothing but the record of a run, forgets a run, or clears a deleted topic.
/// A `DeleteRecords` moves log starts by the same Submit as a job, and a writer too deletes the
/// owners of producers, so those are not told apart here.
fn is_of_a_job(ops: &[pb::Op]) -> bool {
    let puts = |op: &pb::Op, prefix: &[u8]| is_put(op) && key(op).starts_with(prefix);
    match ops {
        [record] if puts(record, b"r/") => true,
        [queued, trimmed, ..] if puts(queued, b"gc/") => key(trimmed).starts_with(b"i/"),
        [first, ..] => {
            let prefixes: [&[u8]; 4] = [b"gc/", b"r/", b"d/", b"td/"];
            !is_put(first) && prefixes.iter().any(|p| key(first).starts_with(p))
        }
        [] => false,
    }
}

/// Whether a read is Linearizable and of catalog keys only.
fn catalog_read(keys: &[&[u8]], consistency: Option<&pb::ReadConsistency>) -> bool {
    let linearizable = matches!(
        consistency.and_then(|c| c.level.as_ref()),
        Some(read_consistency::Level::Linearizable(_))
    );
    let catalog = |k: &&[u8]| k.starts_with(b"t");
    linearizable && !keys.is_empty() && keys.iter().all(catalog)
}

#[tonic::async_trait]
impl Kv for Proxy {
    async fn submit(
        &self,
        request: Request<pb::SubmitRequest>,
    ) -> Result<Response<pb::SubmitResponse>, Status> {
        let mut request = request.into_inner();
        let kind = kind(&request.ops);
        self.note_submit(&request.txn_id, kind);
        let catalog = matches!(kind, Kind::Create | Kind::Delete | Kind::Grow);
        if self.setup.bugs.refuse_catalog_submits && catalog && self.chance(30) {
            return Err(Status::internal("refused by the proxy"));
        }
        let file_commit = kind == Kind::FileCommit;
        if file_commit {
            self.note_file_commit(&request.ops);
        }
        self.plant(&mut request.ops, kind);
        if file_commit && self.setup.bugs.answer_unsent_commits && self.chance(10) {
            return Ok(Response::new(Self::unsent(&request.ops)));
        }
        let ops = file_commit.then(|| request.ops.clone());
        let losing = self.link.faults().lose_heartbeats.load(Ordering::SeqCst);
        if losing && kind == Kind::Heartbeat {
            self.link.fault("proxy.lost_heartbeats");
            return Err(Status::unavailable("the heartbeat was lost"));
        }
        self.replace(kind, &request).await?;
        self.crash_after_delete(kind, &request.ops).await;
        let job_keys = (kind == Kind::Job).then(|| keys_of(&request.ops));
        if self.link.faults().slow_commits.load(Ordering::SeqCst) {
            self.bump("proxy.slowed_commits");
            sleep(self.millis(2_100, 3_200)).await;
        }
        let txn_id = request.txn_id.clone();
        let answer = if losing && file_commit {
            self.late(request).await?
        } else {
            self.forward(|mut c| async move { c.submit(request).await })
                .await?
        };
        let committed = match &answer.outcome {
            Some(submit_response::Outcome::Committed(done)) => done.version,
            Some(submit_response::Outcome::Aborted(aborted)) => {
                if kind == Kind::Job {
                    self.job_aborted.store(true, Ordering::SeqCst);
                }
                if aborted.failed_op == 0 && matches!(kind, Kind::Create | Kind::Registration(_)) {
                    self.bump("counter.races");
                }
                if let Some(ops) = &ops {
                    let failed = usize::try_from(aborted.failed_op).unwrap_or(usize::MAX);
                    self.note_aborted_commit(ops, failed);
                }
                None
            }
            None => None,
        };
        if let Some(version) = committed {
            self.saw(version.pos + 1);
            if matches!(kind, Kind::Registration(_)) && self.armed_registration().await {
                return Err(Status::unavailable("unreachable"));
            }
            if let Some(ops) = &ops {
                self.crash_if_armed().await;
                if self.setup.bugs.commit_twice {
                    self.commit_again(ops).await;
                }
            }
            if let Some(keys) = &job_keys {
                self.recorder.job_done(self.setup.host, keys);
            }
            self.note_committed(&txn_id, kind);
        }
        Ok(Response::new(answer))
    }

    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetResponse>, Status> {
        let request = request.into_inner();
        let stale = catalog_read(&[&request.key], request.consistency.as_ref());
        let bytes = request.encode_to_vec();
        if stale && let Some(old) = self.old_answer(&bytes) {
            return Ok(Response::new(old));
        }
        let answer = self
            .forward(|mut c| async move { c.get(request).await })
            .await?;
        self.saw(answer.at);
        if stale {
            self.remember(bytes, &answer);
        }
        Ok(Response::new(answer))
    }

    async fn transact_get(
        &self,
        request: Request<pb::TransactGetRequest>,
    ) -> Result<Response<pb::TransactGetResponse>, Status> {
        let request = request.into_inner();
        self.note_registry_read(&request.keys);
        let keys: Vec<&[u8]> = request.keys.iter().map(Vec::as_slice).collect();
        let stale = catalog_read(&keys, request.consistency.as_ref());
        let bytes = request.encode_to_vec();
        if stale && let Some(old) = self.old_answer(&bytes) {
            return Ok(Response::new(old));
        }
        let log = bounds_read(&keys);
        let level = level_of(request.consistency.as_ref());
        if let Some(read) = log
            && let Some(old) = self.old_log_answer(&bytes, read, level)
        {
            return Ok(Response::new(old));
        }
        let keys = request.keys.clone();
        let mut answer = self
            .forward(|mut c| async move { c.transact_get(request).await })
            .await?;
        self.saw(answer.at);
        if stale {
            self.remember(bytes.clone(), &answer);
        }
        if let Some(read) = log {
            self.note_log_answer(bytes, read, level, &answer);
            self.plant_in_bounds(&mut answer.states, level);
        }
        self.plant_in_states(&keys, &mut answer.states);
        Ok(Response::new(answer))
    }

    async fn scan(
        &self,
        request: Request<pb::ScanRequest>,
    ) -> Result<Response<pb::ScanResponse>, Status> {
        let request = request.into_inner();
        let (brokers, topics) = (request.prefix == b"b/", request.prefix == b"t/");
        let stale = catalog_read(&[&request.prefix], request.consistency.as_ref());
        let bytes = request.encode_to_vec();
        if stale && let Some(old) = self.old_answer(&bytes) {
            return Ok(Response::new(old));
        }
        let log = scanned(&request.prefix);
        let level = level_of(request.consistency.as_ref());
        if let Some(read) = log
            && let Some(old) = self.old_log_answer(&bytes, read, level)
        {
            return Ok(Response::new(old));
        }
        let mut answer = self
            .forward(|mut c| async move { c.scan(request).await })
            .await?;
        self.saw(answer.at);
        if stale {
            self.remember(bytes.clone(), &answer);
        }
        if let Some(read) = log {
            self.note_log_answer(bytes, read, level, &answer);
        }
        if log == Some(LogRead::Files) && self.setup.bugs.hide_file_record {
            let hidden = file_record(IngestSeq(3));
            answer.items.retain(|item| item.key != hidden);
        }
        if brokers {
            self.plant_in_scan(&mut answer.items);
        }
        if topics && self.setup.bugs.short_log_retention {
            Self::shorten_retention(&mut answer.items);
        }
        Ok(Response::new(answer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mds_kafka_broker_core::ids::{FileName, ProducerId, TopicNum, TopicPartition};
    use mds_kafka_broker_storage::keys::{self, DeadFile};
    use mds_kafka_broker_storage::kv::{Cond, check, delete, put};

    fn put_at(key: Vec<u8>) -> pb::Op {
        put(key, Vec::new(), Cond::Unconditional)
    }

    fn delete_at(key: Vec<u8>) -> pb::Op {
        delete(key, Cond::Unconditional)
    }

    #[test]
    fn a_topic_is_deleted_by_the_submit_that_puts_its_mark_and_not_by_the_clear() {
        let num = TopicNum(17);
        let mark = keys::deleted_topic(num);
        let deletes = [delete_at(keys::topic(num)), put_at(mark.clone())];
        assert_eq!(kind(&deletes), Kind::Delete);
        assert_eq!(kind(&[delete_at(mark)]), Kind::Job);
    }

    #[test]
    fn the_submits_of_the_jobs_are_told_from_those_that_look_like_them() {
        let (run, seq) = (RunId(9), 120);
        let file = FileName { run, seq };
        let dead = keys::dead_file(DeadFile { file, due_ms: 1 });
        let (topic, partition) = (TopicNum(17), 3);
        let at = TopicPartition { topic, partition };
        let record = || put_at(keys::run(run));
        let jobs = [
            vec![put_at(dead.clone()), delete_at(file_record(IngestSeq(42)))],
            vec![
                delete_at(dead.clone()),
                delete_at(keys::file(file)),
                record(),
            ],
            vec![record()],
            vec![delete_at(keys::run(run)), delete_at(keys::taken(run))],
            vec![delete_at(keys::high_watermark(at))],
        ];
        for ops in jobs {
            assert_eq!(kind(&ops), Kind::Job, "{ops:?}");
        }
        let not_fenced = || check(keys::fence(run), Cond::Absent);
        let others = [
            // A run gives up a file it put.
            vec![put_at(dead), not_fenced()],
            // A run reserves file numbers.
            vec![record(), not_fenced()],
            // A `DeleteRecords`, or retention.
            vec![
                check(keys::topic(topic), Cond::Exists),
                put_at(keys::log_start(at)),
            ],
            vec![delete_at(keys::producer_owner(ProducerId(7)))],
        ];
        for ops in others {
            assert_ne!(kind(&ops), Kind::Job, "{ops:?}");
        }
    }
}
