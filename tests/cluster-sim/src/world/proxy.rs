//! The gRPC proxy between one broker process and the pulicat replicas, on the broker's host.
//!
//! It forwards each call to one replica and moves to the next when that one fails, as a load
//! balancer in front of pulicat would; a failed or stuck connection is replaced, because the
//! simulated TCP never retransmits what a partition dropped. It is where messages between the
//! broker and pulicat are delayed, lost or refused as a busy pulicat refuses them, where the
//! planted bugs alter a Submit or an answer, and where the simulation watches what the broker
//! sends and what pulicat holds.
use super::Bugs;
use super::record::{Ending, Recorder, now_ms};
use crate::rng::Rng;
use mds_kafka_broker_core::ids::{NodeId, RunId};
use mds_kafka_broker_storage::producer_ids::BLOCK;
use mds_kafka_broker_storage::values::{BrokerValue, TopicValue, decode_counter, encode_counter};
use prost::Message as _;
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_proto::v1::kv_server::Kv;
use pulicat_proto::v1::{self as pb, op, read_consistency, submit_response};
use pulicat_server_sim::harness::CLIENT_PORT;
use pulicat_server_sim::harness::EPOCH_MS;
use pulicat_server_sim::net::{Closing, tracked_channel};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tonic::transport::Channel;
use tonic::{Code, Request, Response, Status};

/// How long the proxy waits for a replica before it gives up on it.
const FORWARD_TIMEOUT: Duration = Duration::from_secs(2);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The faults the plan puts on one broker host's link to pulicat, beyond the simulated network.
#[derive(Debug, Default)]
pub struct Faults {
    /// Delay some messages and lose some.
    pub lossy: AtomicBool,
    /// Hold every Submit before it is sent on.
    pub slow_commits: AtomicBool,
    /// Keep the answer of the next registration, then end the broker this way.
    pub armed: Mutex<Option<Ending>>,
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
    Other,
}

/// The replicas and the connection to each.
#[derive(Debug)]
struct Upstream {
    replicas: Vec<&'static str>,
    current: usize,
    clients: Vec<Option<KvClient<Channel>>>,
    closing: Arc<Closing>,
}

impl Upstream {
    fn client(&mut self) -> (usize, KvClient<Channel>) {
        let at = self.current;
        let name = self.replicas[at];
        let closing = Arc::clone(&self.closing);
        let client = self.clients[at]
            .get_or_insert_with(|| KvClient::new(tracked_channel(name, CLIENT_PORT, closing)));
        (at, client.clone())
    }

    /// Drops the connection to replica `at` and moves on from it. Whether it moved.
    fn failed(&mut self, at: usize) -> bool {
        self.clients[at] = None;
        let moved = self.current == at;
        if moved {
            self.current = (at + 1) % self.replicas.len();
        }
        moved
    }
}

/// Who a proxy serves and how.
#[derive(Debug)]
pub struct Setup {
    pub host: &'static str,
    pub node: NodeId,
    pub duplicate: bool,
    pub replicas: Vec<&'static str>,
    pub seed: u64,
    pub bugs: Bugs,
    /// The zones of the layout, in order, for the bug that rewrites zones.
    pub zones: Vec<String>,
    /// The node whose broker record this proxy hides, for the bug that does.
    pub hides: Option<NodeId>,
}

/// One broker process's proxy.
#[derive(Debug)]
pub struct Proxy {
    setup: Setup,
    recorder: Recorder,
    faults: Arc<Faults>,
    process: Arc<Mutex<Process>>,
    upstream: Mutex<Upstream>,
    rng: Mutex<Rng>,
    /// The first answer to each read, for the bug that answers old reads.
    remembered: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
}

impl Proxy {
    pub fn new(
        setup: Setup,
        recorder: Recorder,
        faults: Arc<Faults>,
        process: Arc<Mutex<Process>>,
        closing: Arc<Closing>,
    ) -> Self {
        let mut rng = Rng::new(setup.seed);
        let replicas = setup.replicas.clone();
        let upstream = Upstream {
            current: usize::try_from(rng.below(replicas.len() as u64)).unwrap_or(0),
            clients: vec![None; replicas.len()],
            replicas,
            closing,
        };
        Self {
            setup,
            recorder,
            faults,
            process,
            upstream: Mutex::new(upstream),
            rng: Mutex::new(rng),
            remembered: Mutex::default(),
        }
    }

    fn chance(&self, percent: u64) -> bool {
        lock(&self.rng).percent(percent)
    }

    fn millis(&self, lo: u64, hi: u64) -> Duration {
        Duration::from_millis(lock(&self.rng).range(lo, hi))
    }

    /// Sends `call` to the current replica, and moves on from a replica that fails or does not
    /// answer in time. Faults on the link may delay the message, refuse it before it is sent as a
    /// busy pulicat does (`RESOURCE_EXHAUSTED`, nothing applied), or lose it or its answer (see
    /// `lost`). Each fault the call meets is noted as a link fault of the broker.
    async fn forward<T, F, Fut>(&self, call: F) -> Result<T, Status>
    where
        F: FnOnce(KvClient<Channel>) -> Fut,
        Fut: Future<Output = Result<Response<T>, Status>>,
    {
        let lossy = self.faults.lossy.load(Ordering::SeqCst);
        if lossy && self.chance(20) {
            self.fault("proxy.delayed");
            sleep(self.millis(50, 1_500)).await;
        }
        if lossy && self.chance(5) {
            self.fault("proxy.busy_refusals");
            return Err(Status::resource_exhausted("too many requests in progress"));
        }
        if lossy && self.chance(8) {
            self.fault("proxy.lost_requests");
            return self.lost().await;
        }
        let (at, client) = lock(&self.upstream).client();
        let answer = match timeout(FORWARD_TIMEOUT, call(client)).await {
            Ok(Ok(answer)) => answer.into_inner(),
            Ok(Err(status)) => return Err(self.failed(at, status)),
            Err(_) => return Err(self.failed(at, Status::unavailable("no answer in time"))),
        };
        if lossy && self.chance(8) {
            self.fault("proxy.lost_answers");
            return self.lost().await;
        }
        Ok(answer)
    }

    /// Counts a fault of the link and notes it for the broker.
    fn fault(&self, name: &'static str) {
        self.recorder.bump(name);
        self.recorder.link_fault(self.setup.node);
    }

    fn failed(&self, at: usize, status: Status) -> Status {
        let refused = matches!(
            status.code(),
            Code::InvalidArgument | Code::FailedPrecondition | Code::OutOfRange
        );
        if refused {
            return status;
        }
        self.recorder.link_fault(self.setup.node);
        if lock(&self.upstream).failed(at) {
            self.recorder.bump("proxy.failovers");
        }
        Status::unavailable(format!("the replica failed: {}", status.message()))
    }

    /// A lost message: never answered, or answered as a broken connection is, `UNKNOWN`
    /// ("transport error", what tonic reports when the connection closes under a call) or
    /// `UNAVAILABLE`.
    async fn lost<T>(&self) -> Result<T, Status> {
        let how = lock(&self.rng).below(3);
        if how == 0 {
            std::future::pending::<()>().await;
        }
        sleep(self.millis(0, 200)).await;
        if how == 1 {
            self.recorder.bump("proxy.broken_connections");
            return Err(Status::unknown("transport error"));
        }
        Err(Status::unavailable("the connection was reset"))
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

fn number(key: &[u8], prefix: &str) -> Option<u64> {
    std::str::from_utf8(key.strip_prefix(prefix.as_bytes())?)
        .ok()?
        .parse()
        .ok()
}

fn kind(ops: &[pb::Op]) -> Kind {
    let keys: Vec<&[u8]> = ops.iter().map(key).collect();
    if let Some(run) = ops
        .iter()
        .filter(|o| is_put(o))
        .find_map(|o| number(key(o), "r/"))
    {
        return Kind::Registration(RunId(run));
    }
    match (keys.as_slice(), ops.first()) {
        ([b, f], Some(first)) if b.starts_with(b"b/") && f.starts_with(b"f/") && !is_put(first) => {
            Kind::Deregistration
        }
        ([b], Some(first)) if b.starts_with(b"b/") && is_put(first) => Kind::Heartbeat,
        ([t, ..], _) if *t == b"topics" => Kind::Create,
        ([.., td], _) if td.starts_with(b"td/") => Kind::Delete,
        ([t], _) if t.starts_with(b"t/") => Kind::Grow,
        ([p], _) if *p == b"pid" => Kind::ProducerIds,
        _ => Kind::Other,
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

impl Proxy {
    /// What a Submit of `kind` changes in what the proxy knows, before it is sent.
    fn note_submit(&self, txn_id: &[u8], kind: Kind) {
        self.recorder.sent(txn_id, self.setup.host);
        let now = now_ms();
        let mut process = lock(&self.process);
        match kind {
            Kind::Registration(_) => {
                let waited = process.registering.is_some_and(|(_, reads)| reads > 1);
                if waited {
                    self.recorder.bump("registration.waited");
                    if self.setup.duplicate {
                        self.recorder.bump("duplicate.waited");
                    }
                }
            }
            Kind::Deregistration => {}
            _ => {
                if let Some(run) = process.current {
                    self.recorder
                        .run(run, |facts| facts.last_write_ms = Some(now));
                }
            }
        }
        if matches!(kind, Kind::Registration(_)) {
            process.registering.get_or_insert((now, 0));
        }
    }

    /// Plants the bugs that alter a Submit.
    fn plant(&self, ops: &mut Vec<pb::Op>, kind: Kind) {
        let bugs = self.setup.bugs;
        match kind {
            Kind::Create if bugs.reuse_topic_number => {
                if let Some(put) = ops.first_mut().and_then(put_of)
                    && let Ok(n) = decode_counter(&put.value)
                    && n >= 2
                {
                    put.value = encode_counter(n - 1);
                }
            }
            Kind::Create if bugs.create_ignores_existing_name => {
                if let Some(put) = ops.get_mut(1).and_then(put_of) {
                    put.cond = None;
                }
            }
            Kind::Grow if bugs.shrink_partitions => {
                if let Some(put) = ops.first_mut().and_then(put_of)
                    && let Ok(mut topic) = TopicValue::decode(put.value.as_slice())
                {
                    topic.partitions = 1;
                    put.value = topic.encode_to_vec();
                }
            }
            Kind::Delete if bugs.delete_keeps_name => {
                ops.retain(|o| !key(o).starts_with(b"tn/"));
            }
            Kind::Registration(_) if bugs.register_skips_fence => {
                ops.retain(|o| !key(o).starts_with(b"f/"));
            }
            Kind::ProducerIds if bugs.reuse_producer_ids => {
                if let Some(put) = ops.first_mut().and_then(put_of)
                    && let Ok(n) = decode_counter(&put.value)
                {
                    put.value = encode_counter(n.saturating_sub(BLOCK.unsigned_abs()));
                }
            }
            _ => {}
        }
    }

    /// What a committed Submit of `kind` changes in what the proxy knows, once its answer is
    /// passed on to the broker.
    fn note_committed(&self, txn_id: &[u8], kind: Kind) {
        let sent = <[u8; 16]>::try_from(txn_id)
            .ok()
            .and_then(|id| self.recorder.lock().sent.get(&id).map(|(at, _)| *at))
            .unwrap_or_else(now_ms);
        let mut process = lock(&self.process);
        match kind {
            Kind::Registration(run) => {
                let started = process.registering.take().map_or(sent, |(at, _)| at);
                process.current = Some(run);
                process.last_beat_ms = started;
            }
            Kind::Heartbeat => process.last_beat_ms = process.last_beat_ms.max(sent),
            _ => {}
        }
    }

    /// Notes a read of the registry by a registration: the first one ends the run before it.
    fn note_registry_read(&self, keys: &[Vec<u8>]) {
        let registry = keys.len() == 2 && keys[1] == b"runs" && keys[0].starts_with(b"b/");
        if !registry {
            return;
        }
        let now = now_ms();
        let mut process = lock(&self.process);
        if process.registering.is_none() && process.current.is_some() {
            let limit = process.last_beat_ms + 9_000;
            self.recorder.bump(if now + 10 >= limit {
                "run.ended_by_limit"
            } else {
                "run.ended_early"
            });
        }
        let reads = process.registering.map_or(0, |(_, n)| n) + 1;
        process.registering = Some((now, reads));
    }

    /// Plants the bugs that alter the broker records a scan answers.
    fn plant_in_scan(&self, items: &mut Vec<pb::ScanItem>) {
        let bugs = self.setup.bugs;
        if let Some(hidden) = self.setup.hides {
            let key = format!("b/{}", hidden.0);
            items.retain(|item| item.key != key.as_bytes());
        }
        if !bugs.answer_other_zone && !bugs.fresh_heartbeats {
            return;
        }
        for item in items {
            let Ok(mut broker) = BrokerValue::decode(item.value.as_slice()) else {
                continue;
            };
            if bugs.answer_other_zone {
                let zones = &self.setup.zones;
                let next = broker
                    .rack
                    .as_ref()
                    .and_then(|r| zones.iter().position(|z| z == r))
                    .map(|i| zones[(i + 1) % zones.len()].clone());
                broker.rack = next.or(broker.rack);
            }
            if bugs.fresh_heartbeats {
                broker.heartbeat_ms = EPOCH_MS + now_ms();
            }
            item.value = broker.encode_to_vec();
        }
    }

    /// For the bug that answers old reads: the first answer to this read, three times in ten.
    fn old_answer<R: prost::Message + Default>(&self, request: &[u8]) -> Option<R> {
        if !self.setup.bugs.stale_reads || !self.chance(30) {
            return None;
        }
        let old = lock(&self.remembered).get(request).cloned()?;
        R::decode(old.as_slice()).ok()
    }

    fn remember(&self, request: Vec<u8>, answer: &impl prost::Message) {
        if self.setup.bugs.stale_reads {
            lock(&self.remembered)
                .entry(request)
                .or_insert_with(|| answer.encode_to_vec());
        }
    }

    /// Ends the broker if a registration was armed to, keeping its answer. Whether it did.
    async fn armed_registration(&self) -> bool {
        let Some(ending) = lock(&self.faults.armed).take() else {
            return false;
        };
        self.recorder.lock().fired.push((self.setup.node, ending));
        self.recorder.bump(match ending {
            Ending::Crash => "registration.lost_then_crashed",
            Ending::Stop => "registration.lost_then_stopped",
        });
        std::future::pending::<()>().await;
        true
    }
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
        self.plant(&mut request.ops, kind);
        if self.faults.slow_commits.load(Ordering::SeqCst) {
            self.recorder.bump("proxy.slowed_commits");
            sleep(self.millis(2_100, 3_200)).await;
        }
        let txn_id = request.txn_id.clone();
        let answer = self
            .forward(|mut c| async move { c.submit(request).await })
            .await?;
        let committed = match &answer.outcome {
            Some(submit_response::Outcome::Committed(done)) => done.version,
            Some(submit_response::Outcome::Aborted(aborted)) => {
                if aborted.failed_op == 0 && matches!(kind, Kind::Create | Kind::Registration(_)) {
                    self.recorder.bump("counter.races");
                }
                None
            }
            None => None,
        };
        if let Some(version) = committed {
            self.recorder.saw(version.pos + 1);
            if matches!(kind, Kind::Registration(_)) && self.armed_registration().await {
                return Err(Status::unavailable("unreachable"));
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
        self.recorder.saw(answer.at);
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
        let answer = self
            .forward(|mut c| async move { c.transact_get(request).await })
            .await?;
        self.recorder.saw(answer.at);
        if stale {
            self.remember(bytes, &answer);
        }
        Ok(Response::new(answer))
    }

    async fn scan(
        &self,
        request: Request<pb::ScanRequest>,
    ) -> Result<Response<pb::ScanResponse>, Status> {
        let request = request.into_inner();
        let brokers = request.prefix == b"b/";
        let stale = catalog_read(&[&request.prefix], request.consistency.as_ref());
        let bytes = request.encode_to_vec();
        if stale && let Some(old) = self.old_answer(&bytes) {
            return Ok(Response::new(old));
        }
        let mut answer = self
            .forward(|mut c| async move { c.scan(request).await })
            .await?;
        self.recorder.saw(answer.at);
        if stale {
            self.remember(bytes, &answer);
        }
        if brokers {
            self.plant_in_scan(&mut answer.items);
        }
        Ok(Response::new(answer))
    }
}
