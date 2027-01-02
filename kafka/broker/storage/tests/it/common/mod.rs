//! A fake `Kv` service over in-process connections: an in-memory map with pulicat's conditions,
//! Appends and its limits of 100 keys per transactional read, 100 ops per submit, each on a key of
//! its own, and 1 MiB per page of a scan, a submit applied at most once per transaction id while
//! the fake remembers it, scripted failures, answers that arrive late, slow commits, a fault of every write of one key, a switch
//! that cuts every caller off, a connection closed by an HTTP/2 GOAWAY, and a record of what it was
//! sent. Beside it, an in-memory bucket whose puts and deletes can fail or take time.
//! The broker server's tests use them too.
use bytes::Bytes;
use futures::stream::BoxStream;
use mds_kafka_broker_storage::kv::{Kv, RandomBytes, WallClock};
use mds_kafka_broker_storage::values::{decode_counter, encode_counter};
use object_store::memory::InMemory;
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartId, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use prost::Message as _;
use pulicat_proto::in_process;
use pulicat_proto::v1::abort_reason::Reason;
use pulicat_proto::v1::condition::Kind;
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_proto::v1::kv_server::{Kv as KvService, KvServer};
use pulicat_proto::v1::read_consistency::Level;
use pulicat_proto::v1::{
    AbortReason, Aborted, Append, Committed, Condition, CounterOverflow, Found, GetRequest,
    GetResponse, KeyExists, KeyMissing, KeyState, NotACounter, Op, ReadConsistency, ScanItem,
    ScanRequest, ScanResponse, SubmitRequest, SubmitResponse, TransactGetRequest,
    TransactGetResponse, Version, VersionMismatch, op, scan_request, submit_response,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::time::{Instant, sleep};
use tokio_stream::StreamExt as _;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request, Response, Status};

/// The wall clock of every `Kv` of a fake, in milliseconds, when the fake is made.
pub const EPOCH_MS: u64 = 1_000;

/// A page of a scan ends before its keys and values pass this many bytes, as in pulicat, but holds
/// one key at least.
const SCAN_BYTES: usize = 1 << 20;

/// What the next call does before it is served.
#[derive(Debug)]
pub enum Step {
    Fail(Code),
    Hang,
    /// A submit is applied, then answered `UNAVAILABLE`, as if the answer were lost.
    Lose,
    /// A submit is applied, then never answered.
    Stall,
    /// A submit is applied, then answered `UNAVAILABLE`, and its transaction id is forgotten, as
    /// when the answer was lost and pulicat had moved past the log positions it remembers
    /// outcomes for by the time the submit came again.
    Forget,
    /// The call is served as usual.
    Pass,
}

/// What becomes of every submit that writes one key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// It is never applied, and is answered `UNAVAILABLE`.
    Lost,
    /// It is applied, and is answered `UNAVAILABLE`.
    Unanswered,
    /// It is refused, and sending it again cannot help.
    Refused,
}

/// The keys of a fake, each with its version and its value.
type Data = BTreeMap<Vec<u8>, (Version, Vec<u8>)>;

#[derive(Debug, Default)]
struct Inner {
    data: Data,
    pos: u64,
    script: VecDeque<Step>,
    abort: Option<(u32, Reason)>,
    cut_off: bool,
    cut_off_after_submit: bool,
    lag: Duration,
    commit_wait: Duration,
    faulty: Option<(Vec<u8>, Fault)>,
    outcomes: HashMap<Vec<u8>, submit_response::Outcome>,
    txn_ids: Vec<Vec<u8>>,
    submits: Vec<Vec<Op>>,
    transact_reads: Vec<Vec<Vec<u8>>>,
    /// What a read that takes a replica's state as it is sees, while the replica is behind.
    replica: Option<Data>,
    scans: usize,
    /// The prefix of every scan, a page each.
    scanned: Vec<Vec<u8>>,
}

/// A key and its new value, or `None` for a delete.
type Write = (Vec<u8>, Option<Vec<u8>>);

impl Inner {
    fn write(&mut self, writes: Vec<Write>) -> Version {
        self.pos += 1;
        let version = Version {
            pos: self.pos,
            idx: 0,
        };
        for (key, value) in writes {
            match value {
                Some(value) => self.data.insert(key, (version, value)),
                None => self.data.remove(&key),
            };
        }
        version
    }

    /// The keys that a read at the consistency `asked` sees.
    fn seen(&self, asked: Option<&ReadConsistency>) -> &Data {
        let stale = matches!(asked.and_then(|c| c.level.as_ref()), Some(Level::Stale(_)));
        self.replica
            .as_ref()
            .filter(|_| stale)
            .unwrap_or(&self.data)
    }

    /// Why `cond` fails for `key`, as pulicat answers, if it does.
    fn failure(&self, key: &[u8], cond: Option<&Condition>) -> Option<Reason> {
        let actual = self.data.get(key).map(|(version, _)| *version);
        match cond.and_then(|c| c.kind.as_ref())? {
            Kind::Exists(_) => actual
                .is_none()
                .then_some(Reason::KeyMissing(KeyMissing {})),
            Kind::NotExists(_) => actual.is_some().then_some(Reason::KeyExists(KeyExists {})),
            Kind::VersionEq(v) => {
                (actual != Some(*v)).then_some(Reason::VersionMismatch(VersionMismatch { actual }))
            }
        }
    }

    /// The counter at `key` after adding `n`, or why it cannot be added to.
    fn counter(&self, key: &[u8], n: u64) -> Result<u64, Reason> {
        let old = match self.data.get(key) {
            None => 0,
            Some((_, text)) => {
                decode_counter(text).map_err(|_| Reason::NotACounter(NotACounter {}))?
            }
        };
        old.checked_add(n)
            .ok_or(Reason::CounterOverflow(CounterOverflow {}))
    }

    /// The writes and new counters of an Append, checked as pulicat checks it: its own counter
    /// and entry, then each `also` counter, then each `put_if` condition.
    fn append(&self, append: &Append) -> Result<(Vec<Write>, Vec<u64>), Reason> {
        let own = self.counter(&append.key, append.n)?;
        let entry = [&append.key[..], b"/", &encode_counter(own)].concat();
        if self.data.contains_key(&entry) {
            return Err(Reason::KeyExists(KeyExists {}));
        }
        let mut writes = vec![
            (append.key.clone(), Some(encode_counter(own))),
            (entry, Some(append.value.clone())),
        ];
        let mut counters = vec![own];
        for also in &append.also {
            let next = self.counter(&also.key, also.n)?;
            writes.push((also.key.clone(), Some(encode_counter(next))));
            counters.push(next);
        }
        for put in &append.put_if {
            if let Some(reason) = self.failure(&put.key, put.cond.as_ref()) {
                return Err(reason);
            }
            writes.push((put.key.clone(), Some(put.value.clone())));
        }
        Ok((writes, counters))
    }

    /// Applies `ops` if every condition holds against the state before them.
    fn submit(&mut self, ops: &[Op]) -> submit_response::Outcome {
        let (mut writes, mut counters) = (Vec::new(), Vec::new());
        for (index, operation) in ops.iter().enumerate() {
            let (key, cond, value) = match &operation.op {
                Some(op::Op::Put(put)) => (&put.key, put.cond.as_ref(), Some(put.value.clone())),
                Some(op::Op::Delete(delete)) => (&delete.key, delete.cond.as_ref(), None),
                Some(op::Op::Check(check)) => {
                    let failure = self.failure(&check.key, check.cond.as_ref());
                    if let Some(reason) = failure {
                        return aborted(index, reason);
                    }
                    continue;
                }
                Some(op::Op::Append(append)) => match self.append(append) {
                    Ok((more, added)) => {
                        writes.extend(more);
                        counters.extend(added);
                        continue;
                    }
                    Err(reason) => return aborted(index, reason),
                },
                None => panic!("the fake does not serve an op without a kind"),
            };
            if let Some(reason) = self.failure(key, cond) {
                return aborted(index, reason);
            }
            writes.push((key.clone(), value));
        }
        submit_response::Outcome::Committed(Committed {
            version: Some(self.write(writes)),
            counters,
        })
    }
}

fn aborted(index: usize, reason: Reason) -> submit_response::Outcome {
    submit_response::Outcome::Aborted(Aborted {
        failed_op: u32::try_from(index).unwrap(),
        reason: Some(AbortReason {
            reason: Some(reason),
        }),
    })
}

/// Whether `operation` writes a value that is longer than pulicat holds.
fn too_long(operation: &Op) -> bool {
    let long = |value: &[u8]| value.len() > 64 * 1024;
    match &operation.op {
        Some(op::Op::Put(put)) => long(&put.value),
        Some(op::Op::Append(append)) => {
            long(&append.value) || append.put_if.iter().any(|put| long(&put.value))
        }
        _ => false,
    }
}

/// Whether two of `ops` name one key, an Append's `also` and `put_if` keys among them, which
/// pulicat refuses.
fn named_twice(ops: &[Op]) -> bool {
    let mut seen = BTreeSet::new();
    let mut named = ops.iter().flat_map(|operation| match &operation.op {
        Some(op::Op::Put(put)) => vec![&put.key],
        Some(op::Op::Delete(delete)) => vec![&delete.key],
        Some(op::Op::Check(check)) => vec![&check.key],
        Some(op::Op::Append(append)) => std::iter::once(&append.key)
            .chain(append.also.iter().map(|also| &also.key))
            .chain(append.put_if.iter().map(|put| &put.key))
            .collect(),
        None => Vec::new(),
    });
    !named.all(|key| seen.insert(key))
}

/// The key that a put or a delete writes; `None` for the other ops.
fn written(operation: &Op) -> Option<&Vec<u8>> {
    match &operation.op {
        Some(op::Op::Put(put)) => Some(&put.key),
        Some(op::Op::Delete(delete)) => Some(&delete.key),
        _ => None,
    }
}

/// The state of the fake, shared with the test.
#[derive(Clone, Debug)]
pub struct Fake {
    inner: Arc<Mutex<Inner>>,
    made: Instant,
}

impl Default for Fake {
    fn default() -> Self {
        Self {
            inner: Arc::default(),
            made: Instant::now(),
        }
    }
}

impl Fake {
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap()
    }

    pub fn script(&self, steps: impl IntoIterator<Item = Step>) {
        self.lock().script.extend(steps);
    }

    /// The next submit aborts at op `failed_op` for `reason`.
    pub fn abort_next(&self, failed_op: u32, reason: Reason) {
        self.lock().abort = Some((failed_op, reason));
    }

    /// While `cut_off` is set, no call is answered, as when the network drops every message.
    pub fn cut_off(&self, cut_off: bool) {
        self.lock().cut_off = cut_off;
    }

    /// The next submit is applied and answered, then every caller is cut off.
    pub fn cut_off_after_next_submit(&self) {
        self.lock().cut_off_after_submit = true;
    }

    /// Every answer from now on leaves `lag` after the call was served, as on a slow network.
    pub fn lag(&self, lag: Duration) {
        self.lock().lag = lag;
    }

    /// Every submit from now on is applied and answered `wait` after it arrived, as when
    /// pulicat's log is slow to write. Reads are not slowed.
    pub fn slow_commits(&self, wait: Duration) {
        self.lock().commit_wait = wait;
    }

    /// Every submit from now on that puts or deletes `key` is lost: it is never applied, and is
    /// answered `UNAVAILABLE`. `None` ends that.
    pub fn lose_writes_of(&self, key: Option<&[u8]>) {
        self.fault_writes_of(key, Fault::Lost);
    }

    /// Every submit from now on that puts or deletes `key` meets `fault`. `None` ends that.
    pub fn fault_writes_of(&self, key: Option<&[u8]>, fault: Fault) {
        self.lock().faulty = key.map(|key| (key.to_vec(), fault));
    }

    /// While `behind` is set, a read that takes a replica's state as it is sees the state of
    /// this moment, as from a replica that has fallen behind. Other reads see every write.
    #[allow(dead_code, reason = "the server's tests call it")]
    pub fn replica_behind(&self, behind: bool) {
        let mut inner = self.lock();
        inner.replica = behind.then(|| inner.data.clone());
    }

    /// Writes `value` at `key` with a new version, as another writer would.
    pub fn put(&self, key: &[u8], value: &[u8]) {
        self.lock()
            .write(vec![(key.to_vec(), Some(value.to_vec()))]);
    }

    pub fn delete(&self, key: &[u8]) {
        self.lock().write(vec![(key.to_vec(), None)]);
    }

    pub fn value(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.lock().data.get(key).map(|(_, v)| v.clone())
    }

    /// Every key that starts with `prefix`, in order.
    pub fn keys(&self, prefix: &[u8]) -> Vec<Vec<u8>> {
        let inner = self.lock();
        let found = inner.data.keys().filter(|key| key.starts_with(prefix));
        found.cloned().collect()
    }

    pub fn version(&self, key: &[u8]) -> Option<Version> {
        self.lock().data.get(key).map(|(version, _)| *version)
    }

    /// The transaction id of every submit attempt, in order.
    pub fn txn_ids(&self) -> Vec<Vec<u8>> {
        self.lock().txn_ids.clone()
    }

    /// The ops of every submit attempt, in order.
    pub fn submits(&self) -> Vec<Vec<Op>> {
        self.lock().submits.clone()
    }

    /// The keys of every transactional read, in order.
    pub fn transact_reads(&self) -> Vec<Vec<Vec<u8>>> {
        self.lock().transact_reads.clone()
    }

    pub fn scans(&self) -> usize {
        self.lock().scans
    }

    /// How many pages were scanned under exactly `prefix`.
    #[allow(dead_code, reason = "the server's tests call it")]
    pub fn scans_of(&self, prefix: &[u8]) -> usize {
        let scanned = &self.lock().scanned;
        scanned.iter().filter(|scan| scan == &prefix).count()
    }

    /// The prefix of every page scanned, in order.
    #[allow(dead_code, reason = "the server's tests call it")]
    pub fn scanned(&self) -> Vec<Vec<u8>> {
        self.lock().scanned.clone()
    }

    /// The wall clock every `Kv` of this fake reads: [`EPOCH_MS`] when the fake was made, moving
    /// with `tokio::time`.
    pub fn wall(&self) -> WallClock {
        let made = self.made;
        WallClock::from_fn(move || EPOCH_MS + u64::try_from(made.elapsed().as_millis()).unwrap())
    }

    /// A new client of this fake over a connection of its own.
    pub fn kv(&self, retry_for: Duration, random: RandomBytes) -> Kv {
        self.kv_at(retry_for, random, self.wall())
    }

    /// A new client of this fake that reads the wall clock `wall`.
    pub fn kv_at(&self, retry_for: Duration, random: RandomBytes, wall: WallClock) -> Kv {
        Kv::new(KvClient::new(self.channel()), random, wall, retry_for)
    }

    /// A new connection to this fake.
    pub fn channel(&self) -> Channel {
        let (incoming, channel) = in_process::pair();
        let server = Server::builder()
            .add_service(KvServer::new(self.clone()))
            .serve_with_incoming(incoming);
        tokio::spawn(server);
        channel
    }

    /// A channel to this fake whose first connection takes one call and then closes with a
    /// GOAWAY that names no stream as taken, as a pulicat that stops gracefully answers a call
    /// it had not started. Later connections are served as usual.
    pub fn going_away(&self) -> Channel {
        let (mut incoming, channel) = in_process::pair();
        let fake = self.clone();
        tokio::spawn(async move {
            if let Some(Ok(first)) = incoming.next().await {
                fake.go_away(first).await;
            }
            let server = Server::builder().add_service(KvServer::new(fake));
            let _ = server.serve_with_incoming(incoming).await;
        });
        channel
    }

    /// Speaks just enough HTTP/2 on `conn` to read one call, notes it if it is a submit, then
    /// sends a GOAWAY with no error and last stream 0, and waits for the client to close.
    async fn go_away(&self, mut conn: in_process::Conn) {
        let (mut preface, mut body) = ([0_u8; 24], Vec::new());
        let read = async {
            conn.write_all(&frame(4, 0, &[])).await?;
            conn.read_exact(&mut preface).await?;
            loop {
                let mut head = [0_u8; 9];
                conn.read_exact(&mut head).await?;
                let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
                let mut payload = vec![0; length as usize];
                conn.read_exact(&mut payload).await?;
                let (kind, end) = (head[3], head[4] & 1 == 1);
                if kind == 4 && !end {
                    conn.write_all(&frame(4, 1, &[])).await?;
                }
                if kind == 0 {
                    body.extend(payload);
                    if end {
                        return conn.write_all(&frame(7, 0, &[0; 8])).await;
                    }
                }
            }
        };
        if read.await.is_err() {
            return;
        }
        if let Some(submit) = body.get(5..).and_then(|m| SubmitRequest::decode(m).ok()) {
            let mut inner = self.lock();
            inner.txn_ids.push(submit.txn_id);
            inner.submits.push(submit.ops);
        }
        let _ = conn.read_to_end(&mut Vec::new()).await;
    }

    async fn step(&self) -> Result<Option<Step>, Status> {
        let (step, cut_off) = {
            let mut inner = self.lock();
            (inner.script.pop_front(), inner.cut_off)
        };
        if cut_off {
            std::future::pending::<()>().await;
        }
        match step {
            Some(Step::Fail(code)) => Err(Status::new(code, "scripted")),
            Some(Step::Hang) => std::future::pending().await,
            other => Ok(other),
        }
    }

    async fn late(&self) {
        let lag = self.lock().lag;
        sleep(lag).await;
    }

    /// The outcome of a submit, applying it unless its transaction id was applied before, and
    /// the lag of its answer.
    fn apply(&self, request: SubmitRequest) -> (submit_response::Outcome, Duration) {
        let mut inner = self.lock();
        let outcome = match (inner.abort.take(), inner.outcomes.get(&request.txn_id)) {
            (_, Some(done)) => done.clone(),
            (Some((failed_op, reason)), None) => aborted(failed_op as usize, reason),
            (None, None) => {
                let outcome = inner.submit(&request.ops);
                inner.outcomes.insert(request.txn_id, outcome.clone());
                outcome
            }
        };
        inner.cut_off |= std::mem::take(&mut inner.cut_off_after_submit);
        (outcome, inner.lag)
    }

    fn state(&self, key: &[u8], asked: Option<&ReadConsistency>) -> KeyState {
        let inner = self.lock();
        let found = inner.seen(asked).get(key).map(|(version, value)| Found {
            version: Some(*version),
            value: value.clone(),
        });
        KeyState { found }
    }
}

#[tonic::async_trait]
impl KvService for Fake {
    async fn submit(
        &self,
        request: Request<SubmitRequest>,
    ) -> Result<Response<SubmitResponse>, Status> {
        let request = request.into_inner();
        let txn_id = request.txn_id.clone();
        {
            let mut inner = self.lock();
            inner.txn_ids.push(request.txn_id.clone());
            inner.submits.push(request.ops.clone());
        }
        let step = self.step().await?;
        if !(1..=100).contains(&request.ops.len()) {
            return Err(Status::invalid_argument("a submit holds 1 to 100 ops"));
        }
        if request.ops.iter().any(too_long) {
            return Err(Status::invalid_argument("a key or value is too long"));
        }
        if named_twice(&request.ops) {
            return Err(Status::invalid_argument("a submit names a key once"));
        }
        let faulty = self.lock().faulty.clone();
        let faulty =
            faulty.filter(|(key, _)| request.ops.iter().any(|op| written(op) == Some(key)));
        let fault = faulty.map(|(_, fault)| fault);
        match fault {
            Some(Fault::Lost) => return Err(Status::unavailable("the submit was lost")),
            Some(Fault::Refused) => return Err(Status::invalid_argument("refused")),
            Some(Fault::Unanswered) | None => {}
        }
        let wait = self.lock().commit_wait;
        let (outcome, lag) = if wait.is_zero() {
            self.apply(request)
        } else {
            // As in pulicat, a submit that arrived is carried out even if its caller has gone.
            let fake = self.clone();
            let applied = tokio::spawn(async move {
                sleep(wait).await;
                fake.apply(request)
            });
            applied.await.unwrap()
        };
        sleep(lag).await;
        match step {
            Some(Step::Lose) => return Err(Status::unavailable("the answer was lost")),
            Some(Step::Forget) => {
                self.lock().outcomes.remove(&txn_id);
                return Err(Status::unavailable("the answer was lost"));
            }
            Some(Step::Stall) => std::future::pending::<()>().await,
            _ => {}
        }
        if fault == Some(Fault::Unanswered) {
            return Err(Status::unavailable("the answer was lost"));
        }
        Ok(Response::new(SubmitResponse {
            outcome: Some(outcome),
        }))
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        self.step().await?;
        let request = request.into_inner();
        let state = self.state(&request.key, request.consistency.as_ref());
        self.late().await;
        Ok(Response::new(GetResponse {
            at: 0,
            state: Some(state),
        }))
    }

    async fn transact_get(
        &self,
        request: Request<TransactGetRequest>,
    ) -> Result<Response<TransactGetResponse>, Status> {
        self.step().await?;
        let request = request.into_inner();
        let (keys, asked) = (request.keys, request.consistency.as_ref());
        self.lock().transact_reads.push(keys.clone());
        if !(1..=100).contains(&keys.len()) {
            return Err(Status::invalid_argument(
                "a transact get reads 1 to 100 keys",
            ));
        }
        let states = keys.iter().map(|key| self.state(key, asked)).collect();
        self.late().await;
        Ok(Response::new(TransactGetResponse { at: 0, states }))
    }

    async fn scan(&self, request: Request<ScanRequest>) -> Result<Response<ScanResponse>, Status> {
        self.step().await?;
        let request = request.into_inner();
        let (items, cursor) = {
            let mut inner = self.lock();
            inner.scans += 1;
            inner.scanned.push(request.prefix.clone());
            let after = match request.start {
                Some(scan_request::Start::After(key) | scan_request::Start::From(key)) => Some(key),
                None => None,
            };
            let mut rest = inner
                .seen(request.consistency.as_ref())
                .iter()
                .filter(|(key, _)| {
                    key.starts_with(&request.prefix) && after.as_ref().is_none_or(|a| *key > a)
                })
                .map(|(key, (version, value))| ScanItem {
                    key: key.clone(),
                    version: Some(*version),
                    value: value.clone(),
                })
                .peekable();
            let (mut items, mut bytes) = (Vec::<ScanItem>::new(), 0);
            while let Some(item) = rest.peek() {
                bytes += item.key.len() + item.value.len();
                let full = items.len() == request.limit as usize;
                if full || (!items.is_empty() && bytes > SCAN_BYTES) {
                    break;
                }
                items.extend(rest.next());
            }
            let cursor = rest.peek().and(items.last()).map(|item| item.key.clone());
            (items, cursor)
        };
        self.late().await;
        Ok(Response::new(ScanResponse {
            at: 0,
            items,
            cursor,
        }))
    }
}

/// An HTTP/2 frame of `kind` with `flags` on the connection's stream 0.
fn frame(kind: u8, flags: u8, payload: &[u8]) -> Vec<u8> {
    let length = u32::try_from(payload.len()).unwrap().to_be_bytes();
    let mut frame = vec![length[1], length[2], length[3], kind, flags, 0, 0, 0, 0];
    frame.extend_from_slice(payload);
    frame
}

/// Random bytes that differ at every call of every source in the process, so that two clients
/// never send the same transaction id.
pub fn counting() -> RandomBytes {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    RandomBytes::from_fn(|bytes| {
        let next = NEXT.fetch_add(1, Ordering::SeqCst).to_le_bytes();
        for (byte, from) in bytes.iter_mut().zip(next.iter().cycle()) {
            *byte = *from;
        }
    })
}

/// A `Kv` on a new fake, whose random bytes are `fill`ed by `random`.
pub fn start_with(retry_for: Duration, random: RandomBytes) -> (Fake, Kv) {
    let fake = Fake::default();
    let kv = fake.kv(retry_for, random);
    (fake, kv)
}

/// A `Kv` whose random bytes differ at every call.
pub fn start(retry_for: Duration) -> (Fake, Kv) {
    start_with(retry_for, counting())
}

#[derive(Debug, Default)]
struct BucketState {
    down: bool,
    unreadable: bool,
    broken: BTreeSet<String>,
    read_wait: Duration,
    reads: Vec<(String, std::ops::Range<u64>)>,
    waits: VecDeque<Duration>,
    undeletable: BTreeSet<String>,
    delete_wait: Duration,
    deletes: Vec<(String, Instant)>,
    attempts: Vec<String>,
    /// The ids of the uploads neither completed nor aborted.
    uploads: BTreeSet<MultipartId>,
    /// How many parts were sent, answered or not.
    parts_put: usize,
    under_way: usize,
    most_under_way: usize,
}

/// An in-memory bucket. A put or a delete can be made to take time or to fail, and a read to fail;
/// every put attempt, every range read and every delete is recorded. Nothing may list or copy in it,
/// or delete more than one object in a call.
#[derive(Clone, Debug, Default)]
pub struct Bucket {
    objects: Arc<InMemory>,
    state: Arc<Mutex<BucketState>>,
}

/// Counts a put as under way until it is dropped, answered or not.
struct UnderWay(Arc<Mutex<BucketState>>);

impl Drop for UnderWay {
    fn drop(&mut self) {
        self.0.lock().unwrap().under_way -= 1;
    }
}

impl Bucket {
    pub fn store(&self) -> Arc<dyn ObjectStore> {
        Arc::new(self.clone())
    }

    /// The bucket as the client of its multipart uploads.
    pub fn parts(&self) -> Arc<dyn MultipartStore> {
        Arc::new(self.clone())
    }

    /// How many uploads are neither completed nor aborted.
    #[allow(dead_code, reason = "the server's tests call it")]
    pub fn open_uploads(&self) -> usize {
        self.state.lock().unwrap().uploads.len()
    }

    /// How many parts were sent.
    #[allow(dead_code, reason = "the server's tests call it")]
    pub fn parts_put(&self) -> usize {
        self.state.lock().unwrap().parts_put
    }

    /// Fails as S3 does for an upload it does not have, and forgets it when `ends`.
    fn upload(&self, path: &Path, id: &MultipartId, ends: bool) -> object_store::Result<()> {
        let mut state = self.state.lock().unwrap();
        let known = if ends {
            state.uploads.remove(id)
        } else {
            state.uploads.contains(id)
        };
        known
            .then_some(())
            .ok_or_else(|| object_store::Error::NotFound {
                path: path.to_string(),
                source: "no such upload".into(),
            })
    }

    /// While `down` is set, every put fails when it is served.
    pub fn down(&self, down: bool) {
        self.state.lock().unwrap().down = down;
    }

    /// While `unreadable` is set, every read fails.
    pub fn unreadable(&self, unreadable: bool) {
        self.state.lock().unwrap().unreadable = unreadable;
    }

    /// While `broken` is set, every read of the object `name` fails, a second after it starts.
    pub fn unreadable_object(&self, name: &str, broken: bool) {
        let mut state = self.state.lock().unwrap();
        if broken {
            state.broken.insert(name.to_owned());
        } else {
            state.broken.remove(name);
        }
    }

    /// Every read from now on is served `wait` after it started.
    pub fn slow_reads(&self, wait: Duration) {
        self.state.lock().unwrap().read_wait = wait;
    }

    /// The name and byte range of every read, in order.
    pub fn reads(&self) -> Vec<(String, std::ops::Range<u64>)> {
        self.state.lock().unwrap().reads.clone()
    }

    /// The next puts are served after these waits, one each.
    pub fn slow_puts(&self, waits: impl IntoIterator<Item = Duration>) {
        self.state.lock().unwrap().waits.extend(waits);
    }

    /// While `refused` is set, every delete of the object `name` fails, and every abort of an
    /// upload of it.
    pub fn undeletable(&self, name: &str, refused: bool) {
        let mut state = self.state.lock().unwrap();
        if refused {
            state.undeletable.insert(name.to_owned());
        } else {
            state.undeletable.remove(name);
        }
    }

    /// Every delete from now on is done and answered `wait` after it was sent.
    pub fn slow_deletes(&self, wait: Duration) {
        self.state.lock().unwrap().delete_wait = wait;
    }

    /// The name of every delete sent, in order, and when it was sent.
    pub fn deletes(&self) -> Vec<(String, Instant)> {
        self.state.lock().unwrap().deletes.clone()
    }

    #[expect(clippy::disallowed_methods, reason = "this is the bucket itself")]
    async fn delete(&self, name: &Path) -> object_store::Result<()> {
        let wait = {
            let mut state = self.state.lock().unwrap();
            state.deletes.push((name.to_string(), Instant::now()));
            state.delete_wait
        };
        sleep(wait).await;
        if self
            .state
            .lock()
            .unwrap()
            .undeletable
            .contains(name.as_ref())
        {
            return Err(object_store::Error::Generic {
                store: "Bucket",
                source: "the object cannot be deleted".into(),
            });
        }
        if self.object(name.as_ref()).await.is_none() {
            return Err(object_store::Error::NotFound {
                path: name.to_string(),
                source: "no such object".into(),
            });
        }
        object_store::ObjectStoreExt::delete(&*self.objects, name).await
    }

    /// The name of every put attempt, in order.
    pub fn attempts(&self) -> Vec<String> {
        self.state.lock().unwrap().attempts.clone()
    }

    /// The most puts that were in progress at once.
    pub fn most_under_way(&self) -> usize {
        self.state.lock().unwrap().most_under_way
    }

    /// The object at `name`, if it was put.
    pub async fn object(&self, name: &str) -> Option<Bytes> {
        let path = Path::from(name);
        let got = self.objects.get_opts(&path, GetOptions::default()).await;
        Some(got.ok()?.bytes().await.unwrap())
    }
}

impl fmt::Display for Bucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Bucket")
    }
}

/// Parts may be of any size here; a part waits as a put does.
#[async_trait::async_trait]
impl MultipartStore for Bucket {
    async fn create_multipart(&self, path: &Path) -> object_store::Result<MultipartId> {
        let id = self.objects.create_multipart(path).await?;
        self.state.lock().unwrap().uploads.insert(id.clone());
        Ok(id)
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> object_store::Result<PartId> {
        let wait = {
            let mut state = self.state.lock().unwrap();
            state.parts_put += 1;
            state.waits.pop_front()
        };
        sleep(wait.unwrap_or_default()).await;
        self.upload(path, id, false)?;
        self.objects.put_part(path, id, part_idx, data).await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> object_store::Result<PutResult> {
        self.upload(path, id, true)?;
        self.objects.complete_multipart(path, id, parts).await
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> object_store::Result<()> {
        if self
            .state
            .lock()
            .unwrap()
            .undeletable
            .contains(path.as_ref())
        {
            return Err(object_store::Error::Generic {
                store: "Bucket",
                source: "the upload cannot be aborted".into(),
            });
        }
        self.upload(path, id, true)?;
        self.objects.abort_multipart(path, id).await
    }
}

fn refused<T>(what: &str) -> T {
    panic!("the files of a broker are never {what}")
}

#[async_trait::async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let wait = {
            let mut state = self.state.lock().unwrap();
            state.attempts.push(location.to_string());
            state.under_way += 1;
            state.most_under_way = state.most_under_way.max(state.under_way);
            state.waits.pop_front().unwrap_or_default()
        };
        let _under_way = UnderWay(Arc::clone(&self.state));
        sleep(wait).await;
        if self.state.lock().unwrap().down {
            return Err(object_store::Error::Generic {
                store: "Bucket",
                source: "the bucket is down".into(),
            });
        }
        self.objects.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        refused("written in parts")
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let (unreadable, broken, wait) = {
            let mut state = self.state.lock().unwrap();
            let range = match &options.range {
                Some(object_store::GetRange::Bounded(range)) => range.clone(),
                _ => 0..u64::MAX,
            };
            state.reads.push((location.to_string(), range));
            let broken = state.broken.contains(location.as_ref());
            (state.unreadable, broken, state.read_wait)
        };
        sleep(wait).await;
        if broken {
            sleep(Duration::from_secs(1)).await;
        }
        if unreadable || broken {
            return Err(object_store::Error::Generic {
                store: "Bucket",
                source: "the bucket cannot be read".into(),
            });
        }
        self.objects.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        mut names: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let bucket = self.clone();
        let deleted = async move {
            let name = names.next().await.expect("the name of an object")?;
            assert!(names.next().await.is_none(), "one object in a call");
            bucket.delete(&name).await?;
            Ok(name)
        };
        Box::pin(futures::stream::once(deleted))
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        refused("listed")
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        refused("listed")
    }

    async fn copy_opts(
        &self,
        _: &Path,
        _: &Path,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        refused("copied")
    }
}
