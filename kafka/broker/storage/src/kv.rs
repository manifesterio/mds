//! The `Kv` service of one pulicat table, as the broker uses it: reads at a chosen freshness,
//! pages of a scan joined, and a submit that survives an unknown outcome.
use pulicat_proto::v1::abort_reason::Reason;
use pulicat_proto::v1::condition::Kind;
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_proto::v1::read_consistency::Level;
use pulicat_proto::v1::scan_request::Start;
use pulicat_proto::v1::{self as pb, Op, Version, op, submit_response};
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::{Instant, sleep, timeout};
use tonic::transport::Channel;
use tonic::{Code, Response, Status};

/// How long one call may take before it counts as unanswered.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);

/// The pause before a call is sent again. A busy pulicat refuses at once, so while it stays busy
/// this pause alone spaces the tries.
const RETRY_PAUSE: Duration = Duration::from_millis(200);

/// The most keys one scan page holds.
const SCAN_PAGE: u32 = 1000;

/// Where random bytes come from: the operating system in production, a seeded source in a
/// simulation.
#[derive(Clone)]
pub struct RandomBytes(Arc<FillBytes>);

type FillBytes = dyn Fn(&mut [u8]) + Send + Sync;

impl RandomBytes {
    pub fn from_fn(fill: impl Fn(&mut [u8]) + Send + Sync + 'static) -> Self {
        Self(Arc::new(fill))
    }

    /// Fills `bytes` with random bytes.
    pub fn fill(&self, bytes: &mut [u8]) {
        (self.0)(bytes);
    }
}

impl fmt::Debug for RandomBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RandomBytes")
    }
}

/// The wall clock, in milliseconds since the Unix epoch.
#[derive(Clone)]
pub struct WallClock(Arc<dyn Fn() -> u64 + Send + Sync>);

impl WallClock {
    pub fn from_fn(now: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
        Self(Arc::new(now))
    }

    pub fn now_ms(&self) -> u64 {
        (self.0)()
    }
}

impl fmt::Debug for WallClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WallClock")
    }
}

/// How fresh a read must be.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Consistency {
    /// Includes every write that finished before the read started.
    Linearizable,
    /// The replica's state as it is; it may be behind.
    Stale,
}

/// What a write requires of its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cond {
    Unconditional,
    Absent,
    Exists,
    /// The key still has exactly this version.
    Version(Version),
}

/// A key as read.
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub key: Vec<u8>,
    pub version: Version,
    pub value: Vec<u8>,
}

/// Why a condition of a submit failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AbortKind {
    KeyExists,
    KeyMissing,
    VersionMismatch,
    /// A counter held something that is not 20 digits, or would overflow.
    Counter,
}

/// How a submit ended when the store answered.
#[derive(Clone, Debug, PartialEq)]
pub enum Submitted {
    /// Applied. `version` is the new version of every key the transaction wrote; a later write
    /// to one of them is checked against it. `counters` are the new counters of its Appends, in
    /// op order: for each, its own, then those of its `also`.
    Committed {
        version: Version,
        counters: Vec<u64>,
    },
    /// Nothing was written, by this submit or by any earlier attempt of it: an abort that
    /// answers a resend after an attempt that may have been applied is
    /// [`StoreError::OutcomeUnknown`] instead. `failed_op` is the index of the first op whose
    /// condition failed.
    Aborted { failed_op: usize, kind: AbortKind },
}

/// What `submit_until_answered` learned.
#[derive(Clone, Debug, PartialEq)]
pub struct Answered {
    pub outcome: Submitted,
    /// An earlier send of this transaction may have been applied before the one that was answered.
    pub resent: bool,
}

/// Why a store call did not give an answer.
#[derive(Debug)]
pub enum StoreError {
    /// The store could not be reached or could not take the call. A read or an aborted attempt
    /// changed nothing.
    Unavailable(String),
    /// A submit may or may not have been applied: it was sent until its deadline and never
    /// answered, or a resend was answered with an abort after an earlier attempt that may have
    /// been applied. Pulicat remembers the outcome of a transaction only for a while, so such an
    /// abort may be its own earlier attempt having changed the keys. The caller concludes nothing
    /// from it: it reads the keys again to find out.
    OutcomeUnknown,
    /// A stored value cannot be read as what its key says it holds.
    Corrupt { key: String, problem: String },
    /// The store refused the request, which retrying cannot fix.
    Rejected(Status),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(why) => write!(f, "the store is unavailable: {why}"),
            Self::OutcomeUnknown => f.write_str("the outcome of a write is unknown"),
            Self::Corrupt { key, problem } => write!(f, "the value at {key} is corrupt: {problem}"),
            Self::Rejected(status) => write!(f, "the store refused the request: {status}"),
        }
    }
}

impl std::error::Error for StoreError {}

/// A client of one pulicat table. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Kv {
    client: KvClient<Channel>,
    random: RandomBytes,
    clock: WallClock,
    retry_for: Duration,
    /// The slots a call waits for, when this client shares them.
    slots: Option<Arc<Semaphore>>,
}

impl Kv {
    /// `retry_for` is how long a submit with an unknown outcome is sent again before giving up.
    pub fn new(
        client: KvClient<Channel>,
        random: RandomBytes,
        clock: WallClock,
        retry_for: Duration,
    ) -> Self {
        Self {
            client,
            random,
            clock,
            retry_for,
            slots: None,
        }
    }

    pub fn now_ms(&self) -> u64 {
        self.clock.now_ms()
    }

    /// Fills `bytes` from the random source.
    pub fn random(&self, bytes: &mut [u8]) {
        self.random.fill(bytes);
    }

    /// Sends the call `attempt` makes until it is answered, or until `give_up_after` has passed when
    /// the answer is one [`is_retriable`] accepts. A call that is not answered within
    /// `ATTEMPT_TIMEOUT` counts as `DEADLINE_EXCEEDED`. With the answer comes whether an earlier
    /// attempt may have been carried out: one that ended other than `RESOURCE_EXHAUSTED`, which
    /// pulicat answers only to a call it did not start. A client that shares slots first waits
    /// for one, and holds it until this returns.
    async fn retrying<T, F: Future<Output = Result<Response<T>, Status>>>(
        &self,
        give_up_after: Duration,
        attempt: impl Fn(KvClient<Channel>) -> F,
    ) -> Result<(T, bool), Status> {
        let _slot = match &self.slots {
            Some(slots) => slots.acquire().await.ok(),
            None => None,
        };
        let started = Instant::now();
        let mut maybe_applied = false;
        loop {
            let answer = timeout(ATTEMPT_TIMEOUT, attempt(self.client.clone())).await;
            let status = match answer {
                Ok(Ok(response)) => return Ok((response.into_inner(), maybe_applied)),
                Ok(Err(status)) => status,
                Err(_) => Status::deadline_exceeded("no answer in time"),
            };
            if !is_retriable(&status) || started.elapsed() >= give_up_after {
                return Err(status);
            }
            maybe_applied |= status.code() != Code::ResourceExhausted;
            sleep(RETRY_PAUSE).await;
        }
    }

    /// A read that ends as `Unavailable` when the store does not answer.
    async fn read<T, F: Future<Output = Result<Response<T>, Status>>>(
        &self,
        attempt: impl Fn(KvClient<Channel>) -> F,
    ) -> Result<T, StoreError> {
        let answer = self
            .retrying(self.retry_for, attempt)
            .await
            .map(|(answer, _)| answer);
        answer.map_err(|status| {
            if is_retriable(&status) {
                StoreError::Unavailable(status.message().to_owned())
            } else {
                StoreError::Rejected(status)
            }
        })
    }

    /// Reads one key. `None` when it is absent.
    pub async fn get(
        &self,
        key: &[u8],
        consistency: Consistency,
    ) -> Result<Option<Entry>, StoreError> {
        let request = pb::GetRequest {
            key: key.to_vec(),
            consistency: Some(consistency.into()),
        };
        let response = self
            .read(|mut client| {
                let request = request.clone();
                async move { client.get(request).await }
            })
            .await?;
        entry(key, response.state)
    }

    /// Reads up to 100 keys at one log position, in the order asked.
    pub async fn transact_get(
        &self,
        keys: &[Vec<u8>],
        consistency: Consistency,
    ) -> Result<Vec<Option<Entry>>, StoreError> {
        let request = pb::TransactGetRequest {
            keys: keys.to_vec(),
            consistency: Some(consistency.into()),
        };
        let response = self
            .read(|mut client| {
                let request = request.clone();
                async move { client.transact_get(request).await }
            })
            .await?;
        if response.states.len() != keys.len() {
            return Err(corrupt(
                b"",
                "the answer has another number of keys than asked",
            ));
        }
        keys.iter()
            .zip(response.states)
            .map(|(key, state)| entry(key, Some(state)))
            .collect()
    }

    /// A client whose calls wait here once `most` of them are in progress, so that they leave room
    /// on the connection for commits and heartbeats. Its clones share the `most` slots; calls
    /// through `self` do not wait for them. A call holds its slot until it is answered or given
    /// up, resends included.
    #[must_use]
    pub fn sharing(&self, most: usize) -> Self {
        Self {
            slots: Some(Arc::new(Semaphore::new(most))),
            ..self.clone()
        }
    }

    /// The keys under `prefix` after `after`, in key order, read in pages as
    /// [`Kv::scan_all`] reads them.
    pub async fn scan_after(
        &self,
        prefix: &[u8],
        after: Vec<u8>,
        consistency: Consistency,
    ) -> Result<Vec<Entry>, StoreError> {
        self.scan(prefix, Some(after), None, consistency).await
    }

    /// The first key under `prefix` after `after`, if there is one.
    pub async fn first_after(
        &self,
        prefix: &[u8],
        after: Vec<u8>,
        consistency: Consistency,
    ) -> Result<Option<Entry>, StoreError> {
        let first = self.scan(prefix, Some(after), Some(1), consistency).await?;
        Ok(first.into_iter().next())
    }

    /// The first keys under `prefix`, in key order, at most `most` of them.
    pub async fn first(
        &self,
        prefix: &[u8],
        most: u32,
        consistency: Consistency,
    ) -> Result<Vec<Entry>, StoreError> {
        self.scan(prefix, None, Some(most), consistency).await
    }

    /// Every key under `prefix`, in key order, read in pages. Each page is read at one position;
    /// the pages together are not one snapshot.
    pub async fn scan_all(
        &self,
        prefix: &[u8],
        consistency: Consistency,
    ) -> Result<Vec<Entry>, StoreError> {
        self.scan(prefix, None, None, consistency).await
    }

    /// With a `limit`, only the first page of that many keys; without, every page.
    async fn scan(
        &self,
        prefix: &[u8],
        mut after: Option<Vec<u8>>,
        limit: Option<u32>,
        consistency: Consistency,
    ) -> Result<Vec<Entry>, StoreError> {
        let mut entries = Vec::new();
        loop {
            let request = pb::ScanRequest {
                prefix: prefix.to_vec(),
                start: after.take().map(Start::After),
                limit: limit.map_or(SCAN_PAGE, |most| most.min(SCAN_PAGE)),
                consistency: Some(consistency.into()),
            };
            let page = self
                .read(|mut client| {
                    let request = request.clone();
                    async move { client.scan(request).await }
                })
                .await?;
            for item in page.items {
                let version = item
                    .version
                    .ok_or_else(|| corrupt(&item.key, "no version"))?;
                entries.push(Entry {
                    key: item.key,
                    version,
                    value: item.value,
                });
            }
            match page.cursor {
                Some(cursor) if limit.is_none() => after = Some(cursor),
                _ => return Ok(entries),
            }
        }
    }

    /// Sends one transaction again and again under one transaction id until pulicat answers it, for a
    /// caller that must not go on without the outcome. An abort is returned as it is, also after a
    /// resend. Only a corrupt answer or a refused request is an error.
    pub async fn submit_until_answered(&self, ops: Vec<Op>) -> Result<Answered, StoreError> {
        let (outcome, resent) = self.send(ops, Duration::MAX).await?;
        Ok(Answered { outcome, resent })
    }

    /// Applies `ops` atomically with a fresh 16-byte transaction id. When the outcome is unknown
    /// (the status is one [`is_retriable`] accepts) the same request is sent again with the same
    /// transaction id until the retry deadline, so the transaction is applied at most once.
    ///
    /// Pulicat answers a resend with the outcome of the first attempt only while it remembers the
    /// transaction; later it judges the resend afresh, and the first attempt's own writes can make
    /// it abort. So an abort that answers a resend after an attempt that may have been applied is
    /// `OutcomeUnknown`. A commit is a commit however late it answers.
    pub async fn submit(&self, ops: Vec<Op>) -> Result<Submitted, StoreError> {
        match self.send(ops, self.retry_for).await? {
            (Submitted::Aborted { .. }, true) => Err(StoreError::OutcomeUnknown),
            (outcome, _) => Ok(outcome),
        }
    }

    /// Sends `ops` under a fresh transaction id for up to `give_up_after`, and says whether an
    /// earlier send may have been applied before the one that was answered.
    async fn send(
        &self,
        ops: Vec<Op>,
        give_up_after: Duration,
    ) -> Result<(Submitted, bool), StoreError> {
        let mut txn_id = [0_u8; 16];
        self.random(&mut txn_id);
        let request = pb::SubmitRequest {
            txn_id: txn_id.to_vec(),
            ops,
        };
        let (response, maybe_applied) = self
            .retrying(give_up_after, |mut client| {
                let request = request.clone();
                async move { client.submit(request).await }
            })
            .await
            .map_err(|status| {
                if is_retriable(&status) {
                    StoreError::OutcomeUnknown
                } else {
                    StoreError::Rejected(status)
                }
            })?;
        let outcome = match response.outcome {
            Some(submit_response::Outcome::Committed(done)) => {
                let version = done
                    .version
                    .ok_or_else(|| corrupt(b"", "a commit without a version"))?;
                Submitted::Committed {
                    version,
                    counters: done.counters,
                }
            }
            Some(submit_response::Outcome::Aborted(aborted)) => {
                let kind = match aborted.reason.and_then(|r| r.reason) {
                    Some(Reason::KeyExists(_)) => AbortKind::KeyExists,
                    Some(Reason::KeyMissing(_)) => AbortKind::KeyMissing,
                    Some(Reason::VersionMismatch(_)) => AbortKind::VersionMismatch,
                    Some(Reason::NotACounter(_) | Reason::CounterOverflow(_)) => AbortKind::Counter,
                    None => return Err(corrupt(b"", "an abort without a reason")),
                };
                Submitted::Aborted {
                    failed_op: aborted.failed_op as usize,
                    kind,
                }
            }
            None => return Err(corrupt(b"", "an answer without an outcome")),
        };
        Ok((outcome, maybe_applied))
    }
}

/// Whether a call may be sent again: pulicat could not take it (`UNAVAILABLE`), had too many
/// requests in progress to start it (`RESOURCE_EXHAUSTED`: nothing was applied, so a submit is
/// sent again under the same transaction id), it was not answered in time (`DEADLINE_EXCEEDED`),
/// or its connection broke under it. tonic reports a broken connection as `UNKNOWN`, as
/// `CANCELLED` when the connection went before the request was sent, and as `INTERNAL` when
/// HTTP/2 ended the call, as the GOAWAY of a pulicat that stops gracefully does. That
/// `INTERNAL` keeps the transport error as its source; one that pulicat answered has none, and
/// pulicat never answers `UNKNOWN` or `CANCELLED`.
fn is_retriable(status: &Status) -> bool {
    use Code::{Cancelled, DeadlineExceeded, Internal, ResourceExhausted, Unavailable, Unknown};
    let code = status.code();
    let cut_off = code == Internal && std::error::Error::source(status).is_some();
    cut_off
        || matches!(
            code,
            Unavailable | ResourceExhausted | DeadlineExceeded | Unknown | Cancelled
        )
}

/// A value at `key` that cannot be read as what the key says it holds.
pub(crate) fn corrupt(key: &[u8], problem: impl fmt::Display) -> StoreError {
    StoreError::Corrupt {
        key: String::from_utf8_lossy(key).into_owned(),
        problem: problem.to_string(),
    }
}

fn entry(key: &[u8], state: Option<pb::KeyState>) -> Result<Option<Entry>, StoreError> {
    let Some(found) = state.and_then(|s| s.found) else {
        return Ok(None);
    };
    let version = found.version.ok_or_else(|| corrupt(key, "no version"))?;
    Ok(Some(Entry {
        key: key.to_vec(),
        version,
        value: found.value,
    }))
}

impl From<Consistency> for pb::ReadConsistency {
    fn from(consistency: Consistency) -> Self {
        let level = match consistency {
            Consistency::Linearizable => Level::Linearizable(pb::Linearizable {}),
            Consistency::Stale => Level::Stale(pb::Stale {}),
        };
        Self { level: Some(level) }
    }
}

fn condition(cond: Cond) -> Option<pb::Condition> {
    let kind = match cond {
        Cond::Unconditional => return None,
        Cond::Absent => Kind::NotExists(pb::NotExists {}),
        Cond::Exists => Kind::Exists(pb::Exists {}),
        Cond::Version(version) => Kind::VersionEq(version),
    };
    Some(pb::Condition { kind: Some(kind) })
}

/// A put of `value` at `key`, if `cond` holds.
pub fn put(key: Vec<u8>, value: Vec<u8>, cond: Cond) -> Op {
    Op {
        op: Some(op::Op::Put(pb::Put {
            key,
            value,
            cond: condition(cond),
        })),
    }
}

/// A delete of `key`, if `cond` holds.
pub fn delete(key: Vec<u8>, cond: Cond) -> Op {
    Op {
        op: Some(op::Op::Delete(pb::Delete {
            key,
            cond: condition(cond),
        })),
    }
}

/// Aborts the submit unless `cond` holds for `key`; writes nothing.
pub fn check(key: Vec<u8>, cond: Cond) -> Op {
    Op {
        op: Some(op::Op::Check(pb::Check {
            key,
            cond: condition(cond),
        })),
    }
}

/// Adds 1 to the counter at `key` and puts `value` under the new count. In the same step adds to
/// each counter of `also`, and puts each value of `put_if` if its condition holds.
pub fn append(
    key: Vec<u8>,
    value: Vec<u8>,
    also: Vec<(Vec<u8>, u64)>,
    put_if: Vec<(Vec<u8>, Vec<u8>, Cond)>,
) -> Op {
    let also = also.into_iter().map(|(key, n)| pb::AlsoCounter { key, n });
    let put_if = put_if.into_iter().map(|(key, value, cond)| pb::PutIf {
        key,
        cond: condition(cond),
        value,
    });
    Op {
        op: Some(op::Op::Append(pb::Append {
            key,
            value,
            n: 1,
            also: also.collect(),
            put_if: put_if.collect(),
        })),
    }
}
