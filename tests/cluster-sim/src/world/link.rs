//! A broker process's calls to the replicas of one pulicat table, as the simulation disturbs
//! them: forwarded to one replica, moved to the next when that one fails, and delayed, refused or
//! lost when the plan makes the link lossy. Both the proxy of the `cluster` table and that of the
//! `groups` table send their calls through one.
use super::record::{Ending, Recorder, Table};
use crate::rng::Rng;
use mds_kafka_broker_core::ids::NodeId;
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_proto::v1::{self as pb, read_consistency};
use pulicat_server_sim::harness::CLIENT_PORT;
use pulicat_server_sim::net::{Closing, tracked_channel};
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tonic::transport::Channel;
use tonic::{Code, Response, Status};

/// How long the proxy waits for a replica before it gives up on it.
pub const FORWARD_TIMEOUT: Duration = Duration::from_secs(2);

pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The faults the plan puts on one broker host's link to the replicas of a table, beyond the
/// simulated network. The group proxy uses only the first two.
#[derive(Debug, Default)]
pub struct Faults {
    /// Delay some messages and lose some.
    pub lossy: AtomicBool,
    /// Hold every Submit before it is sent on.
    pub slow_commits: AtomicBool,
    /// Keep the answer of the next registration, then end the broker this way.
    pub armed: Mutex<Option<Ending>>,
    /// Keep the answer of the next file commit that is applied, then crash the broker.
    pub crash_after_commit: AtomicBool,
    /// Lose every heartbeat, and send file commits late.
    pub lose_heartbeats: AtomicBool,
    /// Crash the broker instead of sending the next Submit that takes files off a queue.
    pub crash_after_delete: AtomicBool,
    /// Replace the broker as its jobs send their next Submit.
    pub replace_in_pass: AtomicBool,
}

/// The pulicat replicas that answer some reads of the logs with what they held a while ago.
#[derive(Debug, Default)]
pub struct Lag(Mutex<BTreeSet<usize>>);

impl Lag {
    pub fn set(&self, replica: usize, behind: bool) {
        let mut replicas = lock(&self.0);
        if behind {
            replicas.insert(replica);
        } else {
            replicas.remove(&replica);
        }
    }

    pub fn clear(&self) {
        lock(&self.0).clear();
    }

    pub fn any(&self) -> bool {
        !lock(&self.0).is_empty()
    }

    pub fn behind(&self, replica: usize) -> bool {
        lock(&self.0).contains(&replica)
    }
}

/// The answers to one read, each with when it was given, oldest first.
pub type Answers = std::collections::VecDeque<(u64, Vec<u8>)>;

/// How new the state a read asks for is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    /// The replica's own state, which may be old.
    Stale,
    /// The newest state.
    Newest,
}

pub fn level_of(consistency: Option<&pb::ReadConsistency>) -> Level {
    match consistency.and_then(|c| c.level.as_ref()) {
        Some(read_consistency::Level::Stale(_)) => Level::Stale,
        _ => Level::Newest,
    }
}

/// A fault of the link a call can meet.
#[derive(Clone, Copy, Debug)]
enum Met {
    Delayed,
    Refused,
    LostRequest,
    LostAnswer,
    Broken,
    Failover,
}

impl Table {
    /// The counter that names a fault of this table's links.
    fn counter(self, met: Met) -> &'static str {
        match (self, met) {
            (Self::Cluster, Met::Delayed) => "proxy.delayed",
            (Self::Cluster, Met::Refused) => "proxy.busy_refusals",
            (Self::Cluster, Met::LostRequest) => "proxy.lost_requests",
            (Self::Cluster, Met::LostAnswer) => "proxy.lost_answers",
            (Self::Cluster, Met::Broken) => "proxy.broken_connections",
            (Self::Cluster, Met::Failover) => "proxy.failovers",
            (Self::Groups, Met::Delayed) => "groups.delayed",
            (Self::Groups, Met::Refused) => "groups.busy_refusals",
            (Self::Groups, Met::LostRequest) => "groups.lost_requests",
            (Self::Groups, Met::LostAnswer) => "groups.lost_answers",
            (Self::Groups, Met::Broken) => "groups.broken_connections",
            (Self::Groups, Met::Failover) => "groups.failovers",
        }
    }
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

/// One broker process's connection to the replicas of one table.
#[derive(Debug)]
pub struct Link {
    table: Table,
    node: NodeId,
    recorder: Recorder,
    faults: Arc<Faults>,
    upstream: Mutex<Upstream>,
    rng: Mutex<Rng>,
}

impl Link {
    pub fn new(
        table: Table,
        node: NodeId,
        replicas: Vec<&'static str>,
        seed: u64,
        recorder: Recorder,
        faults: Arc<Faults>,
        closing: Arc<Closing>,
    ) -> Self {
        let mut rng = Rng::new(seed);
        let upstream = Upstream {
            current: usize::try_from(rng.below(replicas.len() as u64)).unwrap_or(0),
            clients: vec![None; replicas.len()],
            replicas,
            closing,
        };
        Self {
            table,
            node,
            recorder,
            faults,
            upstream: Mutex::new(upstream),
            rng: Mutex::new(rng),
        }
    }

    pub fn faults(&self) -> &Faults {
        &self.faults
    }

    pub fn rng(&self) -> MutexGuard<'_, Rng> {
        lock(&self.rng)
    }

    pub fn chance(&self, percent: u64) -> bool {
        self.rng().percent(percent)
    }

    pub fn millis(&self, lo: u64, hi: u64) -> Duration {
        Duration::from_millis(self.rng().range(lo, hi))
    }

    /// The connection to the replica calls go to now, and its index.
    pub fn client(&self) -> (usize, KvClient<Channel>) {
        lock(&self.upstream).client()
    }

    /// The index of the replica calls go to now.
    pub fn current(&self) -> usize {
        lock(&self.upstream).current
    }

    /// Sends `call` to the current replica, and moves on from a replica that fails or does not
    /// answer in time. Faults on the link may delay the message, refuse it before it is sent as a
    /// busy pulicat does (`RESOURCE_EXHAUSTED`, nothing applied), or lose it or its answer (see
    /// `lost`). Each fault the call meets is noted as a link fault of the broker.
    pub async fn forward<T, F, Fut>(&self, call: F) -> Result<T, Status>
    where
        F: FnOnce(KvClient<Channel>) -> Fut,
        Fut: Future<Output = Result<Response<T>, Status>>,
    {
        let lossy = self.faults.lossy.load(Ordering::SeqCst);
        if lossy && self.chance(20) {
            self.fault(self.table.counter(Met::Delayed));
            sleep(self.millis(50, 1_500)).await;
        }
        if lossy && self.chance(5) {
            self.fault(self.table.counter(Met::Refused));
            return Err(Status::resource_exhausted("too many requests in progress"));
        }
        if lossy && self.chance(8) {
            self.fault(self.table.counter(Met::LostRequest));
            return self.lost().await;
        }
        let (at, client) = self.client();
        let answer = match timeout(FORWARD_TIMEOUT, call(client)).await {
            Ok(Ok(answer)) => answer.into_inner(),
            Ok(Err(status)) => return Err(self.failed(at, status)),
            Err(_) => return Err(self.failed(at, Status::unavailable("no answer in time"))),
        };
        if lossy && self.chance(8) {
            self.fault(self.table.counter(Met::LostAnswer));
            return self.lost().await;
        }
        Ok(answer)
    }

    /// Counts a fault of the link and notes it for the broker.
    pub fn fault(&self, name: &'static str) {
        self.recorder.bump(name);
        self.recorder.link_fault(self.table, self.node);
    }

    pub fn failed(&self, at: usize, status: Status) -> Status {
        let refused = matches!(
            status.code(),
            Code::InvalidArgument | Code::FailedPrecondition | Code::OutOfRange
        );
        if refused {
            return status;
        }
        self.recorder.link_fault(self.table, self.node);
        if lock(&self.upstream).failed(at) {
            self.recorder.bump(self.table.counter(Met::Failover));
        }
        Status::unavailable(format!("the replica failed: {}", status.message()))
    }

    /// A lost message: never answered, or answered as a broken connection is, `UNKNOWN`
    /// ("transport error", what tonic reports when the connection closes under a call) or
    /// `UNAVAILABLE`.
    async fn lost<T>(&self) -> Result<T, Status> {
        let how = self.rng().below(3);
        if how == 0 {
            std::future::pending::<()>().await;
        }
        sleep(self.millis(0, 200)).await;
        if how == 1 {
            self.recorder.bump(self.table.counter(Met::Broken));
            return Err(Status::unknown("transport error"));
        }
        Err(Status::unavailable("the connection was reset"))
    }
}
