//! The groups this broker owns: each one's state machine in memory, driven by one task, and the
//! writes it asks for, made to the `groups` table. Every so often their offsets are looked at for
//! those to delete.
mod driver;

use crate::env::Env;
use driver::{Driver, Load, Msg, Reading};
use futures::future::join_all;
use mds_kafka_broker_core::cluster::{Broker, LiveBrokers};
use mds_kafka_broker_core::group::{self, Answer, CommittedOffset, Described, Request, State};
use mds_kafka_broker_core::ids::{MemberId, TopicPartition};
use mds_kafka_broker_storage::catalog::Catalog;
use mds_kafka_broker_storage::groups::GroupTable;
use mds_kafka_protocol::ErrorCode;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior, interval_at, timeout};

/// How long a request waits for its group to load before it is told the group is loading.
const LOAD_WAIT: Duration = Duration::from_secs(5);

/// How many groups a retention pass looks at together, so that a broker that owns many does not
/// load them all at once.
const RETAIN_AT_ONCE: usize = 32;

/// The longest base of a member id: a client id is cut to this many bytes.
const ID_BASE_BYTES: usize = 200;

/// The work of one group's task.
type Job = Pin<Box<dyn Future<Output = ()> + Send>>;

/// How to reach the task of one group.
#[derive(Clone, Debug)]
struct Task {
    /// Tells this task from a later one of the same group.
    id: u64,
    msgs: mpsc::UnboundedSender<Msg>,
    load: watch::Receiver<Load>,
}

type Tasks = Arc<Mutex<BTreeMap<String, Task>>>;

/// What the groups and each group's task both use.
#[derive(Clone, Debug)]
struct Shared {
    table: GroupTable,
    catalog: Catalog,
    this: Broker,
    config: group::Config,
    env: Env,
    tasks: Tasks,
}

impl Shared {
    fn tasks(&self) -> MutexGuard<'_, BTreeMap<String, Task>> {
        self.tasks.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The groups this broker owns and holds in memory, one task for each. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Groups {
    shared: Shared,
    next: Arc<AtomicU64>,
    start: mpsc::UnboundedSender<Job>,
    /// The live brokers as `live_changed` was last given them.
    live: Arc<Mutex<LiveBrokers>>,
}

/// The answer to a request that was handed to a group, which comes when the group has it.
#[derive(Debug)]
pub struct Reply<T = Answer>(Result<oneshot::Receiver<Result<T, ErrorCode>>, ErrorCode>);

impl<T> Reply<T> {
    /// A reply that is the code, for a request that was not handed on.
    pub fn refused(code: ErrorCode) -> Self {
        Self(Err(code))
    }

    /// Waits for the group's answer; NOT_COORDINATOR when the group ended without giving one.
    ///
    /// # Errors
    /// The code for a request the broker could not hand on, or that its group could not load.
    pub async fn wait(self) -> Result<T, ErrorCode> {
        self.0?.await.unwrap_or(Err(ErrorCode::NotCoordinator))
    }
}

/// A request for a group's offsets that its group has seen.
#[derive(Debug)]
pub struct Fetch {
    table: GroupTable,
    reading: Reply<Reading>,
    asked: Option<Vec<TopicPartition>>,
    require_stable: bool,
}

/// What a group says of one partition's offset: it is, it is not, or it cannot be told yet.
pub type Found = (TopicPartition, Result<Option<CommittedOffset>, ErrorCode>);

impl Fetch {
    /// The offset of each partition asked, in order, or of each partition that has one, read now
    /// from pulicat. With `require_stable`, a partition with a commit on its way is an error
    /// whether or not it has an offset.
    ///
    /// # Errors
    /// As for [`Groups::ask`], and COORDINATOR_NOT_AVAILABLE when pulicat cannot be read.
    pub async fn wait(self) -> Result<Vec<Found>, ErrorCode> {
        let reading = self.reading.wait().await?;
        let stored = match reading.hold {
            Some(hold) => self.table.offsets(hold.num, self.asked.as_deref()).await,
            None => Ok(Vec::new()),
        };
        let stored = stored.map_err(|error| {
            tracing::warn!(%error, "could not read the offsets of a group");
            ErrorCode::CoordinatorNotAvailable
        })?;
        let found: BTreeMap<_, _> = stored.into_iter().map(|s| (s.at, s.offset)).collect();
        let committing =
            |at: &TopicPartition| self.require_stable && reading.committing.contains(at);
        let partitions: Vec<TopicPartition> = if let Some(asked) = &self.asked {
            asked.clone()
        } else {
            let mut all: BTreeSet<_> = found.keys().copied().collect();
            all.extend(reading.committing.iter().filter(|at| committing(at)));
            all.into_iter().collect()
        };
        let answer = |at: TopicPartition| {
            let offset = if committing(&at) {
                Err(ErrorCode::UnstableOffsetCommit)
            } else {
                Ok(found.get(&at).cloned())
            };
            (at, offset)
        };
        Ok(partitions.into_iter().map(answer).collect())
    }
}

impl Groups {
    /// The groups, and the work behind them: each group's task. Dropping the future drops every
    /// group.
    pub(crate) fn new(
        table: GroupTable,
        catalog: Catalog,
        this: Broker,
        config: group::Config,
        retention_interval: Duration,
        env: Env,
    ) -> (Self, impl Future<Output = ()> + Send + 'static) {
        let (start, mut starting) = mpsc::unbounded_channel::<Job>();
        let groups = Self {
            shared: Shared {
                table,
                catalog,
                this,
                config,
                env,
                tasks: Tasks::default(),
            },
            next: Arc::new(AtomicU64::new(1)),
            start,
            live: Arc::default(),
        };
        let retaining = groups.clone().retaining(retention_interval);
        let work = async move {
            let mut running = JoinSet::new();
            running.spawn(retaining);
            loop {
                tokio::select! {
                    Some(job) = starting.recv() => {
                        running.spawn(job);
                    }
                    Some(ended) = running.join_next() => {
                        if let Err(error) = ended {
                            tracing::error!(%error, "a group's task ended");
                        }
                    }
                    else => break,
                }
            }
            std::future::pending::<()>().await;
        };
        (groups, work)
    }

    /// Looks at the groups' offsets every `interval`, for ever.
    async fn retaining(self, interval: Duration) {
        let mut ticks = interval_at(Instant::now() + interval, interval);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            self.retain().await;
        }
    }

    /// One retention pass: each group this broker owns that has a record deletes the offsets that
    /// are due, and the groups that were deleted since are cleared from the table.
    async fn retain(&self) {
        let live = self.live();
        let listed = match self.shared.table.list().await {
            Ok(listed) => listed,
            Err(error) => {
                tracing::warn!(%error, "could not list the groups for a retention pass");
                return;
            }
        };
        let owned = |name: &str| !self.not_owner(&live, name);
        let owners: Vec<_> = listed.iter().filter(|group| owned(&group.name)).collect();
        for some in owners.chunks(RETAIN_AT_ONCE) {
            let sent = some
                .iter()
                .map(|group| self.hand_on(&live, &group.name, Msg::Retain));
            let passes = join_all(join_all(sent).await.into_iter().flatten()).await;
            drop(passes);
        }
        if let Err(error) = self.shared.table.clear_deleted(owned).await {
            tracing::warn!(%error, "could not clear the groups that were deleted");
        }
    }

    fn live(&self) -> LiveBrokers {
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The id a new member of a group gets: `base`, cut to 200 bytes at a character boundary, a
    /// dash and a random uuid.
    pub fn fresh_member_id(&self, base: &str) -> MemberId {
        let mut cut = ID_BASE_BYTES.min(base.len());
        while !base.is_char_boundary(cut) {
            cut -= 1;
        }
        let mut bytes = [0_u8; 16];
        self.shared.env.random.fill(&mut bytes);
        let mut id = format!("{}-", &base[..cut]);
        for (index, byte) in bytes.iter().enumerate() {
            let _ = write!(id, "{byte:02x}");
            if matches!(index, 3 | 5 | 7 | 9) {
                id.push('-');
            }
        }
        MemberId(id)
    }

    /// Hands a request to the group's state machine, loading the group first when this broker
    /// owns it and does not hold it, and returns once the machine has it, so that requests of one
    /// connection reach it in order. A request that arrives while its group loads waits for the
    /// load, up to 5 s.
    ///
    /// The reply is an error when this broker is not the owner in `live` (NOT_COORDINATOR), the
    /// load takes longer (COORDINATOR_LOAD_IN_PROGRESS) or fails (COORDINATOR_NOT_AVAILABLE).
    pub async fn ask(&self, live: &LiveBrokers, group: &str, request: Request) -> Reply {
        Reply(
            self.hand_on(live, group, |reply| Msg::Request(request, reply))
                .await,
        )
    }

    /// Hands the message that `msg` makes to the group's task, under the lock of the task map, so
    /// that a task that ends finds nothing left in its inbox.
    async fn hand_on<T>(
        &self,
        live: &LiveBrokers,
        group: &str,
        msg: impl FnOnce(oneshot::Sender<Result<T, ErrorCode>>) -> Msg,
    ) -> Result<oneshot::Receiver<Result<T, ErrorCode>>, ErrorCode> {
        if self.not_owner(live, group) {
            return Err(ErrorCode::NotCoordinator);
        }
        let (reply, answer) = oneshot::channel();
        let mut msg = msg(reply);
        loop {
            let mut task = self.task(group)?;
            let load = timeout(LOAD_WAIT, task.load.wait_for(|l| *l != Load::Loading)).await;
            match load.map(|load| load.map(|load| *load)) {
                Err(_) => return Err(ErrorCode::CoordinatorLoadInProgress),
                Ok(Err(_)) => return Err(ErrorCode::NotCoordinator),
                Ok(Ok(Load::Failed)) => return Err(ErrorCode::CoordinatorNotAvailable),
                Ok(Ok(_)) => {}
            }
            let mut tasks = self.shared.tasks();
            // A task that ended since it was found: a new one takes the message.
            if tasks.get(group).is_none_or(|found| found.id != task.id) {
                continue;
            }
            match task.msgs.send(msg) {
                Ok(()) => return Ok(answer),
                Err(mpsc::error::SendError(returned)) => msg = returned,
            }
            tasks.remove(group);
        }
    }

    /// The task of `group`, started if there is none.
    fn task(&self, group: &str) -> Result<Task, ErrorCode> {
        let mut tasks = self.shared.tasks();
        if let Some(task) = tasks.get(group).filter(|task| !task.msgs.is_closed()) {
            return Ok(task.clone());
        }
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (msgs, inbox) = mpsc::unbounded_channel();
        let (loading, load) = watch::channel(Load::Loading);
        let driver = Driver::new(&self.shared, group, id);
        let job: Job = Box::pin(driver.run(inbox, loading));
        if let Err(unsent) = self.start.send(job) {
            // The run has ended. The job holds a `Driver`, which locks the map when it is dropped.
            drop(tasks);
            drop(unsent);
            return Err(ErrorCode::NotCoordinator);
        }
        let task = Task { id, msgs, load };
        tasks.insert(group.to_owned(), task.clone());
        Ok(task)
    }

    fn not_owner(&self, live: &LiveBrokers, group: &str) -> bool {
        let owner = live.group_owner(group);
        owner.is_none_or(|owner| owner.node_id != self.shared.this.node_id)
    }

    /// The group as DescribeGroups shows it, from its state machine: a group that does not exist
    /// is Dead. The group is loaded first as for [`Groups::ask`], and the reply is an error in the
    /// same cases.
    pub async fn describe(&self, live: &LiveBrokers, group: &str) -> Reply<Described> {
        Reply(self.hand_on(live, group, Msg::Describe).await)
    }

    /// The groups this broker owns, each with its state and protocol type: those in memory as they
    /// are now, the others as `groups` has them (Stable or Empty).
    ///
    /// # Errors
    /// The code for a broker that cannot read `groups`.
    pub async fn list(
        &self,
        live: &LiveBrokers,
    ) -> Result<Vec<(String, State, String)>, ErrorCode> {
        let stored = self.shared.table.list().await.map_err(|error| {
            tracing::warn!(%error, "could not list the groups");
            ErrorCode::CoordinatorNotAvailable
        })?;
        let mut found = BTreeMap::new();
        for group in stored {
            if !self.not_owner(live, &group.name) {
                let state = if group.record.stable {
                    State::Stable
                } else {
                    State::Empty
                };
                found.insert(group.name, (state, group.record.protocol_type));
            }
        }
        let held: Vec<String> = self.shared.tasks().keys().cloned().collect();
        let held: Vec<String> = held
            .into_iter()
            .filter(|name| !self.not_owner(live, name))
            .collect();
        let described = join_all(
            held.iter()
                .map(|name| async move { self.describe(live, name).await.wait().await }),
        )
        .await;
        for (name, described) in held.into_iter().zip(described) {
            match described {
                Ok(described) if described.state == State::Dead => {
                    found.remove(&name);
                }
                Ok(described) => {
                    found.insert(name, (described.state, described.protocol_type));
                }
                Err(_) => {}
            }
        }
        Ok(found
            .into_iter()
            .map(|(name, (state, protocol_type))| (name, state, protocol_type))
            .collect())
    }

    /// Asks the group for what it knows of its offsets, loading it first as for [`Groups::ask`];
    /// the offsets are read from pulicat when the answer is waited for, so that the group goes on
    /// meanwhile. `asked` is the partitions to read, or `None` for every one.
    pub async fn offsets(
        &self,
        live: &LiveBrokers,
        group: &str,
        asked: Option<Vec<TopicPartition>>,
        require_stable: bool,
    ) -> Fetch {
        Fetch {
            table: self.shared.table.clone(),
            reading: Reply(self.hand_on(live, group, Msg::Offsets).await),
            asked,
            require_stable,
        }
    }

    /// Drops the groups this broker no longer owns in `live`; their waiting requests are answered
    /// NOT_COORDINATOR.
    pub(crate) fn live_changed(&self, live: &LiveBrokers) {
        *self.live.lock().unwrap_or_else(PoisonError::into_inner) = live.clone();
        for (group, task) in self.shared.tasks().iter() {
            if self.not_owner(live, group) {
                let _ = task.msgs.send(Msg::Unowned);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mds_kafka_broker_core::ids::{NodeId, RunId};
    use mds_kafka_broker_storage::kv::{Kv, RandomBytes, WallClock};
    use pulicat_proto::v1::kv_client::KvClient;
    use tokio::runtime::Handle;
    use tonic::transport::Endpoint;

    /// The request is made on a thread of its own, so that one that never returns fails the test
    /// instead of hanging it.
    #[tokio::test]
    async fn a_request_after_the_run_ended_is_answered_not_coordinator() {
        let env = Env {
            wall: WallClock::from_fn(|| 0),
            random: RandomBytes::from_fn(|_| {}),
        };
        // Pulicat is never called.
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let kv = Kv::new(
            KvClient::new(channel),
            env.random.clone(),
            env.wall.clone(),
            Duration::from_secs(1),
        );
        let this = Broker {
            node_id: NodeId(0),
            run: RunId(1),
            host: "host-0".to_owned(),
            port: 9092,
            zone: None,
            heartbeat_ms: 0,
        };
        let live = LiveBrokers::at(vec![this.clone()], 0);
        let (groups, work) = Groups::new(
            GroupTable::new(kv.clone()),
            Catalog::new(kv),
            this,
            group::Config::default(),
            Duration::from_secs(1),
            env,
        );
        // A run that ends drops the work of its groups, while a connection may still ask one.
        drop(work);
        let (answered, answer) = std::sync::mpsc::channel();
        let runtime = Handle::current();
        std::thread::spawn(move || {
            let got = runtime.block_on(async {
                let reply = groups.ask(&live, "payments", Request::Delete).await;
                reply.wait().await
            });
            let _ = answered.send(got);
        });
        let got = answer.recv_timeout(Duration::from_secs(10));
        assert_eq!(got, Ok(Err(ErrorCode::NotCoordinator)));
    }
}
