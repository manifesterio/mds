//! The groups this broker owns: each one's state machine in memory, driven by one task, and the
//! writes it asks for, made to the `groups` table.
mod driver;

use crate::env::Env;
use driver::{Driver, Load, Msg};
use mds_kafka_broker_core::cluster::{Broker, LiveBrokers};
use mds_kafka_broker_core::group::{self, Answer, CommittedOffset, Described, Request};
use mds_kafka_broker_core::ids::{MemberId, TopicPartition};
use mds_kafka_broker_storage::groups::GroupTable;
use mds_kafka_protocol::ErrorCode;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;

/// How long a request waits for its group to load before it is told the group is loading.
const LOAD_WAIT: Duration = Duration::from_secs(5);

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

/// The groups this broker owns and holds in memory, one task for each. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Groups {
    table: GroupTable,
    this: Broker,
    config: group::Config,
    env: Env,
    tasks: Tasks,
    next: Arc<AtomicU64>,
    start: mpsc::UnboundedSender<Job>,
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

impl Groups {
    /// The groups, and the work behind them: each group's task. Dropping the future drops every
    /// group.
    pub(crate) fn new(
        table: GroupTable,
        this: Broker,
        config: group::Config,
        env: Env,
    ) -> (Self, impl Future<Output = ()> + Send + 'static) {
        let (start, mut starting) = mpsc::unbounded_channel::<Job>();
        let work = async move {
            let mut running = JoinSet::new();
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
        let groups = Self {
            table,
            this,
            config,
            env,
            tasks: Tasks::default(),
            next: Arc::new(AtomicU64::new(1)),
            start,
        };
        (groups, work)
    }

    /// The id a new member of a group gets: `base`, cut to 200 bytes at a character boundary, a
    /// dash and a random uuid.
    pub fn fresh_member_id(&self, base: &str) -> MemberId {
        let mut cut = ID_BASE_BYTES.min(base.len());
        while !base.is_char_boundary(cut) {
            cut -= 1;
        }
        let mut bytes = [0_u8; 16];
        self.env.random.fill(&mut bytes);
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
            let mut tasks = self.tasks();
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
        let mut tasks = self.tasks();
        if let Some(task) = tasks.get(group).filter(|task| !task.msgs.is_closed()) {
            return Ok(task.clone());
        }
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (msgs, inbox) = mpsc::unbounded_channel();
        let (loading, load) = watch::channel(Load::Loading);
        let driver = Driver::new(self, group, id);
        let job: Job = Box::pin(driver.run(inbox, loading));
        self.start
            .send(job)
            .map_err(|_| ErrorCode::NotCoordinator)?;
        let task = Task { id, msgs, load };
        tasks.insert(group.to_owned(), task.clone());
        Ok(task)
    }

    fn tasks(&self) -> MutexGuard<'_, BTreeMap<String, Task>> {
        self.tasks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn not_owner(&self, live: &LiveBrokers, group: &str) -> bool {
        let owner = live.group_owner(group);
        owner.is_none_or(|owner| owner.node_id != self.this.node_id)
    }

    /// The group as DescribeGroups shows it, from its state machine: a group that does not exist
    /// is Dead. The group is loaded first as for [`Groups::ask`], and the reply is an error in the
    /// same cases.
    pub async fn describe(&self, live: &LiveBrokers, group: &str) -> Reply<Described> {
        Reply(self.hand_on(live, group, Msg::Describe).await)
    }

    /// The groups this broker owns: those in memory as they are now, the others as `groups` has
    /// them.
    ///
    /// # Errors
    /// The code for a broker that cannot list, such as one that has not started.
    pub async fn list(&self, live: &LiveBrokers) -> Result<Vec<(String, Described)>, ErrorCode> {
        todo!()
    }

    /// The group's committed offsets, read from pulicat: for each partition asked (or every one,
    /// for `None`), the offset, `None` when there is none, or an error for a partition with a
    /// commit in flight when `require_stable`.
    ///
    /// # Errors
    /// As for [`Groups::ask`].
    pub async fn offsets(
        &self,
        live: &LiveBrokers,
        group: &str,
        asked: Option<&[TopicPartition]>,
        require_stable: bool,
    ) -> Result<Vec<(TopicPartition, Result<Option<CommittedOffset>, ErrorCode>)>, ErrorCode> {
        todo!()
    }

    /// Drops the groups this broker no longer owns in `live`; their waiting requests are answered
    /// NOT_COORDINATOR.
    pub(crate) fn live_changed(&self, live: &LiveBrokers) {
        for (group, task) in self.tasks().iter() {
            if self.not_owner(live, group) {
                let _ = task.msgs.send(Msg::Unowned);
            }
        }
    }
}
