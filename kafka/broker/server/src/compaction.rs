//! The planner of compaction and the workers that split, close out and seal, retention over
//! windows, the lane step and the deletion of dead lane files and index objects.
mod closed;
mod closeout;
mod collect;
mod job;
mod lane_step;
mod planner;
mod retain;
mod round;
mod seal;
mod split;
mod throttle;

pub use throttle::Throttle;

use crate::gate::{ReadGate, room};
use futures::future::join;
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::ids::{IngestSeq, NodeId, TopicPartition};
use mds_kafka_broker_core::lanes::{JobId, Knobs, Lane, RateClass, Window};
use mds_kafka_broker_storage::catalog::Catalog;
use mds_kafka_broker_storage::compaction::{Compaction, Job};
use mds_kafka_broker_storage::files::{FileError, Files};
use mds_kafka_broker_storage::kv::{StoreError, WallClock};
use mds_kafka_broker_storage::log::Logs;
use mds_kafka_broker_storage::values::{IndexDirectoryValue, JobState};
use pulicat_proto::v1::Version;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};

/// How long the plans of the planner are apart, and the rounds of work of a broker.
const ROUND: Duration = Duration::from_secs(1);

/// How many times a split finds a level-0 file missing or unfit before it leaves it in place.
const READ_ATTEMPTS: u32 = 3;

/// The directory of the index object of each sealed lane-window that the lane step has read,
/// and `None` for one whose last read failed.
type Directories = BTreeMap<(Lane, Window), Option<IndexDirectoryValue>>;

/// What the planner counts between two plans. All of it may be lost: a planner that did not
/// count a whole window changes no partition's rate class at the next window's start, and one
/// that has seen no job waits a whole lease before it takes one.
#[derive(Debug, Default)]
pub struct Planner {
    /// Each partition's bytes in the window being counted.
    pub counted: BTreeMap<TopicPartition, u64>,
    pub window: Window,
    /// The last file record counted.
    pub through: IngestSeq,
    /// The window of the last record of the splits planned.
    pub planned: Window,
    /// The partitions whose rate class changes, with the bytes a second that decided it and the
    /// first file record of the window after, until their lane records say so.
    pub rates: BTreeMap<TopicPartition, (RateClass, u64, IngestSeq)>,
    /// The version of each open job's record, and when this planner first saw it.
    pub seen: BTreeMap<JobId, (Version, Instant)>,
    /// Whether the count began at or before the window's first file.
    pub whole: bool,
    /// The watermark up to which this planner last deleted the file records.
    pub trimmed: IngestSeq,
}

/// A tick each [`ROUND`], the first one round from now. A tick that is late delays the next.
fn rounds() -> Interval {
    let mut ticks = interval_at(Instant::now() + ROUND, ROUND);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticks
}

/// Whether the split of `job` leaves the file of record `seq` where it lies.
fn left_in_place(job: &Job, seq: IngestSeq) -> bool {
    let mut unread = job.unread.iter();
    unread.any(|&(unread, attempts)| unread == seq && attempts >= READ_ATTEMPTS)
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// `read`, or `None` for a stored value that does not decode: it is logged and counted in
/// `kafka_compaction_job_failures_total`, and the pass that read it goes on without it.
fn decoded<T>(read: Result<T, StoreError>) -> Result<Option<T>, StoreError> {
    if let Err(error @ StoreError::Corrupt { .. }) = &read {
        tracing::error!(%error, "a pass of compaction goes on without a value");
        metrics::counter!("kafka_compaction_job_failures_total").increment(1);
        return Ok(None);
    }
    read.map(Some)
}

/// Why a job stopped.
#[derive(Debug)]
pub enum JobError {
    Store(StoreError),
    File(FileError),
    /// Another broker holds the job now.
    Taken,
}

impl From<StoreError> for JobError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<FileError> for JobError {
    fn from(error: FileError) -> Self {
        Self::File(error)
    }
}

/// What the planner and the workers of one run work with.
#[derive(Debug)]
pub struct Tools {
    /// The node of this broker.
    pub node: NodeId,
    /// The live brokers as last read.
    pub live: watch::Receiver<Arc<LiveBrokers>>,
    pub catalog: Catalog,
    pub wall: WallClock,
    pub compaction: Compaction,
    pub logs: Logs,
    pub files: Files,
    /// The room of the requests held.
    pub gate: ReadGate,
    /// The room of the fetched records of answers not yet sent.
    pub fetch_gate: ReadGate,
    /// How long after it died a file is deleted.
    pub gc_delay: Duration,
    pub knobs: Knobs,
}

/// The planner and the workers of one run.
#[derive(Debug)]
pub struct Compactor {
    tools: Tools,
    throttle: Throttle,
    /// When this broker last renewed the jobs that it holds and that wait behind the one its
    /// round runs, and those jobs as they were then.
    waiting: Mutex<(Instant, Vec<Job>)>,
    /// What the lane step keeps while this broker is the planner. All of it may be lost: the
    /// index objects are then read again.
    directories: Mutex<Directories>,
    /// Whether the round of work before this one ran a split while a closeout or a seal that
    /// is not failing waited behind it.
    waited: AtomicBool,
}

impl Compactor {
    pub fn new(tools: Tools) -> Self {
        let throttle = Throttle::new(tools.knobs.nic_bytes_per_sec);
        let waiting = Mutex::new((Instant::now(), Vec::new()));
        Self {
            tools,
            throttle,
            waiting,
            directories: Mutex::default(),
            waited: AtomicBool::new(false),
        }
    }

    /// The loops of one run, side by side and for ever: every second a plan, while this broker
    /// is the planner, and every second a round of work, which runs one job. A round that is
    /// late delays those after it. A round that fails is logged, and the next one is made. A
    /// broker that is not the planner keeps nothing of one: once it is the planner again it
    /// has seen no job, so it waits a lease before it takes one, and it holds no directory.
    pub async fn run(&self) {
        let plans = async {
            let (mut ticks, mut planner) = (rounds(), Planner::default());
            loop {
                ticks.tick().await;
                let live = Arc::clone(&self.tools.live.borrow());
                let chosen = live.planner().map(|broker| broker.node_id);
                if chosen != Some(self.tools.node) {
                    planner = Planner::default();
                    self.directories().clear();
                } else if let Err(error) = self.plan(&mut planner).await {
                    tracing::warn!(%error, "a plan of compaction failed");
                }
            }
        };
        let works = async {
            let mut ticks = rounds();
            loop {
                ticks.tick().await;
                match self.work().await {
                    Ok(()) | Err(JobError::Taken) => {}
                    Err(error) => tracing::warn!(?error, "a round of compaction failed"),
                }
            }
        };
        join(plans, works).await;
    }

    fn now_ms(&self) -> u64 {
        self.tools.wall.now_ms()
    }

    /// The window of this planner's own clock.
    fn own_window(&self) -> Window {
        Window::of(self.now_ms(), Window::default(), &self.tools.knobs)
    }

    /// The live broker that `may` take a job and holds the fewest jobs that are not done, of
    /// several the one with the lowest node id.
    fn place(&self, jobs: &[Job], may: impl Fn(NodeId) -> bool) -> Option<NodeId> {
        let held = |node| {
            let open = jobs
                .iter()
                .filter(|job| matches!(job.state, JobState::Reserved | JobState::Written));
            open.filter(|job| job.lease.node == node).count()
        };
        let live = self.tools.live.borrow();
        let free = live.iter().filter(|broker| may(broker.node_id));
        let least = free.min_by_key(|broker| held(broker.node_id));
        least.map(|broker| broker.node_id)
    }

    /// Returns once there is room for the next write of a plan or of a split.
    async fn room(&self) {
        room([&self.tools.gate, &self.tools.fetch_gate]).await;
    }

    /// When a lease taken or renewed now ends.
    fn lease_until_ms(&self) -> u64 {
        self.now_ms().saturating_add(millis(self.tools.knobs.lease))
    }
}
