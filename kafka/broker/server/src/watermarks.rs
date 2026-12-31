//! What a broker keeps of the logs' ends, and the one task that refreshes it.
use mds_kafka_broker_core::ids::{IngestSeq, TopicPartition};
use mds_kafka_broker_core::retention::LogSlice;
use mds_kafka_broker_storage::kv::{Consistency, StoreError};
use mds_kafka_broker_storage::log::{Bounds, Logs};
use mds_kafka_broker_storage::recent::{Lookup, Recent};
use metrics::{Counter, counter};
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::{Instant, MissedTickBehavior, interval_at};

/// How long the task waits between two reads of the bounds.
const POLL: Duration = Duration::from_millis(50);

/// How old the bounds held may be when a fetch asks about their partition before they are read
/// again.
const STALE_AFTER: Duration = Duration::from_secs(1);

/// How long a partition nobody asked about is kept.
const FORGET_AFTER: Duration = Duration::from_secs(300);

/// Each fetched partition's bounds as last read, and the file records followed with them. Cheap
/// to clone.
#[derive(Clone, Debug)]
pub struct Watermarks {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    logs: Logs,
    held: Mutex<Held>,
    /// Taken while file records are read, so that reads at once of many partitions read them once.
    catching_up: tokio::sync::Mutex<()>,
    /// Woken after each poll that had partitions to read.
    polled: Notify,
    polls: Counter,
}

#[derive(Debug, Default)]
struct Held {
    recent: Recent,
    ends: HashMap<TopicPartition, Kept>,
    /// The partitions some fetch reached the end of since the last poll.
    reached: BTreeSet<TopicPartition>,
}

/// A partition's bounds, when they were read, and when a fetch last asked about the partition.
#[derive(Debug)]
struct Kept {
    bounds: Bounds,
    read_at: Instant,
    asked: Instant,
}

impl Kept {
    /// Takes `read`, made at `now`, in place of the bounds held unless it was read before them.
    /// The end never goes back, and neither does the start, which can move with no new file
    /// record.
    fn update(&mut self, read: Bounds, now: Instant) {
        if read.as_of >= self.bounds.as_of {
            let start = read.start.max(self.bounds.start);
            self.bounds = Bounds { start, ..read };
            self.read_at = now;
        }
    }
}

impl Held {
    /// Holds `read` for `at` when nothing is held or it was not read before what is. Returns what
    /// is held.
    fn hold(&mut self, at: TopicPartition, read: Bounds, asked: Instant) -> Bounds {
        let kept = self.ends.entry(at).or_insert(Kept {
            bounds: read,
            read_at: asked,
            asked,
        });
        kept.asked = asked;
        kept.update(read, asked);
        kept.bounds
    }
}

impl Watermarks {
    /// The view, and the work behind it: every 50 ms it reads the bounds of the partitions that
    /// fetches reached the end of since the last read, in one call, and wakes the fetches waiting.
    /// It reads nothing when there are none.
    pub fn new(logs: Logs) -> (Self, impl Future<Output = ()> + Send + 'static) {
        let held = Mutex::new(Held {
            recent: Recent::starting_after(IngestSeq(0)),
            ..Held::default()
        });
        let polled = Notify::new();
        let polls = counter!("kafka_bounds_polls_total");
        let shared = Arc::new(Shared {
            logs,
            held,
            catching_up: tokio::sync::Mutex::new(()),
            polled,
            polls,
        });
        let view = Self { shared };
        (view.clone(), view.poll_always())
    }

    /// Each partition's bounds, as last read. The partitions not held, and those whose bounds were
    /// read more than a second ago, are read first, all in one call, and kept.
    ///
    /// # Errors
    /// Pulicat could not be read.
    pub async fn bounds(&self, at: &[TopicPartition]) -> Result<Vec<Bounds>, StoreError> {
        let now = Instant::now();
        // Each partition's bounds when they are held and new enough; `None` for those to read.
        let (fresh, unread): (Vec<Option<Bounds>>, Vec<TopicPartition>) = {
            let mut held = self.lock();
            let (mut fresh, mut unread) = (Vec::new(), Vec::new());
            for &partition in at {
                let kept = held.ends.get_mut(&partition);
                let kept = kept.filter(|kept| now.duration_since(kept.read_at) <= STALE_AFTER);
                if let Some(kept) = kept {
                    kept.asked = now;
                    fresh.push(Some(kept.bounds));
                } else {
                    fresh.push(None);
                    unread.push(partition);
                }
            }
            (fresh, unread)
        };
        let read = if unread.is_empty() {
            Vec::new()
        } else {
            self.shared.logs.bounds(&unread, Consistency::Stale).await?
        };
        // A partition held before the read may have been dropped since, so the answer takes its
        // bounds from before the read, and only what was read from what is held now.
        let mut held = self.lock();
        let mut read = unread
            .iter()
            .zip(read)
            .map(|(&partition, read)| held.hold(partition, read, now));
        // One bounds read for each partition unread, in order.
        Ok(fresh
            .into_iter()
            .filter_map(|bounds| bounds.or_else(|| read.next()))
            .collect())
    }

    /// One partition's bounds at the newest state of pulicat, which are held too when they are
    /// the latest read.
    ///
    /// # Errors
    /// Pulicat could not be read.
    pub async fn fresh(&self, at: TopicPartition) -> Result<Bounds, StoreError> {
        let read = self
            .shared
            .logs
            .bounds(&[at], Consistency::Linearizable)
            .await?;
        self.hold(at, read[0]);
        Ok(read[0])
    }

    /// Holds the bounds of `at` just read at the newest state of pulicat, when they are the latest
    /// read, so that the next fetches go by them.
    pub fn hold(&self, at: TopicPartition, read: Bounds) {
        self.lock().hold(at, read, Instant::now());
    }

    /// Where the log of `at` starts by the bounds held, and 0 when none are. Reads nothing.
    pub fn start_held(&self, at: TopicPartition) -> u64 {
        let held = self.lock();
        held.ends.get(&at).map_or(0, |kept| kept.bounds.start)
    }

    /// Reads the file records until the one numbered `upto` is held, or is known to be trimmed,
    /// from a replica of pulicat first, and from its newest state if the replica is behind.
    ///
    /// # Errors
    /// Pulicat could not be read.
    pub async fn catch_up(&self, upto: IngestSeq) -> Result<(), StoreError> {
        let _turn = self.shared.catching_up.lock().await;
        for consistency in [Consistency::Stale, Consistency::Linearizable] {
            let through = self.lock().recent.through();
            if through >= upto {
                break;
            }
            let records = self.shared.logs.records_after(through, consistency).await?;
            let mut held = self.lock();
            for record in records {
                held.recent.follow(record);
            }
        }
        let mut held = self.lock();
        if held.recent.through() < upto {
            // The newest state has no record after those held, so `upto` was trimmed, and with it
            // every record before it.
            held.recent.drop_before(IngestSeq(upto.0 + 1));
        }
        Ok(())
    }

    /// Says that a fetch reached the end of these partitions, so that the next poll reads them.
    pub fn reached(&self, at: &[TopicPartition]) {
        let now = Instant::now();
        let mut held = self.lock();
        for &partition in at {
            if let Some(kept) = held.ends.get_mut(&partition) {
                kept.asked = now;
                held.reached.insert(partition);
            }
        }
    }

    /// Returns once the bounds held show one of these partitions end past the offset given with
    /// it. The partitions are read at each poll while this waits. Reads nothing itself.
    pub async fn moved(&self, at: &[(TopicPartition, u64)]) {
        let partitions: Vec<TopicPartition> = at.iter().map(|&(partition, _)| partition).collect();
        loop {
            let polled = self.shared.polled.notified();
            let past = |held: &Held| {
                at.iter().any(|&(partition, offset)| {
                    let kept = held.ends.get(&partition);
                    kept.is_some_and(|kept| kept.bounds.end > offset)
                })
            };
            if past(&self.lock()) {
                return;
            }
            self.reached(&partitions);
            polled.await;
        }
    }

    /// Where `offset` of `at` lies among the file records followed.
    pub fn find(&self, at: TopicPartition, offset: u64, bounds: Bounds) -> Lookup {
        self.lock().recent.find(at, offset, bounds)
    }

    /// The slices of `at` among the file records followed, up to the record `bounds.as_of`, oldest
    /// first. Those records are to be read first, with [`Watermarks::catch_up`].
    pub fn slices(&self, at: TopicPartition, bounds: Bounds) -> Vec<LogSlice> {
        self.lock().recent.slices(at, bounds)
    }

    /// Drops the file records that were trimmed: those before the first that still exists, or all
    /// of them when none does.
    ///
    /// # Errors
    /// Pulicat could not be read.
    pub async fn drop_trimmed(&self) -> Result<(), StoreError> {
        // What is held now is gone when no record exists; one read meanwhile is not.
        let next = IngestSeq(self.lock().recent.through().0 + 1);
        let first = self.shared.logs.first_record().await?;
        self.lock().recent.drop_before(first.unwrap_or(next));
        Ok(())
    }

    /// Reads, every 50 ms, the partitions fetches reached the end of since the last read.
    async fn poll_always(self) {
        let mut ticks = interval_at(Instant::now() + POLL, POLL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            let wanted = self.take_reached(Instant::now());
            if wanted.is_empty() {
                continue;
            }
            self.shared.polls.increment(1);
            if let Err(error) = self.poll(&wanted).await {
                tracing::warn!(%error, "could not read the ends of the logs");
            }
            self.shared.polled.notify_waiters();
        }
    }

    /// The partitions reached since the last call, after dropping those nobody asked about
    /// lately.
    fn take_reached(&self, now: Instant) -> Vec<TopicPartition> {
        let mut held = self.lock();
        held.ends
            .retain(|_, kept| now.duration_since(kept.asked) < FORGET_AFTER);
        let reached = std::mem::take(&mut held.reached);
        reached
            .into_iter()
            .filter(|partition| held.ends.contains_key(partition))
            .collect()
    }

    /// Reads the bounds of `wanted`, catches the file records up to the newest of them, and then
    /// holds the bounds that were read after the ones held.
    async fn poll(&self, wanted: &[TopicPartition]) -> Result<(), StoreError> {
        let read = self.shared.logs.bounds(wanted, Consistency::Stale).await?;
        if let Some(newest) = read.iter().map(|bounds| bounds.as_of).max() {
            self.catch_up(newest).await?;
        }
        let (now, mut held) = (Instant::now(), self.lock());
        for (partition, read) in wanted.iter().zip(read) {
            if let Some(kept) = held.ends.get_mut(partition) {
                kept.update(read, now);
            }
        }
        Ok(())
    }

    fn lock(&self) -> MutexGuard<'_, Held> {
        self.shared
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}
