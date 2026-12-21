//! What a broker keeps of the logs' ends, and the one task that refreshes it.
use mds_kafka_broker_core::ids::{IngestSeq, TopicPartition};
use mds_kafka_broker_storage::kv::{Consistency, StoreError};
use mds_kafka_broker_storage::log::{Bounds, Logs};
use mds_kafka_broker_storage::recent::{Lookup, Recent};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::time::sleep;

/// How long `moved` waits between two reads of the bounds.
const POLL: Duration = Duration::from_millis(50);

/// Each fetched partition's bounds as last polled, and the file records followed with them. Cheap to
/// clone.
#[derive(Clone, Debug)]
pub struct Watermarks {
    logs: Logs,
    recent: Arc<Mutex<Recent>>,
}

impl Watermarks {
    /// The view, and the work behind it. The work ends at once: the bounds are read when asked.
    pub fn new(logs: Logs) -> (Self, impl Future<Output = ()> + Send + 'static) {
        let recent = Arc::new(Mutex::new(Recent::starting_after(IngestSeq(0))));
        (Self { logs, recent }, async {})
    }

    /// Each partition's bounds, read as they are, with the file records they were read after.
    ///
    /// # Errors
    /// Pulicat could not be read.
    pub async fn bounds(&self, at: &[TopicPartition]) -> Result<Vec<Bounds>, StoreError> {
        let bounds = self.logs.bounds(at, Consistency::Stale).await?;
        if let Some(newest) = bounds.iter().map(|b| b.as_of).max() {
            self.catch_up(newest).await?;
        }
        Ok(bounds)
    }

    /// One partition's bounds at the newest state of pulicat.
    ///
    /// # Errors
    /// Pulicat could not be read.
    pub async fn fresh(&self, at: TopicPartition) -> Result<Bounds, StoreError> {
        let read = self.logs.bounds(&[at], Consistency::Linearizable).await?;
        Ok(read[0])
    }

    /// Reads the file records until the one numbered `upto` is held, from a replica of pulicat
    /// first, and from its newest state if the replica is behind.
    ///
    /// # Errors
    /// Pulicat could not be read.
    pub async fn catch_up(&self, upto: IngestSeq) -> Result<(), StoreError> {
        for consistency in [Consistency::Stale, Consistency::Linearizable] {
            let through = self.lock().through();
            if through >= upto {
                break;
            }
            let records = self.logs.records_after(through, consistency).await?;
            let mut recent = self.lock();
            for record in records {
                // A record that another call added meanwhile is held already.
                let _ = recent.push(record);
            }
        }
        Ok(())
    }

    /// Returns once a read of the bounds, every 50 ms, sees one of these partitions end past the
    /// offset given with it.
    pub async fn moved(&self, at: &[(TopicPartition, u64)]) {
        let partitions: Vec<TopicPartition> = at.iter().map(|&(partition, _)| partition).collect();
        loop {
            sleep(POLL).await;
            let Ok(bounds) = self.logs.bounds(&partitions, Consistency::Stale).await else {
                continue;
            };
            if bounds
                .iter()
                .zip(at)
                .any(|(bounds, &(_, offset))| bounds.end > offset)
            {
                return;
            }
        }
    }

    /// Where `offset` of `at` lies among the file records followed.
    pub fn find(&self, at: TopicPartition, offset: u64, bounds: Bounds) -> Lookup {
        self.lock().find(at, offset, bounds)
    }

    fn lock(&self) -> MutexGuard<'_, Recent> {
        self.recent.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
