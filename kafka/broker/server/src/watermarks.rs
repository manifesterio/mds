//! What a broker keeps of the logs' ends, and the one task that refreshes it.
use mds_kafka_broker_core::ids::TopicPartition;
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::log::{Bounds, Logs};
use mds_kafka_broker_storage::recent::Lookup;
use std::future::Future;

/// Each fetched partition's bounds as last polled, and the file records followed with them. Cheap to
/// clone.
#[expect(dead_code, reason = "not built yet")]
#[derive(Clone, Debug)]
pub struct Watermarks {
    logs: Logs,
}

impl Watermarks {
    /// The view, and the work behind it: every 50 ms one read of the bounds of the partitions that
    /// fetches wait on, then the file records committed since the last one seen.
    #[expect(
        unreachable_code,
        clippy::needless_pass_by_value,
        reason = "not built yet"
    )]
    pub fn new(logs: Logs) -> (Self, impl Future<Output = ()> + Send + 'static) {
        let work = async { todo!() };
        (todo!(), work)
    }

    /// Each partition's bounds as last polled. A partition not polled yet is answered by the next
    /// poll.
    ///
    /// # Errors
    /// The poll that answers could not read pulicat.
    pub async fn bounds(&self, at: &[TopicPartition]) -> Result<Vec<Bounds>, StoreError> {
        todo!()
    }

    /// Returns once a poll sees one of these partitions end past the offset given with it.
    pub async fn moved(&self, at: &[(TopicPartition, u64)]) {
        todo!()
    }

    /// Where `offset` of `at` lies among the file records followed.
    pub fn find(&self, at: TopicPartition, offset: u64, bounds: Bounds) -> Lookup {
        todo!()
    }
}
