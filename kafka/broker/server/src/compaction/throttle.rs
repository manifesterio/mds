//! The share of a broker's NIC that compaction may use.
use std::sync::{Mutex, PoisonError};
use std::time::Duration;
use tokio::time::{Instant, sleep_until};

/// A quarter of the NIC in each direction, for all the jobs of a broker.
#[derive(Debug)]
pub struct Throttle {
    per_sec: u64,
    /// Until when the share of each direction is taken.
    reads: Mutex<Instant>,
    puts: Mutex<Instant>,
}

impl Throttle {
    pub fn new(nic_bytes_per_sec: u64) -> Self {
        let now = Instant::now();
        Self {
            per_sec: (nic_bytes_per_sec / 4).max(1),
            reads: Mutex::new(now),
            puts: Mutex::new(now),
        }
    }

    /// Returns when `bytes` read from S3 are within the share.
    pub async fn read(&self, bytes: u64) {
        self.pace(&self.reads, bytes).await;
    }

    /// Returns when `bytes` may be put to S3.
    pub async fn put(&self, bytes: u64) {
        self.pace(&self.puts, bytes).await;
    }

    async fn pace(&self, taken: &Mutex<Instant>, bytes: u64) {
        let nanos = u128::from(bytes) * 1_000_000_000 / u128::from(self.per_sec);
        let took = Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX));
        let until = {
            let mut taken = taken.lock().unwrap_or_else(PoisonError::into_inner);
            *taken = (*taken).max(Instant::now()) + took;
            *taken
        };
        sleep_until(until).await;
    }
}
