//! What a broker takes from its surroundings: the wall clock and random bytes. [`Env::real`] is
//! what production uses; a simulation supplies its own.
use mds_kafka_broker_storage::kv::{RandomBytes, WallClock};
use std::time::{SystemTime, UNIX_EPOCH};

/// The broker's view of the outside world.
#[derive(Clone, Debug)]
pub struct Env {
    pub wall: WallClock,
    pub random: RandomBytes,
}

impl Env {
    /// The system clock and operating-system randomness.
    ///
    /// # Panics
    /// Filling random bytes panics if the operating system has no randomness.
    pub fn real() -> Self {
        Self {
            wall: WallClock::from_fn(|| {
                let since = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default();
                u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
            }),
            random: RandomBytes::from_fn(|bytes| {
                getrandom::fill(bytes).unwrap_or_else(|e| panic!("no system randomness: {e}"));
            }),
        }
    }
}
