//! The room a broker gives the requests it holds. A connection takes room for a request after it
//! reads the request's size and before it reads the rest, so the bytes held never pass the limit,
//! except by one request larger than the limit itself, which waits until nothing else is held.
//! Waiting is in order, so a large request is not overtaken for ever.
use metrics::{Gauge, gauge};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Room is counted in units of this many bytes, so that a limit of terabytes fits the permits of
/// a semaphore.
const UNIT: u32 = 1024;

/// The room of one broker process, shared by its runs and their connections. Cheap to clone.
#[derive(Clone, Debug)]
pub struct ReadGate {
    units: u32,
    room: Arc<Semaphore>,
    held: Gauge,
}

/// The room one request holds, given back when the last clone is dropped.
#[derive(Clone, Debug)]
pub struct Held {
    _room: Arc<Room>,
}

#[derive(Debug)]
struct Room {
    _permit: OwnedSemaphorePermit,
    bytes: f64,
    held: Gauge,
}

impl Drop for Room {
    fn drop(&mut self) {
        self.held.decrement(self.bytes);
    }
}

impl ReadGate {
    /// A gate that holds at most `limit_bytes`, rounded up to a whole KiB.
    pub fn new(limit_bytes: usize) -> Self {
        let units = u32::try_from(limit_bytes.div_ceil(UNIT as usize)).unwrap_or(u32::MAX);
        let units = units.max(1);
        gauge!("kafka_request_bytes_limit").set(f64::from(units) * f64::from(UNIT));
        Self {
            units,
            room: Arc::new(Semaphore::new(units as usize)),
            held: gauge!("kafka_request_bytes_held"),
        }
    }

    /// Takes room for a request of `bytes`, waiting in order while there is not enough.
    pub async fn admit(&self, bytes: usize) -> Option<Held> {
        let units = u32::try_from(bytes.div_ceil(UNIT as usize)).unwrap_or(u32::MAX);
        let units = units.min(self.units);
        let permit = Arc::clone(&self.room)
            .acquire_many_owned(units)
            .await
            .ok()?;
        let bytes = f64::from(units) * f64::from(UNIT);
        self.held.increment(bytes);
        let room = Room {
            _permit: permit,
            bytes,
            held: self.held.clone(),
        };
        Some(Held {
            _room: Arc::new(room),
        })
    }

    /// Returns once there is room and nobody waits for it.
    pub async fn wait(&self) {
        let _ = self.room.acquire().await;
    }
}
