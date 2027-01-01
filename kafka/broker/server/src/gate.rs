//! The room a broker gives what it holds: the requests it has read, and the fetched records of the
//! answers it has not sent. A connection takes room for a request after it reads the request's size
//! and before it reads the rest, and a fetch takes room for its records before it answers, so the
//! bytes held never pass the limit, except by one request or answer larger than the limit itself,
//! which waits until nothing else is held. Waiting is in order, so a large one is not overtaken
//! for ever.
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

/// The room one request or answer holds, given back when the last clone is dropped.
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
    /// A gate that holds at most `limit_bytes`, rounded up to a whole KiB, whose limit and held
    /// bytes are the gauges `limit_gauge` and `held_gauge`.
    pub fn new(limit_bytes: usize, limit_gauge: &'static str, held_gauge: &'static str) -> Self {
        let units = u32::try_from(limit_bytes.div_ceil(UNIT as usize)).unwrap_or(u32::MAX);
        let units = units.max(1);
        gauge!(limit_gauge).set(f64::from(units) * f64::from(UNIT));
        Self {
            units,
            room: Arc::new(Semaphore::new(units as usize)),
            held: gauge!(held_gauge),
        }
    }

    /// Takes room for a request or answer of `bytes`, waiting in order while there is not enough.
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

    /// Whether [`ReadGate::wait`] would wait now: there is no room, or something waits for it. A
    /// background job, which must see two gates open at once, asks this of both.
    pub fn closed(&self) -> bool {
        // What waits holds the units that were free and gets each one given back, so none is free
        // while something waits.
        self.room.available_permits() == 0
    }
}

/// Returns once both gates are open at the same time. Each batch of a background job, a Submit or
/// a group of deletes, waits here first, so that the jobs stand back while clients fill the broker.
/// A batch under way goes on when a gate closes, and reads do not wait.
pub(crate) async fn room(gates: [&ReadGate; 2]) {
    while gates.iter().any(|gate| gate.closed()) {
        for gate in gates {
            gate.wait().await;
        }
    }
}
