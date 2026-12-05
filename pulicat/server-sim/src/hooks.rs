//! Points in a server's use of the stores at which the simulation crashes the server. A store
//! wrapper reports where a call got to; if a crash is armed for that point, the wrapper asks the
//! harness to crash the host and stops answering, so the host stops exactly there.
use crate::counters::Counters;
use crate::invariants::{Call, UploadTracker};
use pulicat_core::SnapshotId;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

fn locked<T>(state: &Mutex<T>) -> MutexGuard<'_, T> {
    state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Where a crash is armed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrashPoint {
    /// After part `n` of a snapshot upload was stored, before the next call.
    AfterPart(u32),
    /// After the upload completed, before the chain publishes it.
    AfterComplete,
    /// After `k` deletes of a trim (loglet runs and snapshot objects together).
    AfterDeletes(u32),
    /// As a starting or reloading server begins to read the snapshot.
    DuringLoad,
}

/// Where a call got to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reached {
    /// Part `n` of an upload was stored.
    Part(u32),
    /// An upload completed.
    Completed,
    /// The `k`th delete of this server process was applied.
    Deletes(u32),
    /// A server is about to read a snapshot object from its start.
    LoadStart,
}

impl Reached {
    fn armed_by(self, point: CrashPoint) -> bool {
        match (self, point) {
            (Self::Part(n), CrashPoint::AfterPart(want)) => n == want,
            (Self::Deletes(k), CrashPoint::AfterDeletes(want)) => k == want,
            (Self::Completed, CrashPoint::AfterComplete)
            | (Self::LoadStart, CrashPoint::DuringLoad) => true,
            _ => false,
        }
    }
}

/// The armed crashes of a run and the hosts that have been asked to crash.
#[derive(Debug)]
pub struct Hooks {
    armed: Mutex<Vec<(usize, CrashPoint)>>,
    requests: Mutex<Vec<usize>>,
    counters: Counters,
}

impl Hooks {
    pub fn new(counters: Counters) -> Self {
        Self {
            armed: Mutex::new(Vec::new()),
            requests: Mutex::new(Vec::new()),
            counters,
        }
    }

    /// Crashes server `host` the next time it reaches `point`.
    pub fn arm(&self, host: usize, point: CrashPoint) {
        locked(&self.armed).push((host, point));
    }

    /// Forgets every crash that has not happened.
    pub fn disarm(&self) {
        locked(&self.armed).clear();
    }

    /// The hosts asked to crash since the last call, in the order they asked.
    pub fn take(&self) -> Vec<usize> {
        std::mem::take(&mut *locked(&self.requests))
    }

    /// Server `host` got to `reached`. If a crash is armed there, asks for the crash, counts it
    /// and returns true: the caller must then stop answering.
    pub fn reached(&self, host: usize, reached: Reached, serving: bool) -> bool {
        let hit = {
            let mut armed = locked(&self.armed);
            let found = armed
                .iter()
                .position(|(h, point)| *h == host && reached.armed_by(*point));
            found.map(|at| armed.remove(at))
        };
        if hit.is_none() {
            return false;
        }
        locked(&self.requests).push(host);
        match reached {
            Reached::Part(_) | Reached::Completed => self.counters.bump("crash.mid_snapshot"),
            Reached::Deletes(_) => self.counters.bump("crash.mid_trim"),
            Reached::LoadStart => {
                self.counters.bump("crash.mid_reload");
                if !serving {
                    self.counters.bump("crash.mid_startup_load");
                }
            }
        }
        true
    }
}

/// What the stores of one run of one server know about it: which server it is, whether it is
/// serving yet, how many deletes it made, and the snapshot calls it has in flight.
#[derive(Debug)]
pub struct Probe {
    pub host: usize,
    pub hooks: Arc<Hooks>,
    serving: Arc<AtomicBool>,
    deletes: AtomicU32,
    uploads: Mutex<UploadTracker>,
}

impl Probe {
    pub fn new(host: usize, hooks: Arc<Hooks>, serving: Arc<AtomicBool>) -> Self {
        Self {
            host,
            hooks,
            serving,
            deletes: AtomicU32::new(0),
            uploads: Mutex::new(UploadTracker::default()),
        }
    }

    /// Whether the server has started serving; before that it is loading its first state.
    pub fn serving(&self) -> bool {
        self.serving.load(Ordering::SeqCst)
    }

    /// A delete was applied; returns how many this server process has applied.
    pub fn deleted(&self) -> u32 {
        self.deletes
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1)
    }

    /// A call of upload `id` starts; the guard ends it when dropped. The violation, if any, is
    /// returned with the guard.
    pub fn enter(
        self: &Arc<Self>,
        call: Call,
        id: SnapshotId,
    ) -> (Flight, Option<crate::history::Violation>) {
        let violation = locked(&self.uploads).enter(call, id).err();
        let flight = Flight {
            probe: Arc::clone(self),
            call,
            id,
        };
        (flight, violation)
    }
}

/// A snapshot-store call in flight.
#[derive(Debug)]
pub struct Flight {
    probe: Arc<Probe>,
    call: Call,
    id: SnapshotId,
}

impl Drop for Flight {
    fn drop(&mut self) {
        locked(&self.probe.uploads).exit(self.call, self.id);
    }
}
