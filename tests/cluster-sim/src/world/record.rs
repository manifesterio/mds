//! What the hosts of one run note as it goes: the clients' calls, every Submit the proxies saw,
//! what pulicat was seen to hold, and what each run did.
use crate::history::Event;
use mds_kafka_broker_core::ids::{NodeId, RunId};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Simulated milliseconds since the simulation started.
pub fn now_ms() -> u64 {
    let elapsed = turmoil::sim_elapsed().unwrap_or_default();
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

/// What one run did, as the hosts saw it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunFacts {
    pub last_answer_ms: Option<u64>,
    pub last_write_ms: Option<u64>,
}

/// How an armed registration ends the broker that makes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Crash,
    Stop,
}

#[derive(Debug, Default)]
pub struct Records {
    pub events: Vec<Event>,
    /// When a proxy first received each Submit, and on which host, by transaction id.
    pub sent: BTreeMap<[u8; 16], (u64, &'static str)>,
    /// Moments at which pulicat was seen to hold a log of at least this many entries.
    pub seen: Vec<(u64, u64)>,
    pub runs: BTreeMap<RunId, RunFacts>,
    /// The run that took each connection, by the broker host and the client's address.
    pub connections: BTreeMap<(&'static str, SocketAddr), RunId>,
    pub counters: BTreeMap<&'static str, u64>,
    /// Registrations that an armed proxy kept the answer of, not yet acted on.
    pub fired: Vec<(NodeId, Ending)>,
    /// Broker hosts whose process has returned.
    pub exited: Vec<&'static str>,
    /// When a broker's call to pulicat met a fault of the link or of a replica.
    pub link_faults: Vec<(NodeId, u64)>,
    /// Each new high of the bytes of requests a broker process held: node, time, bytes.
    pub held: Vec<(NodeId, u64, u64)>,
    /// Each new high of the bytes of fetched records a broker process held: node, time, bytes.
    pub fetch_held: Vec<(NodeId, u64, u64)>,
    /// When a GET of a broker host met a fault of S3.
    pub read_faults: Vec<(&'static str, u64)>,
    /// Each crash of a broker host: the host, when its process started, and when it crashed.
    pub crashes: Vec<(&'static str, u64, u64)>,
}

/// The notes of one run, shared by every host.
#[derive(Clone, Debug, Default)]
pub struct Recorder(Arc<Mutex<Records>>);

impl Recorder {
    pub fn lock(&self) -> MutexGuard<'_, Records> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn bump(&self, name: &'static str) {
        *self.lock().counters.entry(name).or_default() += 1;
    }

    /// Notes that pulicat held `len` entries at the current moment.
    pub fn saw(&self, len: u64) {
        self.lock().seen.push((now_ms(), len));
    }

    /// Notes a Submit as received now on `host`, unless it was received before.
    pub fn sent(&self, txn_id: &[u8], host: &'static str) {
        if let Ok(id) = <[u8; 16]>::try_from(txn_id) {
            self.lock()
                .sent
                .entry(id)
                .or_insert_with(|| (now_ms(), host));
        }
    }

    /// Notes that a call of broker `node` to pulicat met a fault now.
    pub fn link_fault(&self, node: NodeId) {
        self.lock().link_faults.push((node, now_ms()));
    }

    pub fn run(&self, run: RunId, change: impl FnOnce(&mut RunFacts)) {
        change(self.lock().runs.entry(run).or_default());
    }
}
