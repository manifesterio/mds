//! What the hosts of one run note as it goes: the clients' calls, every Submit the proxies saw,
//! what pulicat was seen to hold, and what each run did.
use crate::history::{AbortedSubmit, Event, GateClosed, JobFault, Sender};
use mds_kafka_broker_core::ids::{NodeId, RunId};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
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

/// One of the two pulicat tables the brokers use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Table {
    Cluster,
    Groups,
}

/// A broker whose next Submit of a job waits until another broker has made up for it.
#[derive(Debug)]
pub struct Replaced {
    pub host: &'static str,
    /// The keys of the Submit that waits.
    pub keys: BTreeSet<Vec<u8>>,
    /// Whether a job of another broker has changed one of them since.
    pub made_up_for: bool,
}

#[derive(Debug, Default)]
pub struct Records {
    pub events: Vec<Event>,
    /// When a proxy first received each Submit, and on which host, by transaction id.
    pub sent: BTreeMap<[u8; 16], (u64, &'static str)>,
    /// When the plan's faults ended.
    pub healed_ms: Option<u64>,
    /// The answers the proxies of the `groups` table gave to reads of keys a planted bug turns old,
    /// by the bytes of the request, each with when it was given, oldest first.
    pub kept_reads: BTreeMap<Vec<u8>, VecDeque<(u64, Vec<u8>)>>,
    /// Who first sent each Submit to the `groups` table, by transaction id.
    pub group_senders: BTreeMap<[u8; 16], Sender>,
    /// Moments at which pulicat was seen to hold a log of at least this many entries.
    pub seen: Vec<(u64, u64)>,
    /// The same for the `groups` table.
    pub group_seen: Vec<(u64, u64)>,
    /// The Submits of the `groups` table that were answered aborted.
    pub group_aborts: Vec<AbortedSubmit>,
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
    /// The same for a broker's calls to the `groups` table.
    pub group_link_faults: Vec<(NodeId, u64)>,
    /// When a broker's read of the logs was answered with what a replica had held a while before.
    pub old_reads: Vec<(NodeId, u64)>,
    /// Each new high of the bytes of requests a broker process held: node, time, bytes.
    pub held: Vec<(NodeId, u64, u64)>,
    /// Each new high of the bytes of fetched records a broker process held: node, time, bytes.
    pub fetch_held: Vec<(NodeId, u64, u64)>,
    /// When a GET of a broker host met a fault of S3.
    pub read_faults: Vec<(&'static str, u64)>,
    /// Every time through which a gate of a broker host was closed.
    pub gates_closed: Vec<GateClosed>,
    /// The faults that were put on the background jobs.
    pub job_faults: Vec<JobFault>,
    /// The broker that is being replaced in the middle of a pass of its jobs.
    pub replaced: Option<Replaced>,
    /// Each Submit that starts a batch of a background job, of those that only a job sends: the
    /// broker host, and when.
    pub job_submits: Vec<(&'static str, u64)>,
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

    /// Notes that the `groups` table held `len` entries at the current moment.
    pub fn saw_groups(&self, len: u64) {
        self.lock().group_seen.push((now_ms(), len));
    }

    /// Notes a Submit as received now on `host`, unless it was received before. Whether it was not.
    pub fn sent(&self, txn_id: &[u8], host: &'static str) -> bool {
        let Ok(id) = <[u8; 16]>::try_from(txn_id) else {
            return false;
        };
        let sent = &mut self.lock().sent;
        let is_new = !sent.contains_key(&id);
        sent.entry(id).or_insert_with(|| (now_ms(), host));
        is_new
    }

    /// Notes the answer given to a read, and returns the oldest answer given to it in the last
    /// `within_ms`, if that is at least `older_than_ms` old.
    pub fn old_answer(
        &self,
        request: &[u8],
        answer: Vec<u8>,
        within_ms: u64,
        older_than_ms: u64,
    ) -> Option<Vec<u8>> {
        let now = now_ms();
        let mut records = self.lock();
        let kept = records.kept_reads.entry(request.to_vec()).or_default();
        while kept.front().is_some_and(|(at, _)| now > at + within_ms) {
            kept.pop_front();
        }
        let old = kept
            .front()
            .filter(|(at, _)| now >= at + older_than_ms)
            .map(|(_, old)| old.clone());
        kept.push_back((now, answer));
        old
    }

    /// Notes who sends a Submit to the `groups` table, unless it was noted before.
    pub fn group_sent(&self, txn_id: &[u8], sender: Sender) {
        if let Ok(id) = <[u8; 16]>::try_from(txn_id) {
            self.lock().group_senders.entry(id).or_insert(sender);
        }
    }

    /// Notes that a call of broker `node` to a table met a fault now.
    pub fn link_fault(&self, table: Table, node: NodeId) {
        let mut records = self.lock();
        match table {
            Table::Cluster => records.link_faults.push((node, now_ms())),
            Table::Groups => records.group_link_faults.push((node, now_ms())),
        }
    }

    /// Notes that a fault of the jobs of broker `node` started at `from_ms`.
    pub fn job_fault(&self, node: NodeId, from_ms: u64, ended_its_run: bool) {
        self.lock().job_faults.push(JobFault {
            node,
            from_ms,
            until_ms: None,
            ended_its_run,
        });
    }

    /// Notes that the faults of the jobs of `node` of one kind are over at `until_ms`.
    pub fn job_fault_over(&self, node: NodeId, until_ms: u64, ended_its_run: bool) {
        let mut records = self.lock();
        let faults = records.job_faults.iter_mut();
        let on = faults.filter(|f| f.node == node && f.ended_its_run == ended_its_run);
        on.for_each(|fault| {
            fault.until_ms.get_or_insert(until_ms);
        });
    }

    /// Notes that a job of `host` changed `keys`.
    pub fn job_done(&self, host: &'static str, keys: &BTreeSet<Vec<u8>>) {
        if let Some(replaced) = &mut self.lock().replaced
            && replaced.host != host
            && !replaced.keys.is_disjoint(keys)
        {
            replaced.made_up_for = true;
        }
    }

    pub fn run(&self, run: RunId, change: impl FnOnce(&mut RunFacts)) {
        change(self.lock().runs.entry(run).or_default());
    }
}
