//! The broker registry in the `cluster` table: which run holds each node id, heartbeats, and
//! fencing.
use crate::keys;
use crate::kv::Consistency::{Linearizable, Stale};
use crate::kv::{Cond, Entry, Kv, StoreError, Submitted, check, corrupt, delete, put};
use crate::values::{BrokerValue, ClusterValue, FenceValue, RunValue};
use crate::values::{decode_counter, encode_counter};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use mds_kafka_broker_core::cluster::{BROKER_DEAD_AFTER, Broker, Cluster, ClusterDefaults};
use mds_kafka_broker_core::ids::{NodeId, RunId, Zone};
use prost::Message as _;
use pulicat_proto::v1::Version;
use std::ops::Range;
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// The layout of the tables, as the first broker writes it.
const LAYOUT_FORMAT: u32 = 1;

/// How often a registration reads the broker record again while it waits, and the pause after a
/// Submit that did not commit.
const REREAD: Duration = Duration::from_millis(500);

/// What a process asks to register.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Registration {
    pub node_id: NodeId,
    pub host: String,
    pub port: u16,
    pub zone: Option<Zone>,
    /// An earlier run of this process that no longer serves. When it still holds the node id, it
    /// is fenced at once instead of waited out.
    pub replaces: Option<RunId>,
}

/// A registered run and the version of its broker record: what keeps a registration alive, and
/// what a fence is checked against.
#[derive(Clone, Debug)]
pub struct Registered {
    /// The run, as last written.
    pub broker: Broker,
    /// The version of the broker record as last written or read; the next write to it is checked
    /// against it.
    pub version: Version,
    /// When the write of `version` was started, by the monotonic clock; no later than the moment
    /// its heartbeat was taken. For a record read by `brokers`, when that read was started.
    pub sent: Instant,
}

/// Why a registration failed.
#[derive(Debug)]
pub enum RegisterError {
    Store(StoreError),
}

/// Why a heartbeat failed.
#[derive(Debug)]
pub enum HeartbeatError {
    /// The broker record is gone or names another run: the run was fenced or its node id was
    /// taken. The caller stops serving and registers a new run.
    Fenced,
    Store(StoreError),
}

/// Why file numbers could not be reserved.
#[derive(Debug)]
pub enum ReserveError {
    /// The run is fenced: it must stop.
    Fenced,
    Store(StoreError),
}

impl From<StoreError> for ReserveError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<StoreError> for RegisterError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<StoreError> for HeartbeatError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

/// The registry of one cluster. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Registry {
    kv: Kv,
}

impl Registry {
    pub fn new(kv: Kv) -> Self {
        Self { kv }
    }

    /// Makes one Submit that puts the cluster record only if it is absent, using `defaults`, then
    /// reads it. Every broker therefore ends with the record the first one wrote.
    pub async fn open_cluster(&self, defaults: ClusterDefaults) -> Result<Cluster, StoreError> {
        let mut id = [0_u8; 16];
        self.kv.random(&mut id);
        let proposed = ClusterValue {
            cluster_id: URL_SAFE_NO_PAD.encode(id),
            layout_format: LAYOUT_FORMAT,
            num_partitions: defaults.num_partitions,
            auto_create: defaults.auto_create,
            created_ms: self.kv.now_ms(),
        };
        let key = keys::cluster();
        self.kv
            .submit(vec![put(
                key.clone(),
                proposed.encode_to_vec(),
                Cond::Absent,
            )])
            .await?;
        let entry = self.kv.get(&key, Linearizable).await?;
        let entry = entry.ok_or_else(|| corrupt(&key, "absent after it was put"))?;
        let value = ClusterValue::decode(entry.value.as_slice()).map_err(|e| corrupt(&key, e))?;
        Ok(value.into_cluster())
    }

    /// Registers a new run for `registration.node_id`.
    ///
    /// Reads the node's broker record and the run counter together (linearizable). While another
    /// run holds the node, it reads again every half second until that run counts as gone: its
    /// heartbeat is the dead-after time old by the wall clock, so that a restart after a crash
    /// need not wait; or its record has not changed for that long by this process's monotonic
    /// clock, so that a heartbeat stamped in the future cannot block a start for ever; or it is
    /// `registration.replaces`. Then one Submit raises the run counter (checked against the version
    /// read, or if absent), puts the run record if absent, puts the broker record (checked against
    /// the version read, or if absent) and puts the old run's fence if absent. Registering and
    /// fencing the previous run are therefore one commit.
    ///
    /// A Submit that aborts, because another broker took the next run number or the record moved,
    /// or whose outcome is unknown, goes back to the read after the same pause. A run this call
    /// did not see commit is another process's run and is waited out like any other, until its
    /// registration heartbeat is the dead-after time old; when the outcome was given up after the
    /// client's retry time, most of that has passed already. A read that fails, a refused Submit
    /// or a corrupt record ends the call with the error.
    pub async fn register(&self, registration: &Registration) -> Result<Registered, RegisterError> {
        let node = registration.node_id;
        let key = keys::broker(node);
        let mut holder: Option<(Version, Instant)> = None;
        loop {
            let sent = Instant::now();
            let pair = [key.clone(), keys::runs()];
            let mut read = self.kv.transact_get(&pair, Linearizable).await?;
            let (runs, held) = (read.pop().flatten(), read.pop().flatten());
            let held = held.map(|e| Ok::<_, StoreError>((broker_of(&e)?, e.version)));
            let held = held.transpose()?;
            let now_ms = self.kv.now_ms();
            if let Some((broker, version)) = &held {
                let since = holder
                    .filter(|(v, _)| v == version)
                    .map_or(sent, |(_, at)| at);
                holder = Some((*version, since));
                let age = Duration::from_millis(now_ms.saturating_sub(broker.heartbeat_ms));
                let gone = Some(broker.run) == registration.replaces
                    || age >= BROKER_DEAD_AFTER
                    || sent.duration_since(since) >= BROKER_DEAD_AFTER;
                if !gone {
                    sleep(REREAD).await;
                    continue;
                }
            }
            let last = runs.as_ref().map(|e| decode_counter(&e.value)).transpose();
            let run = RunId(last.map_err(|e| corrupt(&keys::runs(), e))?.unwrap_or(0) + 1);
            let broker = Broker {
                node_id: node,
                run,
                host: registration.host.clone(),
                port: registration.port,
                zone: registration.zone.clone(),
                heartbeat_ms: now_ms,
            };
            let started = RunValue {
                node_id: node.0,
                host: broker.host.clone(),
                port: u32::from(broker.port),
                started_ms: now_ms,
                reserved: 0,
                collected: 0,
                swept_ms: None,
            };
            let checked = |version: Option<Version>| version.map_or(Cond::Absent, Cond::Version);
            let (counted, record) = (encode_counter(run.0), BrokerValue::from_broker(&broker));
            let mut ops = vec![
                put(keys::runs(), counted, checked(runs.map(|e| e.version))),
                put(keys::run(run), started.encode_to_vec(), Cond::Absent),
                put(
                    key.clone(),
                    record.encode_to_vec(),
                    checked(held.as_ref().map(|h| h.1)),
                ),
            ];
            if let Some((old, _)) = held {
                ops.push(put(keys::fence(old.run), fence(now_ms, node), Cond::Absent));
            }
            match self.kv.submit(ops).await {
                Ok(Submitted::Committed { version, .. }) => {
                    return Ok(Registered {
                        broker,
                        version,
                        sent,
                    });
                }
                Ok(Submitted::Aborted { .. }) | Err(StoreError::OutcomeUnknown) => {
                    sleep(REREAD).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Writes the wall clock's time into the broker record as a new heartbeat, checked against
    /// the version this run last wrote, and keeps the new version in `registered`. The monotonic
    /// clock is read before the wall clock, so that `sent` is no later than the heartbeat.
    ///
    /// A version mismatch alone does not mean the run was fenced: an earlier heartbeat whose
    /// outcome was unknown may have committed and moved the version. On a mismatch the broker
    /// record is read again (linearizable). If it still names this run, its version is adopted
    /// and the heartbeat tried again. Only when the record is gone or names another run is the
    /// answer `Fenced`.
    pub async fn heartbeat(&self, registered: &mut Registered) -> Result<(), HeartbeatError> {
        let sent = Instant::now();
        let broker = Broker {
            heartbeat_ms: self.kv.now_ms(),
            ..registered.broker.clone()
        };
        let key = keys::broker(broker.node_id);
        let record = BrokerValue::from_broker(&broker).encode_to_vec();
        loop {
            let held = Cond::Version(registered.version);
            let ops = vec![put(key.clone(), record.clone(), held)];
            if let Submitted::Committed { version, .. } = self.kv.submit(ops).await? {
                *registered = Registered {
                    broker,
                    version,
                    sent,
                };
                return Ok(());
            }
            if !self.adopt(registered).await? {
                return Err(HeartbeatError::Fenced);
            }
        }
    }

    /// Fences a dead run: one Submit that puts its fence if absent and deletes its broker record
    /// checked against the version read. Several brokers may do this at once; the ones that lose
    /// abort and that is not an error. Idempotent.
    pub async fn fence(&self, dead: &Registered, by: NodeId) -> Result<(), StoreError> {
        let (fence, held) = (fence(self.kv.now_ms(), by), Cond::Version(dead.version));
        let ops = vec![
            put(keys::fence(dead.broker.run), fence, Cond::Absent),
            delete(keys::broker(dead.broker.node_id), held),
        ];
        self.kv.submit(ops).await.map(drop)
    }

    /// Clean shutdown: one Submit that deletes the broker record checked against the version this
    /// run wrote and puts the run's fence if absent, so the node is free at once. On a version
    /// mismatch the record is read again: if it still names this run, the delete is tried again
    /// with its version; otherwise the run was fenced already and there is nothing to remove.
    pub async fn deregister(&self, mut registered: Registered) -> Result<(), StoreError> {
        let Broker { node_id, run, .. } = registered.broker;
        loop {
            let fence = fence(self.kv.now_ms(), node_id);
            let ops = vec![
                delete(keys::broker(node_id), Cond::Version(registered.version)),
                put(keys::fence(run), fence, Cond::Absent),
            ];
            let done = matches!(self.kv.submit(ops).await?, Submitted::Committed { .. });
            if done || !self.adopt(&mut registered).await? {
                return Ok(());
            }
        }
    }

    /// Reserves the next `count` file numbers of `run`, which it may then use for its files: reads
    /// its run record (linearizable), then raises `reserved` by `count` in one Submit checked
    /// against the version read, beside a check that the run is not fenced. Only the run writes
    /// its record, so a Submit whose outcome is unknown is settled by reading it again.
    pub async fn reserve(&self, run: RunId, count: u64) -> Result<Range<u64>, ReserveError> {
        let key = keys::run(run);
        let mut sent: Option<u64> = None;
        loop {
            let Some(entry) = self.kv.get(&key, Linearizable).await? else {
                return Err(ReserveError::Fenced);
            };
            let mut record =
                RunValue::decode(entry.value.as_slice()).map_err(|e| corrupt(&key, e))?;
            let first = record.reserved + 1;
            if sent == Some(record.reserved) {
                return Ok(first - count..first);
            }
            record.reserved = record
                .reserved
                .checked_add(count)
                .ok_or_else(|| corrupt(&key, "no file numbers are left"))?;
            let ops = vec![
                put(
                    key.clone(),
                    record.encode_to_vec(),
                    Cond::Version(entry.version),
                ),
                check(keys::fence(run), Cond::Absent),
            ];
            match self.kv.submit(ops).await {
                Ok(Submitted::Committed { .. }) => return Ok(first..first + count),
                Ok(Submitted::Aborted { failed_op: 1, .. }) => return Err(ReserveError::Fenced),
                Ok(Submitted::Aborted { .. }) | Err(StoreError::OutcomeUnknown) => {
                    sent = Some(record.reserved);
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Every broker record with its version, from a stale scan. It may be a little behind, and
    /// holds the records of dead brokers too.
    pub async fn brokers(&self) -> Result<Vec<Registered>, StoreError> {
        let sent = Instant::now();
        let entries = self.kv.scan_all(keys::BROKERS_PREFIX, Stale).await?;
        let listed = entries.iter().map(|entry| {
            let broker = broker_of(entry)?;
            let version = entry.version;
            Ok(Registered {
                broker,
                version,
                sent,
            })
        });
        listed.collect()
    }

    /// Reads this run's broker record again (linearizable) and, when it still names the run with
    /// another version, takes that version. `false` when the record is gone, names another run, or
    /// has the version already tried.
    async fn adopt(&self, registered: &mut Registered) -> Result<bool, StoreError> {
        let key = keys::broker(registered.broker.node_id);
        let Some(entry) = self.kv.get(&key, Linearizable).await? else {
            return Ok(false);
        };
        let ours = broker_of(&entry)?.run == registered.broker.run;
        let moved = ours && entry.version != registered.version;
        registered.version = entry.version;
        Ok(moved)
    }
}

/// The broker in a broker record, with the node id of its key.
fn broker_of(entry: &Entry) -> Result<Broker, StoreError> {
    let node = keys::broker_node(&entry.key);
    let node = node.ok_or_else(|| corrupt(&entry.key, "the key holds no node id"))?;
    let value = BrokerValue::decode(entry.value.as_slice()).map_err(|e| corrupt(&entry.key, e))?;
    value.into_broker(node).map_err(|e| corrupt(&entry.key, e))
}

/// A fence record, put by `by` at `now_ms`.
fn fence(now_ms: u64, by: NodeId) -> Vec<u8> {
    let fence = FenceValue {
        fenced_ms: now_ms,
        by_node: by.0,
    };
    fence.encode_to_vec()
}
