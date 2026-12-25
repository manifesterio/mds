//! A client host's calls to the servers, each recorded in the world's history.
use super::{
    ADMIN_PORT, ATTEMPT_TIMEOUT, ATTEMPTS, AdminCall, Answered, CLIENT_PORT, PATIENT_ATTEMPTS,
    RETRY_PAUSE, Step, World, abort_info, broken, first_also_index, now_ms, version_of, within,
};
use crate::history::{Cond, Event, Outcome, PageItem, ScanAsk, ScanFrom, Write};
use crate::net::channel;
use pulicat_server::pb;
use pulicat_server::pb::admin_client::AdminClient;
use pulicat_server::pb::kv_client::KvClient;
use pulicat_sim::{Rng, sub_seed};
use std::collections::BTreeMap;
use std::future::Future;
use tonic::Status;
use tonic::transport::Channel;

/// A client: one host's calls to the servers, each recorded in the world's history.
#[derive(Debug)]
pub struct Client {
    index: usize,
    servers: Vec<&'static str>,
    /// The server the next attempt goes to, unless the client moves on.
    current: usize,
    kv: Vec<KvClient<Channel>>,
    admin: Vec<AdminClient<Channel>>,
    world: World,
    rng: Rng,
    /// The latest version of each key this client saw, and the value written under it.
    seen: BTreeMap<String, (u64, u32, Vec<u8>)>,
    /// The highest log position this client was told about.
    high: u64,
    /// Sends every attempt to this server while set.
    pinned: Option<usize>,
}

impl Client {
    /// A client of `server` that is number `index` in its run.
    pub fn new(world: &World, index: usize, server: &'static str) -> Self {
        Self::of(world, index, vec![server])
    }

    /// A client that sends each attempt to one of `servers`.
    pub fn of(world: &World, index: usize, servers: Vec<&'static str>) -> Self {
        Self {
            index,
            kv: servers
                .iter()
                .map(|s| KvClient::new(channel(s, CLIENT_PORT)))
                .collect(),
            admin: servers
                .iter()
                .map(|s| AdminClient::new(channel(s, ADMIN_PORT)))
                .collect(),
            servers,
            current: 0,
            world: world.clone(),
            rng: Rng::new(sub_seed(sub_seed(world.seed ^ 0xc11e) ^ index as u64)),
            seen: BTreeMap::new(),
            high: 0,
            pinned: None,
        }
    }

    /// Sends every attempt to server number `server`, or lets the client choose again.
    pub fn pin(&mut self, server: Option<usize>) {
        self.pinned = server;
    }

    pub fn index(&self) -> usize {
        self.index
    }

    pub fn server(&self) -> &'static str {
        self.servers.get(self.current).copied().unwrap_or_default()
    }

    /// A number below `n` from the client's own random stream.
    pub fn below(&mut self, n: u64) -> u64 {
        self.rng.below(n)
    }

    /// The highest log position this client knows holds an entry.
    pub fn high(&self) -> u64 {
        self.high
    }

    /// A condition on the version of `key` this client last saw, if it saw one.
    pub fn version_of(&self, key: &str) -> Option<Cond> {
        self.seen.get(key).map(|(pos, idx, value)| Cond::Version {
            pos: *pos,
            idx: *idx,
            written: value.clone(),
        })
    }

    /// Sends the next attempt to a server: usually the last one, sometimes another.
    fn pick(&mut self) -> usize {
        if let Some(server) = self.pinned {
            self.current = server;
            return server;
        }
        let count = self.servers.len() as u64;
        if count > 1 && self.rng.chance(500_000) {
            self.current = usize::try_from(self.rng.below(count)).unwrap_or(0);
        }
        self.current
    }

    /// Opens new connections to `server`: the old ones may be stuck behind a partition.
    fn reconnect(&mut self, server: usize) {
        if let Some(name) = self.servers.get(server) {
            if let Some(kv) = self.kv.get_mut(server) {
                *kv = KvClient::new(channel(name, CLIENT_PORT));
            }
            if let Some(admin) = self.admin.get_mut(server) {
                *admin = AdminClient::new(channel(name, ADMIN_PORT));
            }
        }
    }

    /// Calls `send` until a server answers with something other than a broken connection or an
    /// unavailable server, or the attempts run out. An attempt that gets no answer in time is
    /// dropped and the next one starts on a new connection.
    async fn attempts<T, Fut>(
        &mut self,
        patient: bool,
        mut send: impl FnMut(KvClient<Channel>, u32) -> Fut,
    ) -> Answered<T>
    where
        Fut: Future<Output = Result<T, Status>>,
    {
        let limit = if patient { PATIENT_ATTEMPTS } else { ATTEMPTS };
        let mut tries = 0;
        for attempt in 0..limit {
            tries = attempt + 1;
            if attempt > 0 {
                self.world.counters().bump("client.retries");
                tokio::time::sleep(RETRY_PAUSE).await;
            }
            let at = self.pick();
            let Some(kv) = self.kv.get(at).cloned() else {
                break;
            };
            let server = self.servers.get(at).copied().unwrap_or_default();
            match tokio::time::timeout(ATTEMPT_TIMEOUT, send(kv, attempt)).await {
                Err(_) => {
                    self.world.counters().bump("client.timeouts");
                    self.reconnect(at);
                }
                Ok(Err(status)) if broken(status.code()) => {}
                Ok(done) => {
                    return Answered {
                        result: Some(done),
                        server,
                        tries,
                    };
                }
            }
        }
        Answered {
            result: None,
            server: self.server(),
            tries,
        }
    }

    fn record(&self, event: Event) -> Outcome {
        let outcome = event.outcome.clone();
        self.world.push_event(event);
        outcome
    }

    fn event(&self, op: &'static str, key: &str, start_ms: u64, outcome: Outcome) -> Event {
        Event {
            client: self.index,
            op,
            keys: if key.is_empty() {
                Vec::new()
            } else {
                vec![key.to_owned()]
            },
            start_ms,
            end_ms: now_ms(),
            outcome,
            write: None,
            floor: None,
            txn_ids: Vec::new(),
            server: "",
            sent: Vec::new(),
            counters: Vec::new(),
            scan: None,
            attempts: 0,
        }
    }

    fn fresh_txn_id(rng: &mut Rng) -> [u8; 16] {
        let mut id = [0; 16];
        id[..8].copy_from_slice(&rng.next_u64().to_le_bytes());
        id[8..].copy_from_slice(&rng.next_u64().to_le_bytes());
        id
    }

    /// Writes `value` under `key`, retrying with one transaction id while the server does not
    /// answer. If it never does, the outcome is `Unknown`: the put may or may not have happened.
    pub async fn put(&mut self, key: &str, value: &[u8], cond: Cond) -> Outcome {
        let start = now_ms();
        let kind = match &cond {
            Cond::None => None,
            Cond::NotExists => Some(pb::condition::Kind::NotExists(pb::NotExists {})),
            Cond::Exists => Some(pb::condition::Kind::Exists(pb::Exists {})),
            Cond::Version { pos, idx, .. } => Some(pb::condition::Kind::VersionEq(pb::Version {
                pos: *pos,
                idx: *idx,
            })),
        };
        let put = pb::Put {
            key: key.as_bytes().to_vec(),
            value: value.to_vec(),
            cond: kind.map(|kind| pb::Condition { kind: Some(kind) }),
        };
        let new_id_on_retry = self.world.bugs().retry_new_txn_id;
        let mut ids_rng = Rng::new(self.rng.next_u64());
        let mut txn_ids = vec![Self::fresh_txn_id(&mut ids_rng)];
        let answered = self
            .attempts(false, |mut kv, attempt| {
                if attempt > 0 && new_id_on_retry {
                    txn_ids.push(Self::fresh_txn_id(&mut ids_rng));
                }
                let request = pb::SubmitRequest {
                    txn_id: txn_ids.last().copied().unwrap_or_default().to_vec(),
                    ops: vec![pb::Op {
                        op: Some(pb::op::Op::Put(put.clone())),
                    }],
                };
                async move { kv.submit(request).await }
            })
            .await;
        let outcome = match answered.result.map(|r| r.map(|r| r.into_inner().outcome)) {
            Some(Ok(Some(pb::submit_response::Outcome::Committed(c)))) => {
                let (pos, idx) = version_of(c.version).unwrap_or_default();
                self.high = self.high.max(pos);
                self.seen.insert(key.to_owned(), (pos, idx, value.to_vec()));
                Outcome::Committed { pos, idx }
            }
            Some(Ok(Some(pb::submit_response::Outcome::Aborted(a)))) => {
                Outcome::Aborted(abort_info(a))
            }
            Some(Ok(None)) => Outcome::Failed("empty".to_owned()),
            Some(Err(status)) => Outcome::Failed(format!("{:?}", status.code())),
            None => {
                self.world.counters().bump("client.unknown_outcomes");
                Outcome::Unknown
            }
        };
        let mut event = self.event("put", key, start, outcome);
        event.write = Some(Write {
            value: value.to_vec(),
            cond,
        });
        event.txn_ids = txn_ids;
        event.server = answered.server;
        self.record(event)
    }

    /// Submits `steps` as one transaction, retrying with one transaction id while the server
    /// does not answer. If it never does, the outcome is `Unknown`.
    pub async fn submit(&mut self, steps: &[Step<'_>]) -> Outcome {
        let start = now_ms();
        let ops: Vec<pb::Op> = steps.iter().map(Step::op).collect();
        let new_id_on_retry = self.world.bugs().retry_new_txn_id;
        let mut ids_rng = Rng::new(self.rng.next_u64());
        let mut txn_ids = vec![Self::fresh_txn_id(&mut ids_rng)];
        let answered = self
            .attempts(false, |mut kv, attempt| {
                if attempt > 0 && new_id_on_retry {
                    txn_ids.push(Self::fresh_txn_id(&mut ids_rng));
                }
                let request = pb::SubmitRequest {
                    txn_id: txn_ids.last().copied().unwrap_or_default().to_vec(),
                    ops: ops.clone(),
                };
                async move { kv.submit(request).await }
            })
            .await;
        let mut counters = Vec::new();
        let outcome = match answered.result.map(|r| r.map(|r| r.into_inner().outcome)) {
            Some(Ok(Some(pb::submit_response::Outcome::Committed(c)))) => {
                let (pos, idx) = version_of(c.version).unwrap_or_default();
                self.high = self.high.max(pos);
                counters = c.counters;
                if self.world.bugs().counter_off(self.world.seed)
                    && let Some(first) = counters.first_mut()
                {
                    *first = first.wrapping_add(1);
                    self.world.counters().bump("bug.append_counter_off");
                }
                if self.world.bugs().also_off(self.world.seed)
                    && let Some(at) = first_also_index(steps)
                    && let Some(counter) = counters.get_mut(at)
                {
                    *counter = counter.wrapping_add(1);
                    self.world.counters().bump("bug.also_counter_off");
                }
                Outcome::Committed { pos, idx }
            }
            Some(Ok(Some(pb::submit_response::Outcome::Aborted(a)))) => {
                Outcome::Aborted(abort_info(a))
            }
            Some(Ok(None)) => Outcome::Failed("empty".to_owned()),
            Some(Err(status)) => Outcome::Failed(format!("{:?}", status.code())),
            None => {
                self.world.counters().bump("client.unknown_outcomes");
                Outcome::Unknown
            }
        };
        let mut event = self.event("txn", "", start, outcome);
        event.sent = steps.iter().map(Step::sent).collect();
        event.counters = counters;
        event.txn_ids = txn_ids;
        event.server = answered.server;
        event.attempts = answered.tries;
        self.record(event)
    }

    /// Reads one page of the keys under a prefix, as asked in `ask`, at the consistency `level`.
    /// With `patient`, keeps trying until a server answers.
    pub async fn scan(
        &mut self,
        ask: &ScanAsk,
        level: pb::read_consistency::Level,
        patient: bool,
    ) -> Outcome {
        let start = now_ms();
        let request = pb::ScanRequest {
            prefix: ask.prefix.clone(),
            start: ask.start.as_ref().map(|from| match from {
                ScanFrom::From(key) => pb::scan_request::Start::From(key.clone()),
                ScanFrom::After(key) => pb::scan_request::Start::After(key.clone()),
            }),
            limit: ask.limit,
            consistency: Some(pb::ReadConsistency { level: Some(level) }),
        };
        let answered = self
            .attempts(patient, |mut kv, _| {
                let request = request.clone();
                async move { kv.scan(request).await }
            })
            .await;
        let outcome = match answered.result {
            Some(Ok(response)) => {
                let response = response.into_inner();
                self.high = self.high.max(response.at.saturating_sub(1));
                let mut items: Vec<PageItem> = response
                    .items
                    .into_iter()
                    .map(|item| {
                        let version = version_of(item.version).unwrap_or_default();
                        (item.key, version, item.value)
                    })
                    .collect();
                if self.world.bugs().scan_drop(self.world.seed) && !items.is_empty() {
                    items.remove(0);
                    self.world.counters().bump("bug.scan_item_dropped");
                }
                if let Some(started) = self.world.start_of(answered.server) {
                    if started.incarnation > 0 {
                        self.world.counters().bump("scans.after_restart");
                    }
                    if started.incarnation > 0 && started.snapshot {
                        self.world.counters().bump("scans.after_snapshot_load");
                    }
                }
                Outcome::Page {
                    at: response.at,
                    items,
                    cursor: response.cursor,
                }
            }
            Some(Err(status)) => Outcome::Failed(format!("{:?}", status.code())),
            None => Outcome::Failed("gave up".to_owned()),
        };
        let op = match level {
            pb::read_consistency::Level::Stale(_) => "scan_stale",
            pb::read_consistency::Level::Linearizable(_) => "scan_linearizable",
            pb::read_consistency::Level::AtLeast(_) => "scan_at_least",
        };
        let mut event = self.event(op, "", start, outcome);
        if let pb::read_consistency::Level::AtLeast(floor) = level {
            event.floor = Some(floor);
        }
        event.scan = Some(ask.clone());
        event.server = answered.server;
        event.attempts = answered.tries;
        self.record(event)
    }

    async fn read(
        &mut self,
        op: &'static str,
        key: &str,
        level: pb::read_consistency::Level,
        patient: bool,
    ) -> Outcome {
        let start = now_ms();
        let request = pb::GetRequest {
            key: key.as_bytes().to_vec(),
            consistency: Some(pb::ReadConsistency { level: Some(level) }),
        };
        let answered = self
            .attempts(patient, |mut kv, _| {
                let request = request.clone();
                async move { kv.get(request).await }
            })
            .await;
        let outcome = match answered.result {
            Some(Ok(response)) => {
                let response = response.into_inner();
                self.high = self.high.max(response.at.saturating_sub(1));
                let found = response.state.and_then(|s| s.found);
                let version = found.as_ref().and_then(|f| version_of(f.version));
                if let (Some((pos, idx)), Some(found)) = (version, &found) {
                    self.seen
                        .insert(key.to_owned(), (pos, idx, found.value.clone()));
                } else {
                    self.seen.remove(key);
                }
                Outcome::Value {
                    at: response.at,
                    version,
                    value: found.map(|f| f.value),
                }
            }
            Some(Err(status)) => Outcome::Failed(format!("{:?}", status.code())),
            None => Outcome::Failed("gave up".to_owned()),
        };
        let mut event = self.event(op, key, start, outcome);
        if let pb::read_consistency::Level::AtLeast(floor) = level {
            event.floor = Some(floor);
        }
        event.server = answered.server;
        self.record(event)
    }

    /// A read that sees every write committed before it started.
    pub async fn get_linearizable(&mut self, key: &str) -> Outcome {
        let level = pb::read_consistency::Level::Linearizable(pb::Linearizable {});
        self.read("get_linearizable", key, level, false).await
    }

    /// Like [`Client::get_linearizable`], but keeps trying until a server answers.
    pub async fn get_linearizable_patiently(&mut self, key: &str) -> Outcome {
        let level = pb::read_consistency::Level::Linearizable(pb::Linearizable {});
        self.read("get_linearizable", key, level, true).await
    }

    /// A read that reflects at least log position `pos`.
    pub async fn get_at_least(&mut self, key: &str, pos: u64) -> Outcome {
        let level = pb::read_consistency::Level::AtLeast(pos);
        self.read("get_at_least", key, level, false).await
    }

    /// Asks the server the client last used for a snapshot.
    pub async fn snapshot(&mut self) -> Outcome {
        let server = self.current;
        self.admin(server, AdminCall::Snapshot).await
    }

    /// Does the admin call `call` on server number `server`, once, and waits at most
    /// [`ADMIN_TIMEOUT`] for the answer.
    pub async fn admin(&mut self, server: usize, call: AdminCall) -> Outcome {
        let start = now_ms();
        let name = self.servers.get(server).copied().unwrap_or_default();
        let Some(mut admin) = self.admin.get(server).cloned() else {
            return Outcome::Failed("no such server".to_owned());
        };
        let (op, outcome) = match call {
            AdminCall::Snapshot => {
                let done = within(admin.snapshot(pb::SnapshotRequest {})).await;
                let names = ("snapshots.done", "snapshots.failed");
                (
                    "snapshot",
                    self.admin_outcome(server, names, done.map(|r| r.map(|_| ()))),
                )
            }
            AdminCall::Trim => {
                let done = within(admin.trim(pb::TrimRequest {})).await;
                if let Ok(Ok(response)) = &done {
                    for item in &response.get_ref().deleted {
                        let name = match item.item {
                            Some(pb::garbage_item::Item::Loglet(_)) => "trims.loglets_deleted",
                            _ => "trims.snapshots_deleted",
                        };
                        self.world.counters().bump(name);
                    }
                }
                let names = ("trims.done", "trims.failed");
                (
                    "trim",
                    self.admin_outcome(server, names, done.map(|r| r.map(|_| ()))),
                )
            }
            AdminCall::Extend { table, stale } => {
                let request = self.extend_request(table, stale);
                let done = within(admin.extend(request)).await;
                let names = ("extends.done", "extends.failed");
                (
                    "extend",
                    self.admin_outcome(server, names, done.map(|r| r.map(|_| ()))),
                )
            }
        };
        let mut event = self.event(op, "", start, outcome);
        event.server = name;
        self.record(event)
    }

    /// The loglet after the chain's tail (or, when `stale`, before it) is the one an extend
    /// asks to extend; the new loglet is in one of a few tables.
    fn extend_request(&self, table: u8, stale: bool) -> pb::ExtendRequest {
        let tail = self
            .world
            .meta()
            .peek(&pulicat_core::chain_key())
            .and_then(|s| pulicat_core::StoredChain::from_stored(&s).ok())
            .map_or(1, |c| c.chain().tail().loglet().get());
        let after = if stale {
            tail.saturating_sub(1).max(1)
        } else {
            tail
        };
        let table = format!("loglet-{}", char::from(b'a' + table % 4));
        pb::ExtendRequest {
            after,
            new: Some(pb::LogletConfig {
                backend: Some(pb::loglet_config::Backend::Dynamo(pb::DynamoLoglet {
                    table,
                })),
            }),
        }
    }

    /// Counts how an admin call ended under `names` (done, failed) and says it in the history.
    fn admin_outcome<T>(
        &mut self,
        server: usize,
        names: (&'static str, &'static str),
        done: Result<Result<T, Status>, tokio::time::error::Elapsed>,
    ) -> Outcome {
        let outcome = match done {
            Ok(Ok(_)) => Outcome::Done,
            Ok(Err(status)) => Outcome::Failed(format!("{:?}", status.code())),
            Err(_) => {
                self.reconnect(server);
                Outcome::Failed("timeout".to_owned())
            }
        };
        self.world.counters().bump(if outcome == Outcome::Done {
            names.0
        } else {
            names.1
        });
        outcome
    }
}
