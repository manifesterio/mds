//! The gRPC proxy between one broker process and the replicas of the `groups` table, on the
//! broker's host. The replicas it forwards to, how it fails over and what faults the plan puts on
//! its link are those of the `cluster` table's proxy (see [`Link`]); beyond that it notes which
//! host sent each Submit and when, what the broker has seen of the table's log, and every Submit
//! that was answered aborted, which the table's own log does not show.
use super::Bugs;
use super::link::{Answers, Lag, Level, Link, level_of, lock};
use super::proxy::Process;
use super::record::{Recorder, now_ms};
use crate::checks::GROUP_SETTLE_MS;
use crate::history::{AbortedSubmit, Sender};
use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_broker_storage::keys::group_member_at;
use mds_kafka_broker_storage::values::{GroupMemberValue, GroupValue, OffsetValue};
use prost::Message;
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_proto::v1::kv_server::Kv;
use pulicat_proto::v1::{self as pb, abort_reason, op, submit_response};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use tokio::time::sleep;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

/// How long the answers to reads are kept for a replica that is behind.
const KEPT_MS: u64 = 4_000;

/// One broker process's proxy to the `groups` table.
#[derive(Debug)]
pub struct GroupProxy {
    host: &'static str,
    node: NodeId,
    bugs: Bugs,
    process: Arc<Mutex<Process>>,
    recorder: Recorder,
    link: Link,
    /// The replicas that are behind.
    lag: Arc<Lag>,
    /// The answers to stale reads from the last seconds, each with when it was given.
    kept: Mutex<BTreeMap<Vec<u8>, Answers>>,
}

impl GroupProxy {
    pub fn new(
        (host, node): (&'static str, NodeId),
        bugs: Bugs,
        process: Arc<Mutex<Process>>,
        recorder: Recorder,
        link: Link,
        lag: Arc<Lag>,
    ) -> Self {
        Self {
            host,
            node,
            bugs,
            process,
            recorder,
            link,
            lag,
            kept: Mutex::default(),
        }
    }

    /// Forwards a read. A replica that is behind answers some stale reads with what it answered a
    /// while ago.
    async fn read<R, F, Fut>(
        &self,
        (request, level, key): (Vec<u8>, Level, &[u8]),
        call: F,
    ) -> Result<R, Status>
    where
        R: Message + Default,
        F: FnOnce(KvClient<Channel>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        if let Some(old) = self.lagged(&request, level) {
            return Ok(old);
        }
        let answer = self.link.forward(call).await?;
        if let Some(old) = self.planted_old(&request, key, &answer) {
            return Ok(old);
        }
        self.keep(request, level, &answer);
        Ok(answer)
    }

    /// For the bugs that answer a read of a group's record or offsets with what the table held a
    /// while ago, as a broker that took the group over from a stale replica would see it.
    fn planted_old<R: Message + Default>(&self, request: &[u8], key: &[u8], new: &R) -> Option<R> {
        let wanted = (self.bugs.old_group_records && key.starts_with(b"g/"))
            || (self.bugs.old_offset_reads && key.starts_with(b"go/"));
        if !wanted {
            return None;
        }
        let old = self
            .recorder
            .old_answer(request, new.encode_to_vec(), 20_000, 500)?;
        self.link
            .chance(70)
            .then(|| R::decode(old.as_slice()).ok())?
    }

    /// For the bug that gives every member a scan returns the shortest session a member may ask
    /// for.
    fn shorten_sessions(&self, prefix: &[u8], answer: &mut pb::ScanResponse) {
        if !self.bugs.short_loaded_sessions || !prefix.starts_with(b"gm/") {
            return;
        }
        for item in &mut answer.items {
            if let Ok(mut member) = GroupMemberValue::decode(item.value.as_slice()) {
                member.session_ms = 1_000;
                item.value = member.encode_to_vec();
            }
        }
    }

    fn lagged<R: Message + Default>(&self, request: &[u8], level: Level) -> Option<R> {
        let behind = self.lag.behind(self.link.current());
        if level != Level::Stale || !behind || !self.link.chance(60) {
            return None;
        }
        let until = now_ms().saturating_sub(self.link.rng().range(300, 3_000));
        let old = {
            let kept = lock(&self.kept);
            let answers = kept.get(request)?;
            answers.iter().rev().find(|(at, _)| *at <= until)?.1.clone()
        };
        self.recorder.bump("groups.lagged_reads");
        R::decode(old.as_slice()).ok()
    }

    fn keep(&self, request: Vec<u8>, level: Level, answer: &impl Message) {
        if level != Level::Stale || !self.lag.any() {
            return;
        }
        let now = now_ms();
        let mut kept = lock(&self.kept);
        let answers = kept.entry(request).or_default();
        answers.push_back((now, answer.encode_to_vec()));
        while answers.front().is_some_and(|(at, _)| now > at + KEPT_MS) {
            answers.pop_front();
        }
    }

    /// Notes a Submit the table answered aborted.
    fn note_aborted(&self, request: &pb::SubmitRequest, failed_op: u32) {
        let mut records = self.recorder.lock();
        let sent_ms = <[u8; 16]>::try_from(request.txn_id.as_slice())
            .ok()
            .and_then(|id| records.sent.get(&id).map(|(at, _)| *at))
            .unwrap_or_else(now_ms);
        records.group_aborts.push(AbortedSubmit {
            host: self.host,
            node: self.node,
            run: lock(&self.process).current,
            fence_first: fence_first(&request.ops),
            sent_ms,
            answered_ms: now_ms(),
            failed_op: usize::try_from(failed_op).unwrap_or(usize::MAX),
            keys: request.ops.iter().map(|o| key(o).to_vec()).collect(),
        });
    }
}

fn key(op: &pb::Op) -> &[u8] {
    match &op.op {
        Some(op::Op::Put(p)) => &p.key,
        Some(op::Op::Delete(d)) => &d.key,
        Some(op::Op::Check(c)) => &c.key,
        Some(op::Op::Append(a)) => &a.key,
        None => &[],
    }
}

/// Whether the first operation checks or deletes the fence of a group.
fn fence_first(ops: &[pb::Op]) -> bool {
    ops.first().is_some_and(|first| {
        matches!(first.op, Some(op::Op::Check(_) | op::Op::Delete(_)))
            && key(first).starts_with(b"ge/")
    })
}

fn is_put(op: &pb::Op, prefix: &[u8]) -> bool {
    matches!(op.op, Some(op::Op::Put(_))) && key(op).starts_with(prefix)
}

fn put_of(op: &mut pb::Op) -> Option<&mut pb::Put> {
    match &mut op.op {
        Some(op::Op::Put(put)) => Some(put),
        _ => None,
    }
}

impl GroupProxy {
    /// Plants the bugs that alter a group's Submit, before it is sent.
    fn plant(&self, ops: &mut Vec<pb::Op>) {
        let bugs = self.bugs;
        let strips_fence = bugs.skip_fence_checks
            || (bugs.unfenced_offset_commits && ops.iter().any(|o| is_put(o, b"go/")));
        if strips_fence && fence_first(ops) && ops.len() > 1 {
            ops.remove(0);
        }
        if bugs.drop_deleted_group_marks {
            ops.retain(|o| !is_put(o, b"gd/"));
        }
        if bugs.keep_old_member_keys {
            ops.retain(|o| {
                !(matches!(o.op, Some(op::Op::Delete(_))) && key(o).starts_with(b"gm/"))
            });
        }
        if bugs.commit_unread_offsets {
            for put in ops
                .iter_mut()
                .filter(|o| is_put(o, b"go/"))
                .filter_map(put_of)
            {
                if let Ok(mut offset) = OffsetValue::decode(put.value.as_slice()) {
                    offset.offset += 1_000_000;
                    put.value = offset.encode_to_vec();
                }
            }
        }
        self.plant_in_members(ops);
    }

    /// Plants the bugs that alter the record and the members of a generation.
    fn plant_in_members(&self, ops: &mut Vec<pb::Op>) {
        let bugs = self.bugs;
        let members: Vec<String> = ops
            .iter()
            .filter(|o| is_put(o, b"gm/"))
            .filter_map(|o| group_member_at(key(o)).map(|(_, id)| id.0))
            .collect();
        if bugs.drop_a_stored_member && members.len() >= 2 {
            let last = ops.iter().rposition(|o| is_put(o, b"gm/"));
            if let Some(last) = last {
                ops.remove(last);
            }
        }
        if bugs.store_a_ghost_member
            && let Some(first) = ops.iter().position(|o| is_put(o, b"gm/"))
            && let Some(op::Op::Put(put)) = &ops[first].op
            && let Ok(mut member) = GroupMemberValue::decode(put.value.as_slice())
        {
            member.instance_id = None;
            let slashes: Vec<usize> = put
                .key
                .iter()
                .enumerate()
                .filter(|(_, b)| **b == b'/')
                .map(|(i, _)| i)
                .collect();
            let mut ghost = put.key[..=slashes[2]].to_vec();
            ghost.extend_from_slice(b"ghost");
            ops.insert(
                first + 1,
                pb::Op {
                    op: Some(op::Op::Put(pb::Put {
                        key: ghost,
                        value: member.encode_to_vec(),
                        cond: None,
                    })),
                },
            );
        }
        if bugs.swap_assignments {
            let mut puts = ops
                .iter_mut()
                .filter(|o| is_put(o, b"gm/"))
                .filter_map(put_of);
            if let (Some(a), Some(b)) = (puts.next(), puts.next())
                && let (Ok(mut x), Ok(mut y)) = (
                    GroupMemberValue::decode(a.value.as_slice()),
                    GroupMemberValue::decode(b.value.as_slice()),
                )
            {
                std::mem::swap(&mut x.assignment, &mut y.assignment);
                a.value = x.encode_to_vec();
                b.value = y.encode_to_vec();
            }
        }
        for put in ops
            .iter_mut()
            .filter(|o| is_put(o, b"g/"))
            .filter_map(put_of)
        {
            let Ok(mut record) = GroupValue::decode(put.value.as_slice()) else {
                continue;
            };
            if bugs.write_lower_generation && record.stable && record.generation >= 3 {
                record.generation -= 2;
            }
            if bugs.write_another_leader && record.stable {
                let other = members.iter().find(|id| **id != record.leader);
                record.leader = other.cloned().unwrap_or_else(|| "nobody".to_owned());
            }
            put.value = record.encode_to_vec();
        }
    }

    /// For the bug that answers a Submit that checks a fence as aborted, without sending it.
    fn unsent(&self, ops: &[pb::Op]) -> Option<pb::SubmitResponse> {
        let deletes_group = matches!(
            ops.first().and_then(|o| o.op.as_ref()),
            Some(op::Op::Delete(_))
        ) && fence_first(ops);
        if self.bugs.ignore_group_deletes && deletes_group {
            let done = pb::Committed {
                version: Some(pb::Version { pos: 1, idx: 0 }),
                counters: Vec::new(),
            };
            return Some(pb::SubmitResponse {
                outcome: Some(submit_response::Outcome::Committed(done)),
            });
        }
        if !self.bugs.abort_unsent_group_submits || !fence_first(ops) || !self.link.chance(12) {
            return None;
        }
        let mismatch = abort_reason::Reason::VersionMismatch(pb::VersionMismatch { actual: None });
        let aborted = pb::Aborted {
            failed_op: 0,
            reason: Some(pb::AbortReason {
                reason: Some(mismatch),
            }),
        };
        Some(pb::SubmitResponse {
            outcome: Some(submit_response::Outcome::Aborted(aborted)),
        })
    }

    /// Notes who sends a Submit.
    fn note_sent(&self, txn_id: &[u8]) {
        self.recorder.sent(txn_id, self.host);
        let run = lock(&self.process).current;
        self.recorder.group_sent(
            txn_id,
            Sender {
                node: self.node,
                run,
            },
        );
    }

    /// Whether a Submit writes the record of a group as stable.
    fn writes_stable_record(ops: &[pb::Op]) -> bool {
        ops.iter()
            .filter(|o| is_put(o, b"g/"))
            .any(|o| match &o.op {
                Some(op::Op::Put(put)) => {
                    GroupValue::decode(put.value.as_slice()).is_ok_and(|r| r.stable)
                }
                _ => false,
            })
    }

    /// For the bug that writes a stable record again, as a new transaction, once it committed.
    async fn repeat(&self, sent: &pb::SubmitRequest) {
        if !self.bugs.repeat_group_writes
            || !Self::writes_stable_record(&sent.ops)
            || !self.link.chance(30)
        {
            return;
        }
        let mut again = sent.clone();
        let mut id = self.link.rng().next_u64().to_be_bytes().to_vec();
        id.extend(self.link.rng().next_u64().to_be_bytes());
        again.txn_id = id;
        self.note_sent(&again.txn_id);
        let copy = again.clone();
        let _ = self
            .link
            .forward(|mut c| async move { c.submit(copy).await })
            .await;
    }

    /// For the bug that never answers a write of a group's record once the heal has settled.
    async fn hang(&self, ops: &[pb::Op]) {
        let healed = self.recorder.lock().healed_ms;
        let settled = healed.is_some_and(|at| now_ms() >= at + GROUP_SETTLE_MS);
        if self.bugs.hang_group_writes_after_heal && settled && Self::writes_stable_record(ops) {
            std::future::pending::<()>().await;
        }
    }
}

#[tonic::async_trait]
impl Kv for GroupProxy {
    async fn submit(
        &self,
        request: Request<pb::SubmitRequest>,
    ) -> Result<Response<pb::SubmitResponse>, Status> {
        let mut request = request.into_inner();
        self.plant(&mut request.ops);
        self.note_sent(&request.txn_id);
        if self.link.faults().slow_commits.load(Ordering::SeqCst) {
            self.recorder.bump("groups.slowed_commits");
            sleep(self.link.millis(2_100, 3_200)).await;
        }
        let sent = request.clone();
        self.hang(&sent.ops).await;
        let answer = match self.unsent(&sent.ops) {
            Some(answer) => answer,
            None => {
                self.link
                    .forward(|mut c| async move { c.submit(request).await })
                    .await?
            }
        };
        match &answer.outcome {
            Some(submit_response::Outcome::Committed(done)) => {
                if let Some(version) = done.version {
                    self.recorder.saw_groups(version.pos + 1);
                }
                self.repeat(&sent).await;
            }
            Some(submit_response::Outcome::Aborted(aborted)) => {
                self.note_aborted(&sent, aborted.failed_op);
            }
            None => {}
        }
        Ok(Response::new(answer))
    }

    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetResponse>, Status> {
        let request = request.into_inner();
        let level = level_of(request.consistency.as_ref());
        let (bytes, key) = (request.encode_to_vec(), request.key.clone());
        let answer = self
            .read(
                (bytes, level, &key),
                |mut c| async move { c.get(request).await },
            )
            .await?;
        self.recorder.saw_groups(answer.at);
        Ok(Response::new(answer))
    }

    async fn transact_get(
        &self,
        request: Request<pb::TransactGetRequest>,
    ) -> Result<Response<pb::TransactGetResponse>, Status> {
        let request = request.into_inner();
        let level = level_of(request.consistency.as_ref());
        let key = request.keys.first().cloned().unwrap_or_default();
        let bytes = request.encode_to_vec();
        let answer = self
            .read((bytes, level, &key), |mut c| async move {
                c.transact_get(request).await
            })
            .await?;
        self.recorder.saw_groups(answer.at);
        Ok(Response::new(answer))
    }

    async fn scan(
        &self,
        request: Request<pb::ScanRequest>,
    ) -> Result<Response<pb::ScanResponse>, Status> {
        let request = request.into_inner();
        let level = level_of(request.consistency.as_ref());
        let (bytes, prefix) = (request.encode_to_vec(), request.prefix.clone());
        let mut answer = self
            .read((bytes, level, &prefix), |mut c| async move {
                c.scan(request).await
            })
            .await?;
        self.recorder.saw_groups(answer.at);
        self.shorten_sessions(&prefix, &mut answer);
        Ok(Response::new(answer))
    }
}
