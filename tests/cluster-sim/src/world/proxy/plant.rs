//! Planted bugs that alter a Submit or an answer on the way through the proxy.
use super::super::link::Level;
use super::super::record::now_ms;
use super::{Kind, LogRead, Proxy, is_put, key, put_of};
use mds_kafka_broker_storage::producer_ids::BLOCK;
use mds_kafka_broker_storage::values::{
    BrokerValue, FenceValue, TopicValue, decode_counter, encode_counter,
};
use prost::Message as _;
use pulicat_proto::v1::condition;
use pulicat_proto::v1::{self as pb, op, submit_response};
use pulicat_server_sim::harness::EPOCH_MS;
use std::collections::BTreeSet;

/// How old, at most, an answer is that the bug that answers reads of the catalog late gives: less
/// than the time a broker may keep a topic it read.
const LATE_MS: u64 = 1_500;

impl Proxy {
    /// Plants the bugs that alter a Submit.
    pub(super) fn plant(&self, ops: &mut Vec<pb::Op>, kind: Kind) {
        let bugs = self.bugs();
        match kind {
            Kind::Create if bugs.reuse_topic_number => {
                if let Some(put) = ops.first_mut().and_then(put_of)
                    && let Ok(n) = decode_counter(&put.value)
                    && n >= 2
                {
                    put.value = encode_counter(n - 1);
                }
            }
            Kind::Create if bugs.create_ignores_existing_name => {
                if let Some(put) = ops.get_mut(1).and_then(put_of) {
                    put.cond = None;
                }
            }
            Kind::Grow if bugs.shrink_partitions => {
                if let Some(put) = ops.first_mut().and_then(put_of)
                    && let Ok(mut topic) = TopicValue::decode(put.value.as_slice())
                {
                    topic.partitions = 1;
                    put.value = topic.encode_to_vec();
                }
            }
            Kind::Delete if bugs.delete_keeps_name => {
                ops.retain(|o| !key(o).starts_with(b"tn/"));
            }
            Kind::Delete if bugs.drop_deleted_topic_marks => {
                ops.retain(|o| !key(o).starts_with(b"td/"));
            }
            Kind::Job if bugs.forget_dead_files => {
                ops.retain(|o| !(is_put(o) && key(o).starts_with(b"gc/")));
            }
            Kind::Registration(_) if bugs.register_skips_fence => {
                ops.retain(|o| !key(o).starts_with(b"f/"));
            }
            Kind::ProducerIds if bugs.reuse_producer_ids => {
                if let Some(put) = ops.first_mut().and_then(put_of)
                    && let Ok(n) = decode_counter(&put.value)
                {
                    put.value = encode_counter(n.saturating_sub(BLOCK.unsigned_abs()));
                }
            }
            Kind::FileCommit => self.plant_in_commit(ops),
            _ => {}
        }
    }

    /// Plants the bugs that alter a file commit: `put w/, check f/, check pt/, check t/..,
    /// append i`.
    fn plant_in_commit(&self, ops: &mut Vec<pb::Op>) {
        let bugs = self.bugs();
        let exists = |key: &[u8]| pb::Op {
            op: Some(op::Op::Check(pb::Check {
                key: key.to_vec(),
                cond: Some(pb::Condition {
                    kind: Some(condition::Kind::Exists(pb::Exists {})),
                }),
            })),
        };
        if bugs.skip_fence_check && ops.get(1).is_some_and(|o| key(o).starts_with(b"f/")) {
            ops[1] = exists(b"runs");
        }
        if bugs.skip_taken_check && ops.get(2).is_some_and(|o| key(o).starts_with(b"pt/")) {
            ops[2] = exists(b"cluster");
        }
        if bugs.skip_topic_checks {
            ops.retain(|o| !(matches!(o.op, Some(op::Op::Check(_))) && key(o).starts_with(b"t/")));
        }
        let Some(op::Op::Append(append)) = ops.last_mut().and_then(|o| o.op.as_mut()) else {
            return;
        };
        if bugs.count_one_more
            && let Some(first) = append.also.first_mut()
        {
            first.n += 1;
        }
        if bugs.hide_producer_owners {
            append.put_if.clear();
        }
        let added: BTreeSet<Vec<u8>> = append.also.iter().map(|a| a.key.clone()).collect();
        let reset = self.reset_mark(&added);
        if bugs.reset_high_watermark
            && let Some(key) = reset
            && self.chance(10)
        {
            ops.push(pb::Op {
                op: Some(op::Op::Put(pb::Put {
                    key,
                    value: encode_counter(0),
                    cond: None,
                })),
            });
        }
    }

    /// For the bug that answers commits it does not send: an answer as pulicat would give it,
    /// each counter at the count added to it.
    pub(super) fn unsent(ops: &[pb::Op]) -> pb::SubmitResponse {
        let counters = ops.iter().find_map(|o| match &o.op {
            Some(op::Op::Append(append)) => Some(
                [append.n]
                    .into_iter()
                    .chain(append.also.iter().map(|a| a.n))
                    .collect(),
            ),
            _ => None,
        });
        let done = pb::Committed {
            version: Some(pb::Version { pos: 1, idx: 0 }),
            counters: counters.unwrap_or_default(),
        };
        pb::SubmitResponse {
            outcome: Some(submit_response::Outcome::Committed(done)),
        }
    }

    /// For the bug that commits a file twice: the commit again under another transaction id,
    /// without its put of `w/` and without claims. Its outcome is not passed on.
    pub(super) async fn commit_again(&self, ops: &[pb::Op]) {
        let claims = ops
            .iter()
            .any(|o| matches!(&o.op, Some(op::Op::Append(a)) if !a.put_if.is_empty()));
        if claims || ops.len() < 2 {
            return;
        }
        let mut txn_id = [0; 16];
        txn_id[..8].copy_from_slice(&self.next_u64().to_le_bytes());
        txn_id[8..].copy_from_slice(&self.next_u64().to_le_bytes());
        self.note_sent(&txn_id, Kind::FileCommit);
        let request = pb::SubmitRequest {
            txn_id: txn_id.to_vec(),
            ops: ops[1..].to_vec(),
        };
        let _ = self
            .forward(|mut c| async move { c.submit(request).await })
            .await;
    }

    /// Plants the bugs that alter the broker records a scan answers.
    pub(super) fn plant_in_scan(&self, items: &mut Vec<pb::ScanItem>) {
        let bugs = self.bugs();
        if let Some(hidden) = self.hides() {
            let key = format!("b/{}", hidden.0);
            items.retain(|item| item.key != key.as_bytes());
        }
        if !bugs.answer_other_zone && !bugs.fresh_heartbeats {
            return;
        }
        let zones = self.zones();
        for item in items {
            let Ok(mut broker) = BrokerValue::decode(item.value.as_slice()) else {
                continue;
            };
            if bugs.answer_other_zone {
                let next = broker
                    .rack
                    .as_ref()
                    .and_then(|r| zones.iter().position(|z| z == r))
                    .map(|i| zones[(i + 1) % zones.len()].clone());
                broker.rack = next.or(broker.rack);
            }
            if bugs.fresh_heartbeats {
                broker.heartbeat_ms = EPOCH_MS + now_ms();
                item.version = Some(pb::Version {
                    pos: now_ms(),
                    idx: 0,
                });
            }
            item.value = broker.encode_to_vec();
        }
    }

    /// For the bugs that answer old reads of the catalog: the first answer to this read, three
    /// times in ten, or the oldest answer to it of the last [`LATE_MS`], half the time.
    pub(super) fn old_answer<R: prost::Message + Default>(&self, request: &[u8]) -> Option<R> {
        let bugs = self.bugs();
        let old = if bugs.stale_reads && self.chance(30) {
            self.first_answer(request)
        } else if bugs.late_topic_reads && self.chance(50) {
            let since = now_ms().saturating_sub(LATE_MS);
            self.kept_from(request, since)
        } else {
            None
        };
        R::decode(old?.as_slice()).ok()
    }

    pub(super) fn remember(&self, request: Vec<u8>, answer: &impl prost::Message) {
        let bugs = self.bugs();
        if bugs.late_topic_reads {
            self.keep_answer(request.clone(), answer.encode_to_vec(), LATE_MS);
        }
        if bugs.stale_reads {
            self.remember_first(request, answer.encode_to_vec());
        }
    }

    /// For reads of the logs: the answer the bugs or a replica that is behind give in place of a
    /// new one. The bugs answer with the first answer given to the same read; a replica that is
    /// behind with one it gave a while ago.
    pub(super) fn old_log_answer<R: prost::Message + Default>(
        &self,
        request: &[u8],
        read: LogRead,
        level: Level,
    ) -> Option<R> {
        let bugs = self.bugs();
        let first = match (read, level) {
            (LogRead::Bounds, Level::Stale) => bugs.stale_bounds,
            (LogRead::Bounds, Level::Newest) => bugs.old_latest && self.chance(30),
            _ => false,
        };
        if first && let Some(old) = self.first_answer(request) {
            return R::decode(old.as_slice()).ok();
        }
        if !self.lag_behind_current() || level != Level::Stale || !self.chance(60) {
            return None;
        }
        let until = now_ms().saturating_sub(self.rng_range(300, 3_000));
        let old = self.kept_until(request, until)?;
        self.note_old_read();
        R::decode(old.as_slice()).ok()
    }

    /// Notes the answer to a read of the logs, for the bugs and for a replica that is behind to
    /// answer with later.
    pub(super) fn note_log_answer(
        &self,
        request: Vec<u8>,
        read: LogRead,
        level: Level,
        answer: &impl prost::Message,
    ) {
        let bugs = self.bugs();
        let first = match (read, level) {
            (LogRead::Bounds, Level::Stale) => bugs.stale_bounds,
            (LogRead::Bounds, Level::Newest) => bugs.old_latest,
            _ => false,
        };
        if first {
            self.remember_first(request.clone(), answer.encode_to_vec());
        }
        if self.any_lag() && level == Level::Stale {
            self.keep_answer(request, answer.encode_to_vec(), 4_000);
        }
    }

    /// Plants the bugs that alter what a read of `keys` finds.
    pub(super) fn plant_in_states(&self, keys: &[Vec<u8>], states: &mut [pb::KeyState]) {
        let bugs = self.bugs();
        for (key, state) in keys.iter().zip(states.iter_mut()) {
            if bugs.hide_producer_owners && key.starts_with(b"po/") {
                *state = pb::KeyState::default();
            }
            if bugs.fences_look_old
                && key.starts_with(b"f/")
                && let Some(found) = state.found.as_mut()
                && let Ok(mut fence) = FenceValue::decode(found.value.as_slice())
            {
                fence.fenced_ms -= 60_000;
                found.value = fence.encode_to_vec();
            }
        }
        if bugs.rebuild_one_file_short && keys.iter().all(|key| key.starts_with(b"w/")) {
            let seq = |key: &[u8]| {
                let number = key.rsplit(|b| *b == b'/').next();
                number.and_then(|n| std::str::from_utf8(n).ok()?.parse::<u64>().ok())
            };
            let found = keys.iter().zip(states).filter(|(_, s)| s.found.is_some());
            if let Some((_, newest)) = found.max_by_key(|(key, _)| seq(key)) {
                *newest = pb::KeyState::default();
            }
        }
    }

    /// Plants the bug that shortens `retention.ms` in the topic records a scan answers.
    pub(super) fn shorten_retention(items: &mut [pb::ScanItem]) {
        for item in items {
            if let Ok(mut topic) = TopicValue::decode(item.value.as_slice())
                && let Some(limit) = topic.configs.get_mut("retention.ms")
            {
                "500".clone_into(limit);
                item.value = topic.encode_to_vec();
            }
        }
    }

    /// Plants the bugs that alter a read of bounds, which are the count of files and then the end
    /// and the start of each partition: a start that is not told, and an end one record short of
    /// the file records read with it.
    pub(super) fn plant_in_bounds(&self, states: &mut [pb::KeyState], level: Level) {
        if self.bugs().hide_log_starts && level == Level::Stale {
            let starts = states.iter_mut().skip(2).step_by(2);
            starts.for_each(|state| *state = pb::KeyState::default());
        }
        if !self.bugs().bounds_behind_files || !self.chance(20) {
            return;
        }
        for state in states.iter_mut().skip(1).step_by(2) {
            let Some(found) = state.found.as_mut() else {
                continue;
            };
            if let Ok(end) = decode_counter(&found.value)
                && end > 0
            {
                found.value = encode_counter(end - 1);
            }
        }
    }
}
