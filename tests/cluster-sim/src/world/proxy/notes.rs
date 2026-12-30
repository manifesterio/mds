//! What the proxy notes about Submits, registrations, and aborted file commits.
use super::super::record::now_ms;
use super::{Kind, Proxy};
use pulicat_proto::v1 as pb;

impl Proxy {
    /// What a Submit of `kind` changes in what the proxy knows, before it is sent.
    pub(super) fn note_submit(&self, txn_id: &[u8], kind: Kind) {
        self.note_sent(txn_id, kind);
        let now = now_ms();
        self.with_process(|process| {
            match kind {
                Kind::Registration(_) => {
                    let waited = process.registering.is_some_and(|(_, reads)| reads > 1);
                    if waited {
                        self.bump("registration.waited");
                        if self.duplicate() {
                            self.bump("duplicate.waited");
                        }
                    }
                }
                Kind::Deregistration => {}
                _ => {
                    if let Some(run) = process.current {
                        self.note_run_write(run, now);
                    }
                }
            }
            if matches!(kind, Kind::Registration(_)) {
                process.registering.get_or_insert((now, 0));
            }
        });
    }

    /// Counts a file commit sent again after its last one aborted.
    pub(super) fn note_file_commit(&self, ops: &[pb::Op]) {
        let file = ops.first().map(super::key).unwrap_or_default();
        if let Some(path) = self.take_abort_path(file) {
            self.bump(path);
        }
    }

    /// Notes why a file commit aborted: another run took one of its producers, or one of its
    /// topics is gone.
    pub(super) fn note_aborted_commit(&self, ops: &[pb::Op], failed: usize) {
        let Some(failed) = ops.get(failed).map(super::key) else {
            return;
        };
        let path = if failed.starts_with(b"pt/") {
            "commit.repeated_after_producer_moved"
        } else if failed.starts_with(b"t/") {
            "commit.repeated_without_deleted_topic"
        } else {
            return;
        };
        let file = ops.first().map(super::key).unwrap_or_default().to_vec();
        self.remember_abort(file, path);
    }

    /// What a committed Submit of `kind` changes in what the proxy knows, once its answer is
    /// passed on to the broker.
    pub(super) fn note_committed(&self, txn_id: &[u8], kind: Kind) {
        let sent = self.sent_at(txn_id).unwrap_or_else(now_ms);
        self.with_process(|process| match kind {
            Kind::Registration(run) => {
                self.note_registered();
                let started = process.registering.take().map_or(sent, |(at, _)| at);
                process.current = Some(run);
                process.last_beat_ms = started;
            }
            Kind::Heartbeat => process.last_beat_ms = process.last_beat_ms.max(sent),
            _ => {}
        });
    }

    /// Notes a read of the registry by a registration: the first one ends the run before it.
    pub(super) fn note_registry_read(&self, keys: &[Vec<u8>]) {
        let registry = keys.len() == 2 && keys[1] == b"runs" && keys[0].starts_with(b"b/");
        if !registry {
            return;
        }
        let now = now_ms();
        self.with_process(|process| {
            if process.registering.is_none() && process.current.is_some() {
                let limit = process.last_beat_ms + 9_000;
                self.bump(if now + 10 >= limit {
                    "run.ended_by_limit"
                } else {
                    "run.ended_early"
                });
            }
            let reads = process.registering.map_or(0, |(_, n)| n) + 1;
            process.registering = Some((now, reads));
        });
    }
}
