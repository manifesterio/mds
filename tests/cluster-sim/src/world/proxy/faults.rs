//! Delay, loss, and armed endings on one broker's link to pulicat.
use super::super::link::FORWARD_TIMEOUT;
use super::super::record::{Ending, Replaced, now_ms};
use super::{Kind, Proxy, is_put, key, keys_of};
use pulicat_proto::v1::{self as pb, submit_response::Outcome};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tonic::Status;

/// How late a file commit reaches pulicat while a broker loses its heartbeats.
const LATE_COMMITS: Duration = Duration::from_secs(4);

/// How long the Submit of a broker that is being replaced waits for another broker to make up for
/// it. The others fence a run about 10 s after its last heartbeat, and then make a pass each 5 s.
const REPLACED_WITHIN_MS: u64 = 25_000;

impl Proxy {
    /// Sends `request` to the current replica after [`LATE_COMMITS`], from a task of its own: once
    /// sent, it reaches pulicat even when the broker no longer waits for it.
    pub(super) async fn late(
        &self,
        request: pb::SubmitRequest,
    ) -> Result<pb::SubmitResponse, Status> {
        self.bump("proxy.late_commits");
        let (at, mut client) = self.upstream_client();
        let sent = tokio::spawn(async move {
            sleep(LATE_COMMITS).await;
            timeout(FORWARD_TIMEOUT, client.submit(request)).await
        });
        match sent.await {
            Ok(Ok(Ok(answer))) => Ok(answer.into_inner()),
            Ok(Ok(Err(status))) => Err(self.failed(at, status)),
            _ => Err(self.failed(at, Status::unavailable("no answer in time"))),
        }
    }

    /// Crashes the broker, keeping the answer of the file commit just applied, if it was armed to.
    pub(super) async fn crash_if_armed(&self) {
        if !self.take_crash_after_commit() {
            return;
        }
        self.fire(Ending::Crash);
        self.bump("commit.then_crashed");
        std::future::pending::<()>().await;
    }

    /// Ends the broker if a registration was armed to, keeping its answer. Whether it did.
    pub(super) async fn armed_registration(&self) -> bool {
        let Some(ending) = self.take_armed() else {
            return false;
        };
        self.fire(ending);
        self.bump(match ending {
            Ending::Crash => "registration.lost_then_crashed",
            Ending::Stop => "registration.lost_then_stopped",
        });
        std::future::pending::<()>().await;
        true
    }

    /// Crashes the broker instead of sending the Submit that takes files off a queue, whose
    /// objects S3 has just deleted, if it was armed to.
    pub(super) async fn crash_after_delete(&self, kind: Kind, ops: &[pb::Op]) {
        let first = ops.first().filter(|op| !is_put(op));
        let collected = kind == Kind::Job && first.is_some_and(|op| key(op).starts_with(b"gc/"));
        if !collected || !self.take_crash_after_delete() {
            return;
        }
        self.recorder.job_fault(self.setup.node, now_ms(), true);
        self.fire(Ending::Crash);
        self.bump("jobs.crashed_after_delete");
        std::future::pending::<()>().await;
    }

    /// Replaces the broker, if it was armed to, as its jobs send `request`. From then on its
    /// heartbeats and registrations fail and what its jobs send is not sent on, so that it ends its
    /// run and the others take over. `request` reaches pulicat once one of them has made up for
    /// it, or [`REPLACED_WITHIN_MS`] later if none does. Then the broker may register again.
    pub(super) async fn replace(
        &self,
        kind: Kind,
        request: &pb::SubmitRequest,
    ) -> Result<(), Status> {
        let host = self.setup.host;
        let replaced = |by: &Option<Replaced>| by.as_ref().is_some_and(|r| r.host == host);
        let is_replaced = replaced(&self.recorder.lock().replaced);
        if is_replaced && matches!(kind, Kind::Heartbeat | Kind::Registration(_)) {
            self.link.fault("jobs.kept_out");
            return Err(Status::unavailable("the broker is being replaced"));
        }
        if is_replaced && kind == Kind::Job {
            std::future::pending::<()>().await;
        }
        if kind != Kind::Job || !self.take_replace_in_pass() {
            return Ok(());
        }
        self.recorder.job_fault(self.setup.node, now_ms(), true);
        self.recorder.lock().replaced = Some(Replaced {
            host,
            keys: keys_of(&request.ops),
            made_up_for: false,
        });
        let (recorder, request) = (self.recorder.clone(), request.clone());
        let (_, mut client) = self.upstream_client();
        // A task of its own, as the run that waits for the answer ends meanwhile.
        tokio::spawn(async move {
            let last_ms = now_ms() + REPLACED_WITHIN_MS;
            let made_up_for = |r: &Option<Replaced>| r.as_ref().is_some_and(|r| r.made_up_for);
            while now_ms() < last_ms && !made_up_for(&recorder.lock().replaced) {
                sleep(Duration::from_millis(50)).await;
            }
            let answer = timeout(FORWARD_TIMEOUT, client.submit(request)).await;
            let outcome = answer.ok().and_then(Result::ok);
            let applied = outcome.and_then(|answer| answer.into_inner().outcome);
            let replaced = recorder.lock().replaced.take();
            recorder.bump(match (made_up_for(&replaced), applied) {
                (false, _) => "jobs.late_submit_not_made_up_for",
                (_, Some(Outcome::Committed(_))) => "jobs.late_submit_applied",
                (_, Some(Outcome::Aborted(_))) => "jobs.late_submit_aborted",
                (_, None) => "jobs.late_submit_lost",
            });
        });
        std::future::pending().await
    }
}
