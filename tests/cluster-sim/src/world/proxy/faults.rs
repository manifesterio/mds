//! Delay, loss, and armed endings on one broker's link to pulicat.
use super::super::link::FORWARD_TIMEOUT;
use super::super::record::Ending;
use super::Proxy;
use pulicat_proto::v1 as pb;
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tonic::Status;

/// How late a file commit reaches pulicat while a broker loses its heartbeats.
const LATE_COMMITS: Duration = Duration::from_secs(4);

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
}
