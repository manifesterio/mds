//! The tonic services. Each method converts the request, hands it to the driver or to
//! [`PulicatAdmin`], waits for the answer and converts it back. Every request is recorded with
//! its method, result and duration (see [`crate::telemetry::Telemetry::request`]).
use crate::admin::PulicatAdmin;
use crate::convert::{self, ConvertError};
use crate::driver::Handle;
use crate::telemetry::result_name;
use crate::{MAX_REQUESTS_IN_PROGRESS, pb};
use pulicat_core::{ReplicaRequest, ReplicaResult};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};

/// Serves the `Kv` service. Clones share one count of the requests in progress.
#[derive(Clone, Debug)]
pub struct KvService {
    driver: Handle,
    in_progress: Arc<Semaphore>,
}

/// Serves the `Admin` service.
#[derive(Clone, Debug)]
pub struct AdminService {
    admin: PulicatAdmin,
}

impl KvService {
    pub fn new(driver: Handle) -> Self {
        Self {
            driver,
            in_progress: Arc::new(Semaphore::new(MAX_REQUESTS_IN_PROGRESS)),
        }
    }

    /// The request slots, shared by every clone.
    pub fn requests(&self) -> Arc<Semaphore> {
        Arc::clone(&self.in_progress)
    }

    /// Decodes `request` with `decode`, runs it on the replica and encodes the answer with
    /// `encode`, holding one of the server's request slots until the answer is ready. Records it
    /// as a request of `method`.
    async fn serve<Req, Resp>(
        &self,
        method: &'static str,
        request: Request<Req>,
        decode: fn(Req) -> Result<ReplicaRequest, ConvertError>,
        encode: fn(ReplicaResult) -> Result<Resp, Status>,
    ) -> Result<Response<Resp>, Status> {
        let telemetry = self.driver.telemetry();
        let work = async {
            let _slot = self.in_progress.try_acquire().map_err(|_| {
                telemetry.server_limit.increment(1);
                Status::resource_exhausted(
                    "the server has the maximum number of requests in progress",
                )
            })?;
            let req = decode(request.into_inner())?;
            let result = self.driver.call(req).await?;
            Ok::<_, Status>((result_name(&result), Response::new(encode(result)?)))
        };
        telemetry.request(method, work).await
    }
}

impl AdminService {
    pub fn new(admin: PulicatAdmin) -> Self {
        Self { admin }
    }
}

#[tonic::async_trait]
impl pb::kv_server::Kv for KvService {
    async fn submit(
        &self,
        request: Request<pb::SubmitRequest>,
    ) -> Result<Response<pb::SubmitResponse>, Status> {
        self.serve(
            "submit",
            request,
            convert::submit_request,
            convert::submit_result,
        )
        .await
    }

    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetResponse>, Status> {
        self.serve("get", request, convert::get_request, convert::get_result)
            .await
    }

    async fn transact_get(
        &self,
        request: Request<pb::TransactGetRequest>,
    ) -> Result<Response<pb::TransactGetResponse>, Status> {
        self.serve(
            "transact_get",
            request,
            convert::transact_get_request,
            convert::transact_get_result,
        )
        .await
    }

    async fn scan(
        &self,
        request: Request<pb::ScanRequest>,
    ) -> Result<Response<pb::ScanResponse>, Status> {
        self.serve("scan", request, convert::scan_request, convert::scan_result)
            .await
    }
}

#[tonic::async_trait]
impl pb::admin_server::Admin for AdminService {
    async fn extend(
        &self,
        request: Request<pb::ExtendRequest>,
    ) -> Result<Response<pb::ExtendResponse>, Status> {
        let work = async {
            let req = convert::extend_request(request.get_ref().clone())?;
            let result = self.admin.extend(req).await?;
            Ok::<_, Status>(("ok", Response::new(convert::extend_result(result)?)))
        };
        self.admin.telemetry().request("extend", work).await
    }

    async fn snapshot(
        &self,
        _request: Request<pb::SnapshotRequest>,
    ) -> Result<Response<pb::SnapshotResponse>, Status> {
        let work = async { Ok::<_, Status>(("ok", Response::new(self.admin.snapshot().await?))) };
        self.admin.telemetry().request("snapshot", work).await
    }

    async fn trim(
        &self,
        _request: Request<pb::TrimRequest>,
    ) -> Result<Response<pb::TrimResponse>, Status> {
        let work = async { Ok::<_, Status>(("ok", Response::new(self.admin.trim().await?))) };
        self.admin.telemetry().request("trim", work).await
    }
}
