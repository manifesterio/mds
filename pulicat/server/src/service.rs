//! The tonic services. Each method converts the request, hands it to the driver or to
//! [`PulicatAdmin`], waits for the answer and converts it back.
use crate::admin::PulicatAdmin;
use crate::convert::{self, ConvertError};
use crate::driver::Handle;
use crate::pb;
use pulicat_core::{MAX_QUEUED_TXNS, ReplicaRequest, ReplicaResult};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};

/// The most `Kv` requests the server has in progress across all its connections. A request over
/// it is refused at once with `RESOURCE_EXHAUSTED`. It stays below the core's queue of
/// transactions: a deeper queue only holds requests whose callers time out before their turn, and
/// the server then spends its work on answers nobody waits for.
pub const MAX_REQUESTS_IN_PROGRESS: usize = 1024;
const _: () = assert!(MAX_REQUESTS_IN_PROGRESS < MAX_QUEUED_TXNS);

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

    /// Decodes `request` with `decode`, runs it on the replica and encodes the answer with
    /// `encode`, holding one of the server's request slots until the answer is ready.
    async fn serve<Req, Resp>(
        &self,
        request: Request<Req>,
        decode: fn(Req) -> Result<ReplicaRequest, ConvertError>,
        encode: fn(ReplicaResult) -> Result<Resp, Status>,
    ) -> Result<Response<Resp>, Status> {
        let _slot = self.in_progress.try_acquire().map_err(|_| {
            Status::resource_exhausted("the server has the maximum number of requests in progress")
        })?;
        let req = decode(request.into_inner())?;
        let result = self.driver.call(req).await?;
        Ok(Response::new(encode(result)?))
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
        self.serve(request, convert::submit_request, convert::submit_result)
            .await
    }

    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetResponse>, Status> {
        self.serve(request, convert::get_request, convert::get_result)
            .await
    }

    async fn transact_get(
        &self,
        request: Request<pb::TransactGetRequest>,
    ) -> Result<Response<pb::TransactGetResponse>, Status> {
        self.serve(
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
        self.serve(request, convert::scan_request, convert::scan_result)
            .await
    }
}

#[tonic::async_trait]
impl pb::admin_server::Admin for AdminService {
    async fn extend(
        &self,
        request: Request<pb::ExtendRequest>,
    ) -> Result<Response<pb::ExtendResponse>, Status> {
        let req = convert::extend_request(request.get_ref().clone())?;
        let result = self.admin.extend(req).await?;
        Ok(Response::new(convert::extend_result(result)?))
    }

    async fn snapshot(
        &self,
        _request: Request<pb::SnapshotRequest>,
    ) -> Result<Response<pb::SnapshotResponse>, Status> {
        Ok(Response::new(self.admin.snapshot().await?))
    }

    async fn trim(
        &self,
        _request: Request<pb::TrimRequest>,
    ) -> Result<Response<pb::TrimResponse>, Status> {
        Ok(Response::new(self.admin.trim().await?))
    }
}
