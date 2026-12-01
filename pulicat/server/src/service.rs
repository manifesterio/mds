//! The tonic services. Each method converts the request, hands it to the driver, waits for the
//! answer and converts it back.
use crate::convert::ConvertError;
use crate::driver::Handle;
use crate::pb;
use pulicat_core::{ReplicaRequest, ReplicaResult};
use tonic::{Request, Response, Status};

/// Serves the `Kv` service.
#[derive(Clone, Debug)]
pub struct KvService {
    driver: Handle,
}

/// Serves the `Admin` service.
#[derive(Clone, Debug)]
pub struct AdminService {
    driver: Handle,
}

impl KvService {
    pub fn new(driver: Handle) -> Self {
        Self { driver }
    }
}

impl AdminService {
    pub fn new(driver: Handle) -> Self {
        Self { driver }
    }
}

/// Decodes `request`, runs it on the replica and encodes the answer.
async fn serve<Req, Resp>(driver: &Handle, request: Request<Req>) -> Result<Response<Resp>, Status>
where
    ReplicaRequest: TryFrom<Req, Error = ConvertError>,
    Resp: TryFrom<ReplicaResult, Error = Status>,
{
    let req = ReplicaRequest::try_from(request.into_inner())?;
    let result = driver.call(req).await?;
    Ok(Response::new(Resp::try_from(result)?))
}

#[tonic::async_trait]
impl pb::kv_server::Kv for KvService {
    async fn submit(
        &self,
        request: Request<pb::SubmitRequest>,
    ) -> Result<Response<pb::SubmitResponse>, Status> {
        serve(&self.driver, request).await
    }

    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetResponse>, Status> {
        serve(&self.driver, request).await
    }

    async fn transact_get(
        &self,
        request: Request<pb::TransactGetRequest>,
    ) -> Result<Response<pb::TransactGetResponse>, Status> {
        serve(&self.driver, request).await
    }
}

#[tonic::async_trait]
impl pb::admin_server::Admin for AdminService {
    async fn extend(
        &self,
        request: Request<pb::ExtendRequest>,
    ) -> Result<Response<pb::ExtendResponse>, Status> {
        serve(&self.driver, request).await
    }

    async fn snapshot(
        &self,
        _request: Request<pb::SnapshotRequest>,
    ) -> Result<Response<pb::SnapshotResponse>, Status> {
        Err(Status::unimplemented("snapshots are not implemented yet"))
    }

    async fn trim(
        &self,
        _request: Request<pb::TrimRequest>,
    ) -> Result<Response<pb::TrimResponse>, Status> {
        Err(Status::unimplemented("trimming is not implemented yet"))
    }
}
