//! The tonic services. Each method converts the request, hands it to the driver, waits for the
//! answer and converts it back.
use crate::convert::{self, ConvertError};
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

/// Decodes `request` with `decode`, runs it on the replica and encodes the answer with `encode`.
async fn serve<Req, Resp>(
    driver: &Handle,
    request: Request<Req>,
    decode: fn(Req) -> Result<ReplicaRequest, ConvertError>,
    encode: fn(ReplicaResult) -> Result<Resp, Status>,
) -> Result<Response<Resp>, Status> {
    let req = decode(request.into_inner())?;
    let result = driver.call(req).await?;
    Ok(Response::new(encode(result)?))
}

#[tonic::async_trait]
impl pb::kv_server::Kv for KvService {
    async fn submit(
        &self,
        request: Request<pb::SubmitRequest>,
    ) -> Result<Response<pb::SubmitResponse>, Status> {
        serve(
            &self.driver,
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
        serve(
            &self.driver,
            request,
            convert::get_request,
            convert::get_result,
        )
        .await
    }

    async fn transact_get(
        &self,
        request: Request<pb::TransactGetRequest>,
    ) -> Result<Response<pb::TransactGetResponse>, Status> {
        serve(
            &self.driver,
            request,
            convert::transact_get_request,
            convert::transact_get_result,
        )
        .await
    }
}

#[tonic::async_trait]
impl pb::admin_server::Admin for AdminService {
    async fn extend(
        &self,
        request: Request<pb::ExtendRequest>,
    ) -> Result<Response<pb::ExtendResponse>, Status> {
        serve(
            &self.driver,
            request,
            convert::extend_request,
            convert::extend_result,
        )
        .await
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
