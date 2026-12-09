//! The tonic services. Each method converts the request, hands it to the driver, waits for the
//! answer and converts it back.
//!
//! `Extend` checks the new loglet before the request reaches the replica. A loglet on a backend
//! the process does not run, or with a table name or prefix it cannot use, is refused with
//! `INVALID_ARGUMENT`; one whose storage cannot be read (a missing table or bucket, or an
//! unreachable backend) is refused with `FAILED_PRECONDITION`. In both cases nothing is written,
//! so the log stays as it was and a later `Extend` can name other storage.
use crate::convert::{self, ConvertError};
use crate::driver::{AnyStore, Handle, StoreFactory};
use crate::pb;
use crate::snapshots::{self, SnapshotAdmin};
use pulicat_core::{ReplicaRequest, ReplicaResult};
use std::sync::Arc;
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
    factory: StoreFactory,
    meta: Arc<AnyStore>,
    snapshots: Option<Arc<SnapshotAdmin>>,
}

impl KvService {
    pub fn new(driver: Handle) -> Self {
        Self { driver }
    }
}

impl AdminService {
    /// `factory` builds the stores `Extend` checks a new loglet against and `Trim` deletes
    /// from; `meta` holds the chain record. Without `snapshots`, `Snapshot` and `Trim` answer
    /// `FAILED_PRECONDITION`.
    pub fn new(
        driver: Handle,
        factory: StoreFactory,
        meta: Arc<AnyStore>,
        snapshots: Option<Arc<SnapshotAdmin>>,
    ) -> Self {
        Self {
            driver,
            factory,
            meta,
            snapshots,
        }
    }

    fn snapshot_admin(&self) -> Result<&SnapshotAdmin, Status> {
        self.snapshots.as_deref().ok_or_else(|| {
            Status::failed_precondition(
                "no snapshot bucket is configured (PULICAT_SNAPSHOT_BUCKET)",
            )
        })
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

    async fn scan(
        &self,
        request: Request<pb::ScanRequest>,
    ) -> Result<Response<pb::ScanResponse>, Status> {
        serve(
            &self.driver,
            request,
            convert::scan_request,
            convert::scan_result,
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
        let req = convert::extend_request(request.get_ref().clone())?;
        if let ReplicaRequest::Extend { new, .. } = &req {
            self.factory.check(new).await?;
        }
        let result = self.driver.call(req).await?;
        Ok(Response::new(convert::extend_result(result)?))
    }

    async fn snapshot(
        &self,
        _request: Request<pb::SnapshotRequest>,
    ) -> Result<Response<pb::SnapshotResponse>, Status> {
        let admin = self.snapshot_admin()?;
        let table = self.factory.virtual_table.as_str();
        let done = snapshots::snapshot(admin, &self.driver, &self.meta, table).await?;
        Ok(Response::new(done))
    }

    async fn trim(
        &self,
        _request: Request<pb::TrimRequest>,
    ) -> Result<Response<pb::TrimResponse>, Status> {
        let admin = self.snapshot_admin()?;
        let done = snapshots::trim(admin, &self.meta, &self.factory).await?;
        Ok(Response::new(done))
    }
}
