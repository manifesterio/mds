//! The tonic services. Each method converts the request, hands it to the driver, waits for the
//! answer and converts it back.
use crate::driver::Handle;
use crate::pb;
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

#[tonic::async_trait]
impl pb::kv_server::Kv for KvService {
    async fn submit(
        &self,
        _request: Request<pb::SubmitRequest>,
    ) -> Result<Response<pb::SubmitResponse>, Status> {
        let _ = &self.driver;
        todo!()
    }

    async fn get(
        &self,
        _request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetResponse>, Status> {
        todo!()
    }

    async fn transact_get(
        &self,
        _request: Request<pb::TransactGetRequest>,
    ) -> Result<Response<pb::TransactGetResponse>, Status> {
        todo!()
    }
}

#[tonic::async_trait]
impl pb::admin_server::Admin for AdminService {
    async fn extend(
        &self,
        _request: Request<pb::ExtendRequest>,
    ) -> Result<Response<pb::ExtendResponse>, Status> {
        let _ = &self.driver;
        todo!()
    }
}
