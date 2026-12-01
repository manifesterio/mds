//! The tonic `Controller` service.
use crate::Pulicat;
use crate::not_built::not_built;
use mds_kafka_proto::v1::{
    RegisterBrokerRequest, RegisterBrokerResponse, controller_server::Controller,
};
use tonic::{Request, Response, Status};

/// Serves the `Controller` service.
#[derive(Debug)]
pub struct ControllerService {
    // Held for the handlers that will read and write the store.
    #[allow(dead_code)]
    pulicat: Pulicat,
}

impl ControllerService {
    pub fn new(pulicat: Pulicat) -> Self {
        Self { pulicat }
    }
}

#[tonic::async_trait]
impl Controller for ControllerService {
    async fn register_broker(
        &self,
        _request: Request<RegisterBrokerRequest>,
    ) -> Result<Response<RegisterBrokerResponse>, Status> {
        not_built("registering brokers with the controller");
        Err(Status::unimplemented(
            "registering brokers is not built yet",
        ))
    }
}
