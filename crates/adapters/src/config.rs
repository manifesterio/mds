//! How to reach DynamoDB. One client serves every table; each table is named by the store that
//! uses it.
use aws_config::{BehaviorVersion, Region, retry::RetryConfig, timeout::TimeoutConfig};
use aws_sdk_dynamodb::Client;
use std::time::Duration;

/// Connection settings shared by every DynamoDB table the process uses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DynamoEndpoint {
    /// Replaces the service address, for DynamoDB Local (for example `http://localhost:8000`).
    /// `None` uses the regional AWS endpoint.
    pub endpoint_url: Option<String>,
    /// AWS region name, such as `us-east-1`. DynamoDB Local accepts any value.
    pub region: String,
    /// The longest one request may take, from sending it to receiving the whole answer. A
    /// request that runs past it ends as a timeout.
    pub request_timeout: Duration,
}

/// Builds a client from `endpoint`. Credentials come from the standard AWS provider chain
/// (environment, shared config, instance role). The SDK's own retries are turned off: every
/// failure reaches the caller, which decides whether and when to retry.
pub async fn connect(endpoint: &DynamoEndpoint) -> Client {
    let mut loader = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(endpoint.region.clone()))
        .retry_config(RetryConfig::disabled())
        .timeout_config(
            TimeoutConfig::builder()
                .operation_timeout(endpoint.request_timeout)
                .build(),
        );
    if let Some(url) = &endpoint.endpoint_url {
        loader = loader.endpoint_url(url);
    }
    Client::new(&loader.load().await)
}
