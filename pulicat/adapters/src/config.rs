//! How to reach DynamoDB. One client serves every table; each table is named by the store that
//! uses it.
use aws_config::retry::ErrorKind;
use aws_config::{BehaviorVersion, Region, timeout::TimeoutConfig};
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::config::Credentials;
use aws_sdk_dynamodb::config::interceptors::InterceptorContext;
use aws_sdk_dynamodb::config::retry::{ClassifyRetry, RetryAction};
use aws_smithy_runtime_api::client::retries::classifiers::{RetryClassifierPriority, RetryReason};
use std::time::Duration;

/// A fixed access key pair, for DynamoDB Local and similar setups.
#[derive(Clone, PartialEq, Eq)]
pub struct StaticCredentials {
    pub access_key: String,
    pub secret_key: String,
}

impl std::fmt::Debug for StaticCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StaticCredentials")
            .field("access_key", &self.access_key)
            .field("secret_key", &"<hidden>")
            .finish()
    }
}

/// Connection settings shared by every DynamoDB table the process uses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DynamoEndpoint {
    /// Replaces the service address, for DynamoDB Local (for example `http://localhost:8000`).
    /// `None` uses the regional AWS endpoint.
    pub endpoint_url: Option<String>,
    /// AWS region name, such as `us-east-1`. DynamoDB Local accepts any value.
    pub region: String,
    /// The longest one call may take, from sending its first request to receiving the whole
    /// answer, including the SDK's retries of throttled requests and its pauses before them. A
    /// call that runs past it ends as a timeout.
    pub request_timeout: Duration,
    /// Credentials to use instead of the standard provider chain. `None` uses the chain.
    pub static_credentials: Option<StaticCredentials>,
}

/// Builds a client from `endpoint`. Credentials are `static_credentials` when set, else come from the
/// standard AWS provider chain (environment, shared config, instance role).
///
/// The SDK retries throttled requests only, with its standard mode and the service's defaults
/// (for `DynamoDB`: 4 attempts, exponential backoff with full jitter from 1 s, and a retry quota
/// shared by the process). A throttled request was not applied, so the answer of the last attempt
/// is the answer of the whole call. Every other failure reaches the caller after one attempt,
/// because one that may have been applied must be settled by the caller reading back.
pub async fn connect(endpoint: &DynamoEndpoint) -> Client {
    let mut loader = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(endpoint.region.clone()))
        .timeout_config(
            TimeoutConfig::builder()
                .operation_timeout(endpoint.request_timeout)
                .build(),
        );
    if let Some(url) = &endpoint.endpoint_url {
        loader = loader.endpoint_url(url);
    }
    if let Some(fixed) = &endpoint.static_credentials {
        let credentials =
            Credentials::new(&fixed.access_key, &fixed.secret_key, None, None, "static");
        loader = loader.credentials_provider(credentials);
    }
    let config = aws_sdk_dynamodb::config::Builder::from(&loader.load().await)
        .retry_classifier(ThrottlingOnly)
        .build();
    Client::from_conf(config)
}

/// Lets the SDK retry a request only when its own classifiers found a throttling error. Runs
/// after them, and forbids the retry of anything else.
#[derive(Debug)]
struct ThrottlingOnly;

impl ClassifyRetry for ThrottlingOnly {
    fn classify_retry(&self, _: &InterceptorContext) -> RetryAction {
        RetryAction::RetryForbidden
    }

    fn classify_retry_v2(&self, _: &InterceptorContext, previous: &RetryAction) -> RetryAction {
        match previous {
            RetryAction::RetryIndicated(RetryReason::RetryableError {
                kind: ErrorKind::ThrottlingError,
                ..
            }) => RetryAction::NoActionIndicated,
            _ => RetryAction::RetryForbidden,
        }
    }

    fn name(&self) -> &'static str {
        "throttling only"
    }

    fn priority(&self) -> RetryClassifierPriority {
        RetryClassifierPriority::run_after(RetryClassifierPriority::transient_error_classifier())
    }
}
