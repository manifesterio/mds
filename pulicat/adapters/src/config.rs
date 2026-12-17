//! How to reach DynamoDB. One client serves every table; each table is named by the store that
//! uses it.
use aws_config::retry::ErrorKind;
use aws_config::{BehaviorVersion, Region, timeout::TimeoutConfig};
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::config::interceptors::{
    AfterDeserializationInterceptorContextRef, InterceptorContext,
};
use aws_sdk_dynamodb::config::retry::{ClassifyRetry, RetryAction};
use aws_sdk_dynamodb::config::{ConfigBag, Credentials, Intercept, RuntimeComponents};
use aws_sdk_dynamodb::error::BoxError;
use aws_smithy_runtime::client::retries::classifiers::run_classifiers_on_ctx;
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
///
/// Each throttled attempt, retried or not, adds one to the counter
/// `pulicat_dynamo_throttles_total`, which exists at 0 from here on.
pub async fn connect(endpoint: &DynamoEndpoint) -> Client {
    metrics::counter!("pulicat_dynamo_throttles_total").increment(0);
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
        .interceptor(CountThrottles)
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
        if throttled(previous) {
            RetryAction::NoActionIndicated
        } else {
            RetryAction::RetryForbidden
        }
    }

    fn name(&self) -> &'static str {
        "throttling only"
    }

    fn priority(&self) -> RetryClassifierPriority {
        RetryClassifierPriority::run_after(RetryClassifierPriority::transient_error_classifier())
    }
}

fn throttled(action: &RetryAction) -> bool {
    matches!(
        action,
        RetryAction::RetryIndicated(RetryReason::RetryableError {
            kind: ErrorKind::ThrottlingError,
            ..
        })
    )
}

/// Counts every attempt the SDK classifies as throttled. The SDK keeps the verdict of its retry
/// classifiers to itself and runs them twice per attempt (also to decide whether to drop the
/// connection), so counting inside a classifier would count twice. This hook runs once per
/// attempt, and asks the classifiers again only for an attempt that failed.
#[derive(Debug)]
struct CountThrottles;

impl Intercept for CountThrottles {
    fn name(&self) -> &'static str {
        "count throttles"
    }

    fn read_after_deserialization(
        &self,
        context: &AfterDeserializationInterceptorContextRef<'_>,
        components: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let attempt = context.inner();
        if attempt.is_failed()
            && throttled(&run_classifiers_on_ctx(
                components.retry_classifiers(),
                attempt,
            ))
        {
            metrics::counter!("pulicat_dynamo_throttles_total").increment(1);
        }
        Ok(())
    }
}
