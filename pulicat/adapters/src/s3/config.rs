//! How to reach S3 (or a compatible server). One client serves one bucket; each store using
//! that bucket names its own key prefix and virtual table.
use crate::StaticCredentials;
use crate::date::AnswerTime;
use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use object_store::{ClientOptions, RetryConfig};
use pulicat_core::BucketName;
use std::sync::Arc;
use std::time::Duration;

/// Connection settings for S3.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3Endpoint {
    /// Replaces the service address, for S3-compatible servers (for example
    /// `http://localhost:8333`). `None` uses the regional AWS endpoint. A URL that starts with
    /// `http://` is allowed to use plain text.
    pub endpoint_url: Option<String>,
    /// AWS region name, such as `us-east-1`. Compatible servers accept any value.
    pub region: String,
    /// The longest one request may take, from connecting to receiving the whole answer. A
    /// request that runs past it ends as a timeout.
    pub request_timeout: Duration,
    /// Credentials to use instead of the standard AWS provider chain. `None` uses the chain.
    pub static_credentials: Option<StaticCredentials>,
}

/// A client for one bucket, and the per-request deadline that goes with it.
#[derive(Clone)]
pub struct S3Client {
    bucket: BucketName,
    store: Arc<AmazonS3>,
    request_timeout: Duration,
}

impl std::fmt::Debug for S3Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Client")
            .field("bucket", &self.bucket)
            .field("request_timeout", &self.request_timeout)
            .finish_non_exhaustive()
    }
}

impl S3Client {
    pub fn bucket(&self) -> &BucketName {
        &self.bucket
    }
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }
    pub(crate) fn store(&self) -> &AmazonS3 {
        &self.store
    }
}

/// The endpoint could not be turned into a client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3ConfigError {
    message: String,
}

impl std::fmt::Display for S3ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid S3 endpoint: {}", self.message)
    }
}

impl std::error::Error for S3ConfigError {}

/// Builds a client for `bucket` from `endpoint`. Credentials are `static_credentials` when set,
/// else come from the standard AWS provider chain. Requests are path-style, the SDK's own
/// retries are off (every failure reaches the caller, which decides whether and when to retry),
/// and conditional writes use entity tags. No request is made until the first call.
pub fn connect_s3(endpoint: &S3Endpoint, bucket: &BucketName) -> Result<S3Client, S3ConfigError> {
    connect_s3_through(endpoint, bucket, ReqwestConnector::default())
}

/// Like [`connect_s3`], with every HTTP request made through `connector`, so a caller can wrap
/// or observe the HTTP layer.
pub fn connect_s3_through(
    endpoint: &S3Endpoint,
    bucket: &BucketName,
    connector: impl HttpConnector,
) -> Result<S3Client, S3ConfigError> {
    let connector = NoOverwrite { inner: connector };
    let mut builder = match &endpoint.static_credentials {
        Some(fixed) => AmazonS3Builder::new()
            .with_access_key_id(&fixed.access_key)
            .with_secret_access_key(&fixed.secret_key),
        None => AmazonS3Builder::from_env(),
    }
    .with_bucket_name(bucket.as_str())
    .with_region(&endpoint.region)
    .with_virtual_hosted_style_request(false)
    .with_conditional_put(S3ConditionalPut::ETagMatch)
    .with_retry(RetryConfig {
        max_retries: 0,
        retry_timeout: endpoint.request_timeout,
        ..Default::default()
    })
    .with_client_options(
        ClientOptions::new()
            .with_timeout(endpoint.request_timeout)
            .with_connect_timeout(endpoint.request_timeout),
    )
    .with_http_connector(connector);
    if let Some(url) = &endpoint.endpoint_url {
        builder = builder
            .with_endpoint(url)
            .with_allow_http(url.starts_with("http://"));
    }
    let store = builder.build().map_err(|e| S3ConfigError {
        message: e.to_string(),
    })?;
    Ok(S3Client {
        bucket: bucket.clone(),
        store: Arc::new(store),
        request_timeout: endpoint.request_timeout,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoint(url: Option<&str>) -> S3Endpoint {
        S3Endpoint {
            endpoint_url: url.map(str::to_owned),
            region: "us-east-1".to_owned(),
            request_timeout: Duration::from_secs(5),
            static_credentials: Some(StaticCredentials {
                access_key: "dummy".to_owned(),
                secret_key: "topsecret".to_owned(),
            }),
        }
    }

    fn bucket() -> BucketName {
        BucketName::try_from("pulicat".to_owned()).unwrap()
    }

    #[test]
    fn a_client_builds_without_any_request() {
        let client = connect_s3(&endpoint(Some("http://localhost:1")), &bucket()).unwrap();
        assert_eq!(client.bucket().as_str(), "pulicat");
        assert_eq!(client.request_timeout(), Duration::from_secs(5));
    }

    #[test]
    fn plain_text_needs_an_http_url() {
        // An https URL builds, and so does an http one: only the latter turns plain text on.
        assert!(connect_s3(&endpoint(Some("https://s3.example.com")), &bucket()).is_ok());
        assert!(connect_s3(&endpoint(Some("http://localhost:8333")), &bucket()).is_ok());
    }

    #[test]
    fn debug_hides_secrets() {
        let client = connect_s3(&endpoint(Some("http://localhost:1")), &bucket()).unwrap();
        let text = format!("{client:?} {:?}", endpoint(None));
        assert!(!text.contains("topsecret"), "{text}");
    }
}

/// Adds `If-None-Match: *` to every request that completes a multipart upload, so completing
/// never replaces an object that exists. The log never writes in parts, so only snapshot
/// objects are affected. It also gives the `Date` of every answer to the [`AnswerTime`] that the
/// request carries, if any.
#[derive(Debug)]
struct NoOverwrite<C> {
    inner: C,
}

impl<C: HttpConnector> HttpConnector for NoOverwrite<C> {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(CompleteOnlyIfNew {
            inner: self.inner.connect(options)?,
        }))
    }
}

#[derive(Debug)]
struct CompleteOnlyIfNew {
    inner: HttpClient,
}

#[async_trait::async_trait]
impl HttpService for CompleteOnlyIfNew {
    async fn call(&self, mut request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let completes = request.method() == http::Method::POST
            && request
                .uri()
                .query()
                .is_some_and(|q| q.starts_with("uploadId="));
        if completes {
            request.headers_mut().insert(
                http::header::IF_NONE_MATCH,
                http::HeaderValue::from_static("*"),
            );
        }
        let time = request.extensions().get::<AnswerTime>().cloned();
        let response = self.inner.execute(request).await?;
        if let Some(time) = time {
            let date = response.headers().get(http::header::DATE);
            time.note(date.and_then(|date| date.to_str().ok()));
        }
        Ok(response)
    }
}
