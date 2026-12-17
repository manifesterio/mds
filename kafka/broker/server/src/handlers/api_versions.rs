//! ApiVersions.
use mds_kafka_broker_core::advertised::advertised;
use mds_kafka_protocol::{ApiVersionsResponse, api_versions_response::ApiVersion};

/// Lists the APIs that are advertised, from `advertised::advertised`. It needs no broker state.
pub fn handle() -> ApiVersionsResponse {
    let keys = advertised()
        .map(|(key, versions)| {
            ApiVersion::default()
                .api_key(key)
                .min_version(versions.min)
                .max_version(versions.max)
        })
        .collect();
    ApiVersionsResponse::default()
        .error_code(0)
        .api_keys(Some(keys))
        .throttle_time_ms(Some(0))
}
