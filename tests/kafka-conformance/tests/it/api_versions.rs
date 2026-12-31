use std::collections::BTreeMap;

use mds_kafka_broker_core::advertised::APIS;
use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::{ApiVersionsRequest, ErrorCode};

use crate::common::{connect, expect_code, expect_eq, send};

/// An ApiVersions request at each encoding: version 0 is not flexible, versions 3 and 4 are.
const VERSIONS: &[(&str, i16)] = &[("v0", 0), ("v2", 2), ("v3", 3), ("v4", 4)];

/// Raw frames, the header only: api key, version, correlation id 7, client id "c". A request for a
/// version that does not exist has a flexible header, so it ends with an empty tag buffer.
const UNSUPPORTED_VERSION: [u8; 16] = [0, 0, 0, 12, 0, 18, 0, 99, 0, 0, 0, 7, 0, 1, b'c', 0];
const UNADVERTISED_API: [u8; 15] = [0, 0, 0, 11, 0, 4, 0, 0, 0, 0, 0, 7, 0, 1, b'c'];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "api_versions::ranges_equal_the_apis_table",
            ranges_equal_the_apis_table
        ),
        case!(
            "api_versions::unsupported_version_is_answered_in_version_0",
            unsupported_version_is_answered_in_version_0
        ),
        case!(
            "api_versions::unadvertised_api_closes_the_connection",
            unadvertised_api_closes_the_connection
        ),
    ]
}

/// The keys of an answer, with their ranges.
pub async fn advertised_keys(
    client: &mut Client,
    step: &'static str,
    version: i16,
) -> Result<BTreeMap<i16, (i16, i16)>, Failure> {
    let mut request = ApiVersionsRequest::default();
    request.client_software_name = Some("conformance".to_owned());
    request.client_software_version = Some("1".to_owned());
    let answer = send(client, step, version, request).await?;
    expect_code(step, ErrorCode::None, answer.error_code)?;
    let keys = answer.api_keys.unwrap_or_default();
    Ok(keys
        .iter()
        .map(|k| (k.api_key, (k.min_version, k.max_version)))
        .collect())
}

async fn ranges_equal_the_apis_table(ctx: Ctx) -> Result<(), Failure> {
    for &(step, version) in VERSIONS {
        let mut client = connect(&ctx).await?;
        for (key, (min, max)) in advertised_keys(&mut client, step, version).await? {
            let Some(api) = APIS.iter().find(|api| api.key == key) else {
                return Err(Failure::new(
                    step,
                    format!("key {key} to be in APIS"),
                    "not in APIS",
                ));
            };
            expect_eq(step, (api.kafka.min, api.kafka.max), (min, max))?;
        }
    }
    Ok(())
}

async fn unsupported_version_is_answered_in_version_0(ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let step = "ApiVersions v99";
    let answer = client
        .call_bytes(&UNSUPPORTED_VERSION)
        .await
        .map_err(|e| Failure::new(step, "an answer", e.to_string()))?;
    let Some(answer) = answer else {
        return Err(Failure::new(step, "an answer", "the connection was closed"));
    };
    // size, correlation id, then a version 0 body: error code, then the keys.
    expect_eq(
        step,
        Some(7),
        answer
            .get(4..8)
            .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]])),
    )?;
    let code = answer.get(8..10).map(|b| i16::from_be_bytes([b[0], b[1]]));
    expect_code(
        step,
        ErrorCode::UnsupportedVersion,
        code.unwrap_or(i16::MIN),
    )
}

async fn unadvertised_api_closes_the_connection(ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let answer = client
        .call_bytes(&UNADVERTISED_API)
        .await
        .map_err(|e| Failure::new("key 4", "a closed connection", e.to_string()))?;
    expect_eq("key 4", None, answer)
}
