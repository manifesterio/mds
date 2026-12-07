use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::{DescribeClusterRequest, ErrorCode};

use crate::common::{connect, expect_code, expect_eq, metadata, missing, send};

pub fn cases() -> Vec<Case> {
    vec![case!(
        "describe_cluster::cluster_id_and_brokers_equal_metadata",
        equals_metadata
    )]
}

async fn equals_metadata(ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let step = "metadata";
    let known = metadata(&mut client, step, 12, &[], false).await?;
    let mut brokers: Vec<_> = known
        .brokers
        .iter()
        .flatten()
        .map(|b| (b.node_id, b.host.clone(), b.port))
        .collect();
    brokers.sort();
    expect_eq(step, true, !brokers.is_empty())?;
    let cluster_id = known
        .cluster_id
        .clone()
        .ok_or_else(|| missing(step, "cluster_id"))?;
    expect_eq(step, false, cluster_id.is_empty())?;
    for (step, version) in [("v1", 1), ("v0", 0)] {
        let mut request = DescribeClusterRequest::default();
        request.include_cluster_authorized_operations = false;
        request.endpoint_type = Some(1);
        let answer = send(&mut client, step, version, request).await?;
        expect_code(step, ErrorCode::None, answer.error_code)?;
        expect_eq(step, cluster_id.as_str(), answer.cluster_id.as_str())?;
        expect_eq(step, known.controller_id, Some(answer.controller_id))?;
        let mut described: Vec<_> = answer
            .brokers
            .iter()
            .flatten()
            .map(|b| (b.broker_id, b.host.clone(), b.port))
            .collect();
        described.sort();
        expect_eq(step, brokers.clone(), described)?;
    }
    Ok(())
}
