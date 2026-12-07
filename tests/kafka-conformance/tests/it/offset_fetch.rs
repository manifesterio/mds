use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    connect, create_topic, expect_code, expect_eq,
    group::{commit, committed, ready},
};

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "offset_fetch::uncommitted_partitions_answer_minus_one_without_error",
            uncommitted_answer_minus_one
        ),
        case!(
            "offset_fetch::no_topics_fetches_every_committed_partition",
            no_topics_fetches_all
        ),
    ]
}

async fn uncommitted_answer_minus_one(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("fetchoff");
    create_topic(&mut client, "create", &topic, 3).await?;
    for (step, version) in [("v9", 9), ("v5", 5)] {
        let name = ctx.names.group("fetchoff");
        ready(&mut client, &name).await?;
        let (code, rows) = committed(
            &mut client,
            step,
            version,
            (&name, &topic),
            Some(&[0, 1, 2]),
        )
        .await?;
        expect_code(step, ErrorCode::None, code)?;
        expect_eq(step, vec![(0, -1, 0), (1, -1, 0), (2, -1, 0)], rows)?;
        expect_eq(
            step,
            vec![0],
            commit(&mut client, step, 9, (&name, -1, ""), (&topic, &[(1, 4)])).await?,
        )?;
        let (_, rows) = committed(
            &mut client,
            step,
            version,
            (&name, &topic),
            Some(&[0, 1, 2]),
        )
        .await?;
        expect_eq(step, vec![(0, -1, 0), (1, 4, 0), (2, -1, 0)], rows)?;
    }
    Ok(())
}

/// A request with no topics answers the partitions that have a commit, and nothing else.
async fn no_topics_fetches_all(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("fetchall");
    create_topic(&mut client, "create", &topic, 3).await?;
    let name = ctx.names.group("fetchall");
    ready(&mut client, &name).await?;
    let (_, rows) = committed(&mut client, "nothing committed", 9, (&name, &topic), None).await?;
    expect_eq("nothing committed", vec![], rows)?;
    commit(
        &mut client,
        "commit",
        9,
        (&name, -1, ""),
        (&topic, &[(0, 2), (2, 6)]),
    )
    .await?;
    for (step, version) in [("v9", 9), ("v5", 5)] {
        let (code, rows) = committed(&mut client, step, version, (&name, &topic), None).await?;
        expect_code(step, ErrorCode::None, code)?;
        let mut rows = rows;
        rows.sort_unstable();
        expect_eq(step, vec![(0, 2, 0), (2, 6, 0)], rows)?;
    }
    Ok(())
}
