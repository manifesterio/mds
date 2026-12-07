use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::{DeleteGroupsRequest, ErrorCode};

use crate::common::{
    connect, create_topic, expect_eq,
    group::{self, Join, NEW, commit, committed, describe, ready},
    send,
};

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "delete_groups::a_group_with_members_answers_non_empty_group",
            non_empty_group
        ),
        case!(
            "delete_groups::an_empty_group_is_deleted_with_its_offsets",
            empty_group_is_deleted
        ),
        case!(
            "delete_groups::an_unknown_group_answers_group_id_not_found",
            unknown_group
        ),
    ]
}

async fn delete(
    client: &mut Client,
    step: &'static str,
    version: i16,
    name: &str,
) -> Result<i16, Failure> {
    let request = DeleteGroupsRequest::default().groups_names(Some(vec![name.to_owned()]));
    let answer = send(client, step, version, request).await?;
    answer
        .results
        .and_then(|r| r.into_iter().next())
        .map(|r| r.error_code)
        .ok_or_else(|| crate::common::missing(step, "a result"))
}

async fn non_empty_group(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let name = ctx.names.group("nonempty");
    ready(&mut client, &name).await?;
    let (_, id) = group::stable_member(&mut client, "member", &Join::new(&name)).await?;
    for (step, version) in [("v2", 2), ("v0", 0)] {
        let code = delete(&mut client, step, version, &name).await?;
        expect_eq(step, i16::from(ErrorCode::NonEmptyGroup), code)?;
    }
    expect_eq(
        "still there",
        "Stable",
        describe(&mut client, "describe", 5, &name)
            .await?
            .group_state
            .as_str(),
    )?;
    group::leave(&mut client, "leave", NEW.leave, &name, &id).await?;
    Ok(())
}

async fn empty_group_is_deleted(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("delgroup");
    create_topic(&mut client, "create", &topic, 1).await?;
    for (step, version) in [("v2", 2), ("v0", 0)] {
        let name = ctx.names.group("emptydel");
        ready(&mut client, &name).await?;
        let (generation, id) = group::stable_member(&mut client, step, &Join::new(&name)).await?;
        commit(
            &mut client,
            step,
            9,
            (&name, generation, &id),
            (&topic, &[(0, 3)]),
        )
        .await?;
        group::leave(&mut client, step, NEW.leave, &name, &id).await?;
        expect_eq(
            step,
            i16::from(ErrorCode::None),
            delete(&mut client, step, version, &name).await?,
        )?;
        expect_eq(
            step,
            "Dead",
            describe(&mut client, step, 5, &name)
                .await?
                .group_state
                .as_str(),
        )?;
        let (_, rows) = committed(&mut client, step, 9, (&name, &topic), Some(&[0])).await?;
        expect_eq(step, vec![(0, -1, 0)], rows)?;
    }
    Ok(())
}

async fn unknown_group(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for (step, version) in [("v2", 2), ("v0", 0)] {
        let name = ctx.names.group("nosuch");
        ready(&mut client, &name).await?;
        expect_eq(
            step,
            i16::from(ErrorCode::GroupIdNotFound),
            delete(&mut client, step, version, &name).await?,
        )?;
    }
    Ok(())
}
