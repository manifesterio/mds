use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    connect, expect_code, expect_eq,
    group::{self, Join, NEW, OLD, Versions, ready, round},
};

pub fn cases() -> Vec<Case> {
    vec![
        case!("sync_group::one_member_lifecycle", one_member_lifecycle),
        case!(
            "sync_group::each_member_gets_the_assignment_the_leader_gave_it",
            each_member_gets_its_assignment
        ),
        case!(
            "sync_group::bad_generation_or_member_is_refused",
            bad_requests
        ),
    ]
}

/// Join, sync, heartbeat, describe and leave of one member, with both sets of versions.
async fn one_member_lifecycle(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for versions in [NEW, OLD] {
        let step = versions.name;
        let name = ctx.names.group("life");
        ready(&mut client, &name).await?;
        let done = round(&mut client, step, &versions, &Join::new(&name)).await?;
        let (id, generation) = (done.join.member_id.clone(), done.join.generation_id);
        expect_code(step, ErrorCode::None, done.sync.error_code)?;
        expect_eq(step, id.clone().into_bytes(), done.sync.assignment.to_vec())?;
        expect_eq(
            step,
            "Stable",
            group::state(&mut client, step, &name).await?.as_str(),
        )?;
        group::expect_heartbeat(
            &mut client,
            step,
            versions.heartbeat,
            (&name, generation, &id),
            ErrorCode::None,
        )
        .await?;
        let left = group::leave(&mut client, step, versions.leave, &name, &id).await?;
        expect_eq(
            step,
            i16::from(ErrorCode::None),
            group::leave_code(step, versions.leave, &left)?,
        )?;
        expect_eq(
            step,
            "Empty",
            group::state(&mut client, step, &name).await?.as_str(),
        )?;
    }
    Ok(())
}

/// Two members: the follower's sync waits for the leader's, and each gets its own assignment.
async fn each_member_gets_its_assignment(mut ctx: Ctx) -> Result<(), Failure> {
    let (mut a, mut b) = (connect(&ctx).await?, connect(&ctx).await?);
    let name = ctx.names.group("assign");
    ready(&mut a, &name).await?;
    let (first, second) = group::pair(&mut a, &mut b, &Join::new(&name)).await?;
    for (step, done) in [("first", &first), ("second", &second)] {
        expect_code(step, ErrorCode::None, done.sync.error_code)?;
        expect_eq(
            step,
            done.join.member_id.clone().into_bytes(),
            done.sync.assignment.to_vec(),
        )?;
    }
    expect_eq("one generation", 2, second.join.generation_id)?;
    expect_eq("one generation", 2, first.join.generation_id)?;
    expect_eq(
        "two members",
        2,
        group::describe(&mut a, "describe", 5, &name)
            .await?
            .members
            .map_or(0, |m| m.len()),
    )
}

async fn bad_requests(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let name = ctx.names.group("syncbad");
    ready(&mut client, &name).await?;
    let (generation, id) = group::stable_member(&mut client, "member", &Join::new(&name)).await?;
    for versions in [NEW, OLD] {
        let Versions {
            name: step, sync, ..
        } = versions;
        for (what, who, expected) in [
            (
                "a generation that is not current",
                (generation + 1, id.as_str()),
                ErrorCode::IllegalGeneration,
            ),
            (
                "an unknown member",
                (generation, "nosuch-member"),
                ErrorCode::UnknownMemberId,
            ),
        ] {
            let answer = group::sync(&mut client, step, sync, (&name, who.0, who.1), &[]).await?;
            expect_code(what, expected, answer.error_code)?;
        }
    }
    let unknown_group = ctx.names.group("nosuch");
    let answer = group::sync(
        &mut client,
        "unknown group",
        NEW.sync,
        (&unknown_group, 1, "m"),
        &[],
    )
    .await?;
    expect_code(
        "unknown group",
        ErrorCode::UnknownMemberId,
        answer.error_code,
    )
}
