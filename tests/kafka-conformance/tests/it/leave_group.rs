use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    connect, expect_code, expect_eq,
    group::{self, Join, NEW, OLD, expect_heartbeat, leave, leave_code, ready, round},
};

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "leave_group::unknown_member_and_a_second_leave_answer_unknown_member_id",
            unknown_member
        ),
        case!(
            "leave_group::a_member_leaving_triggers_a_rebalance_for_the_others",
            leaving_triggers_a_rebalance
        ),
    ]
}

/// Version 3 and later answer per member; earlier versions answer in the top-level code.
async fn unknown_member(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for versions in [NEW, OLD] {
        let step = versions.name;
        let name = ctx.names.group("leave");
        ready(&mut client, &name).await?;
        let (generation, id) = group::stable_member(&mut client, step, &Join::new(&name)).await?;
        let unknown = leave(&mut client, step, versions.leave, &name, "nosuch-member").await?;
        expect_eq(
            step,
            i16::from(ErrorCode::UnknownMemberId),
            leave_code(step, versions.leave, &unknown)?,
        )?;
        let first = leave(&mut client, step, versions.leave, &name, &id).await?;
        expect_eq(
            step,
            i16::from(ErrorCode::None),
            leave_code(step, versions.leave, &first)?,
        )?;
        let second = leave(&mut client, step, versions.leave, &name, &id).await?;
        expect_eq(
            step,
            i16::from(ErrorCode::UnknownMemberId),
            leave_code(step, versions.leave, &second)?,
        )?;
        expect_heartbeat(
            &mut client,
            step,
            versions.heartbeat,
            (&name, generation, &id),
            ErrorCode::UnknownMemberId,
        )
        .await?;
    }
    let none = ctx.names.group("nosuch");
    let answer = leave(&mut client, "unknown group", NEW.leave, &none, "m").await?;
    expect_code("unknown group", ErrorCode::None, answer.error_code)?;
    expect_eq(
        "unknown group",
        i16::from(ErrorCode::UnknownMemberId),
        leave_code("unknown group", NEW.leave, &answer)?,
    )
}

async fn leaving_triggers_a_rebalance(mut ctx: Ctx) -> Result<(), Failure> {
    let (mut a, mut b) = (connect(&ctx).await?, connect(&ctx).await?);
    let name = ctx.names.group("leaver");
    ready(&mut a, &name).await?;
    let asked = Join::new(&name);
    let (first, second) = group::pair(&mut a, &mut b, &Join::new(&name)).await?;
    group::wait_for(&mut a, "two members", &name, ("Stable", 2)).await?;
    let generation = first.join.generation_id;
    let gone = leave(&mut b, "leave", NEW.leave, &name, &second.join.member_id).await?;
    expect_eq(
        "leave",
        i16::from(ErrorCode::None),
        leave_code("leave", NEW.leave, &gone)?,
    )?;
    expect_heartbeat(
        &mut a,
        "the rest are told to rejoin",
        NEW.heartbeat,
        (&name, generation, &first.join.member_id),
        ErrorCode::RebalanceInProgress,
    )
    .await?;
    let again = round(
        &mut a,
        "rejoin",
        &NEW,
        &asked.as_member(&first.join.member_id),
    )
    .await?;
    expect_eq(
        "a new generation",
        true,
        again.join.generation_id > generation,
    )?;
    expect_eq(
        "one member left",
        1,
        again.join.members.map_or(0, |m| m.len()),
    )
}
