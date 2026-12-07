use bytes::Bytes;
use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    connect, expect_code, expect_eq,
    group::{self, Join, NEW, describe, ready, sync},
};

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "describe_groups::an_unknown_group_is_dead_without_error",
            unknown_group_is_dead
        ),
        case!(
            "describe_groups::state_and_members_follow_the_group_lifecycle",
            state_follows_the_lifecycle
        ),
    ]
}

async fn unknown_group_is_dead(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for (step, version) in [("v5", 5), ("v0", 0)] {
        let name = ctx.names.group("dead");
        ready(&mut client, &name).await?;
        let described = describe(&mut client, step, version, &name).await?;
        expect_code(step, ErrorCode::None, described.error_code)?;
        expect_eq(step, name.as_str(), described.group_id.as_str())?;
        expect_eq(step, "Dead", described.group_state.as_str())?;
        expect_eq(step, 0, described.members.map_or(0, |m| m.len()))?;
    }
    Ok(())
}

async fn state_follows_the_lifecycle(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for (step, version) in [("v5", 5), ("v0", 0)] {
        let name = ctx.names.group("states");
        ready(&mut client, &name).await?;
        let asked = Join::new(&name);
        let joined = group::join(&mut client, step, NEW.join, &asked).await?;
        expect_code(step, ErrorCode::None, joined.error_code)?;
        let id = joined.member_id.clone();
        let waiting = describe(&mut client, step, version, &name).await?;
        expect_eq(step, "CompletingRebalance", waiting.group_state.as_str())?;
        let assignment = Bytes::from("assigned");
        let synced = sync(
            &mut client,
            step,
            NEW.sync,
            (&name, joined.generation_id, &id),
            &[(id.clone(), assignment.clone())],
        )
        .await?;
        expect_code(step, ErrorCode::None, synced.error_code)?;
        let stable = describe(&mut client, step, version, &name).await?;
        expect_eq(step, "Stable", stable.group_state.as_str())?;
        expect_eq(step, "consumer", stable.protocol_type.as_str())?;
        expect_eq(step, "range", stable.protocol_data.as_str())?;
        let members = stable.members.unwrap_or_default();
        expect_eq(step, 1, members.len())?;
        let member = &members[0];
        expect_eq(step, id.as_str(), member.member_id.as_str())?;
        expect_eq(step, "mds-kafka-conformance", member.client_id.as_str())?;
        expect_eq(step, assignment.to_vec(), member.member_assignment.to_vec())?;
        expect_eq(step, true, !member.client_host.is_empty())?;
        group::leave(&mut client, step, NEW.leave, &name, &id).await?;
        let empty = describe(&mut client, step, version, &name).await?;
        expect_eq(step, "Empty", empty.group_state.as_str())?;
        expect_eq(step, 0, empty.members.map_or(0, |m| m.len()))?;
    }
    Ok(())
}
