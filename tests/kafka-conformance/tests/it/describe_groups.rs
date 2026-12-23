use bytes::Bytes;
use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::{DescribeGroupsRequest, ErrorCode};

use crate::common::{
    connect, expect_code, expect_eq,
    group::{self, Join, NEW, describe, ready, sync},
    missing, send,
};

/// READ, DELETE and DESCRIBE, as bits of the operation codes 3, 6 and 8.
const GROUP_OPERATIONS: i32 = 0b1_0100_1000;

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
        case!(
            "describe_groups::authorized_operations_are_read_delete_and_describe_when_asked",
            authorized_operations_when_asked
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

async fn authorized_operations_when_asked(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let name = ctx.names.group("operations");
    ready(&mut client, &name).await?;
    let joined = group::join(&mut client, "join", NEW.join, &Join::new(&name)).await?;
    expect_code("join", ErrorCode::None, joined.error_code)?;
    let unknown = ctx.names.group("operations-dead");
    ready(&mut client, &unknown).await?;
    for (step, version, group) in [
        ("joined v5", 5, &name),
        ("joined v3", 3, &name),
        ("unknown v5", 5, &unknown),
        ("unknown v3", 3, &unknown),
    ] {
        let asked = operations(&mut client, step, version, group, true).await?;
        expect_eq(step, GROUP_OPERATIONS, asked)?;
        let not_asked = operations(&mut client, step, version, group, false).await?;
        expect_eq(step, i32::MIN, not_asked)?;
    }
    group::leave(&mut client, "leave", NEW.leave, &name, &joined.member_id).await?;
    Ok(())
}

/// The authorized operations DescribeGroups answers for `group` at `version`.
async fn operations(
    client: &mut Client,
    step: &'static str,
    version: i16,
    group: &str,
    asked: bool,
) -> Result<i32, Failure> {
    let mut request = DescribeGroupsRequest::default().groups(Some(vec![group.to_owned()]));
    request.include_authorized_operations = Some(asked);
    let answer = send(client, step, version, request).await?;
    let described = answer
        .groups
        .and_then(|g| g.into_iter().next())
        .ok_or_else(|| missing(step, "a group"))?;
    expect_code(step, ErrorCode::None, described.error_code)?;
    Ok(described.authorized_operations.unwrap_or_default())
}
