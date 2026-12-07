use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::{ErrorCode, ListGroupsRequest, list_groups_response::ListedGroup};

use crate::common::{
    connect, expect_code, expect_eq,
    group::{self, Join, NEW, ready},
    send,
};

pub fn cases() -> Vec<Case> {
    vec![case!(
        "list_groups::lists_groups_with_their_state_and_filters_by_state",
        lists_and_filters
    )]
}

async fn list(
    client: &mut Client,
    step: &'static str,
    version: i16,
    states: &[&str],
) -> Result<Vec<ListedGroup>, Failure> {
    let mut request = ListGroupsRequest::default();
    request.states_filter = Some(states.iter().map(|s| (*s).to_owned()).collect());
    request.types_filter = Some(Vec::new());
    let answer = send(client, step, version, request).await?;
    expect_code(step, ErrorCode::None, answer.error_code)?;
    Ok(answer.groups.unwrap_or_default())
}

fn find<'a>(groups: &'a [ListedGroup], name: &str) -> Option<&'a ListedGroup> {
    groups.iter().find(|g| g.group_id == name)
}

/// One group is Stable and the other is Empty (its member left).
async fn lists_and_filters(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (stable, empty) = (ctx.names.group("listed"), ctx.names.group("emptied"));
    ready(&mut client, &stable).await?;
    ready(&mut client, &empty).await?;
    group::stable_member(&mut client, "stable", &Join::new(&stable)).await?;
    let (_, id) = group::stable_member(&mut client, "empty", &Join::new(&empty)).await?;
    group::leave(&mut client, "leave", NEW.leave, &empty, &id).await?;
    for version in [5, 4, 0] {
        let all = list(&mut client, "all", version, &[]).await?;
        for name in [&stable, &empty] {
            let Some(group) = find(&all, name) else {
                return Err(Failure::new("all", format!("{name} listed"), "absent"));
            };
            expect_eq("protocol type", "consumer", group.protocol_type.as_str())?;
        }
        if version >= 4 {
            expect_eq(
                "stable state",
                Some("Stable"),
                find(&all, &stable).and_then(|g| g.group_state.as_deref()),
            )?;
            expect_eq(
                "empty state",
                Some("Empty"),
                find(&all, &empty).and_then(|g| g.group_state.as_deref()),
            )?;
            let only_empty = list(&mut client, "filter Empty", version, &["Empty"]).await?;
            expect_eq(
                "filter Empty",
                (true, false),
                (
                    find(&only_empty, &empty).is_some(),
                    find(&only_empty, &stable).is_some(),
                ),
            )?;
            let only_stable = list(&mut client, "filter Stable", version, &["Stable"]).await?;
            expect_eq(
                "filter Stable",
                (false, true),
                (
                    find(&only_stable, &empty).is_some(),
                    find(&only_stable, &stable).is_some(),
                ),
            )?;
        }
    }
    Ok(())
}
