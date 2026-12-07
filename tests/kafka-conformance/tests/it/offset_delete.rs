use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::{
    ErrorCode, OffsetDeleteRequest,
    offset_delete_request::{OffsetDeleteRequestPartition, OffsetDeleteRequestTopic},
};

use crate::common::{
    connect, create_topic, expect_eq,
    group::{self, Join, NEW, commit, committed, ready},
    make, send,
};

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "offset_delete::a_subscribed_topic_is_refused_and_an_unsubscribed_one_is_deleted",
            subscribed_is_refused
        ),
        case!(
            "offset_delete::an_empty_group_loses_its_offsets_and_an_unknown_group_is_not_found",
            empty_group_and_unknown_group
        ),
    ]
}

/// Deletes the offsets of partition 0 of `topic`: the group's error code and the partition's.
async fn delete(
    client: &mut Client,
    step: &'static str,
    name: &str,
    topic: &str,
) -> Result<(i16, i16), Failure> {
    let mut asked = OffsetDeleteRequestTopic::default();
    topic.clone_into(&mut asked.name);
    asked.partitions = Some(vec![make(|p: &mut OffsetDeleteRequestPartition| {
        p.partition_index = 0;
    })]);
    let mut request = OffsetDeleteRequest::default();
    name.clone_into(&mut request.group_id);
    request.topics = Some(vec![asked]);
    let answer = send(client, step, 0, request).await?;
    let partition = answer
        .topics
        .and_then(|t| t.into_iter().next())
        .and_then(|t| t.partitions)
        .and_then(|p| p.into_iter().next())
        .map_or(0, |p| p.error_code);
    Ok((answer.error_code, partition))
}

async fn subscribed_is_refused(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let (subscribed, other) = (ctx.names.topic("subscribed"), ctx.names.topic("other"));
    create_topic(&mut client, "create", &subscribed, 1).await?;
    create_topic(&mut client, "create", &other, 1).await?;
    let name = ctx.names.group("subscribed");
    ready(&mut client, &name).await?;
    let mut asked = Join::new(&name);
    let topics = [subscribed.as_str()];
    asked.topics = &topics;
    let (generation, id) = group::stable_member(&mut client, "member", &asked).await?;
    for topic in [&subscribed, &other] {
        commit(
            &mut client,
            "commit",
            9,
            (&name, generation, &id),
            (topic, &[(0, 3)]),
        )
        .await?;
    }
    let none = i16::from(ErrorCode::None);
    expect_eq(
        "subscribed",
        (none, i16::from(ErrorCode::GroupSubscribedToTopic)),
        delete(&mut client, "subscribed", &name, &subscribed).await?,
    )?;
    expect_eq(
        "not subscribed",
        (none, none),
        delete(&mut client, "not subscribed", &name, &other).await?,
    )?;
    let (_, rows) = committed(&mut client, "after", 9, (&name, &subscribed), Some(&[0])).await?;
    expect_eq("the subscribed offset is kept", vec![(0, 3, 0)], rows)?;
    let (_, rows) = committed(&mut client, "after", 9, (&name, &other), Some(&[0])).await?;
    expect_eq("the other offset is gone", vec![(0, -1, 0)], rows)
}

async fn empty_group_and_unknown_group(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("offdel");
    create_topic(&mut client, "create", &topic, 1).await?;
    let name = ctx.names.group("offdel");
    ready(&mut client, &name).await?;
    let mut asked = Join::new(&name);
    let topics = [topic.as_str()];
    asked.topics = &topics;
    let (generation, id) = group::stable_member(&mut client, "member", &asked).await?;
    commit(
        &mut client,
        "commit",
        9,
        (&name, generation, &id),
        (&topic, &[(0, 3)]),
    )
    .await?;
    group::leave(&mut client, "leave", NEW.leave, &name, &id).await?;
    let none = i16::from(ErrorCode::None);
    expect_eq(
        "empty group",
        (none, none),
        delete(&mut client, "empty group", &name, &topic).await?,
    )?;
    let (_, rows) = committed(&mut client, "after", 9, (&name, &topic), Some(&[0])).await?;
    expect_eq("the offset is gone", vec![(0, -1, 0)], rows)?;
    let unknown = ctx.names.group("nosuch");
    ready(&mut client, &unknown).await?;
    let (code, _) = delete(&mut client, "unknown group", &unknown, &topic).await?;
    expect_eq("unknown group", i16::from(ErrorCode::GroupIdNotFound), code)
}
